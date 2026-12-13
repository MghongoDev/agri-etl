"""Extraction layer: RSC flight-payload parsing, HTML tables, KAMIS APIs.

Parsers are pure functions (html -> records); the run-orchestrating functions
take a RunContext and write intermediates to clean/ with provenance.

The site is a Next.js app. Its chart data lives inside self.__next_f.push
chunks, so the first job is to concatenate those chunks into one JSON-like
blob. The helpers below locate the meta object and its sibling data array
inside that blob and decode them with the stdlib JSON decoder.
"""
from __future__ import annotations

import json
import re
from urllib.parse import quote

from . import config
from .http import fetch
from .runctx import RunContext

PAIR = {"{": "}", "[": "]"}
_DECODER = json.JSONDecoder()

# Meta keys copied onto every data point. Explicit list so the payload
# contract is stable and internal fields cannot leak by accident.
_CHART_META_KEYS = (
    "chart_id", "title", "subtitle", "page", "type", "source_text",
    "source_link_href", "updated_at", "updated_by", "y_label", "x_label",
)

# A chart meta object is followed by a data array within a few characters.
_DATA_AFTER_META = re.compile(r',\s*"data":\s*\[')

ANNEX_TABLE_RE = re.compile(r'<table class="annex-tbl">')
ANNEX_ROW_RE = re.compile(r"<tr>(.*?)</tr>", re.S)
ANNEX_CELL_RE = re.compile(r"<td[^>]*>(.*?)</td>", re.S)
TAG_OR_SPACE_RE = re.compile(r"<[^>]+>|\s+")
HEADING_RE = re.compile(r"<h[23][^>]*>(.*?)</h[23]>", re.S)

RANK_TABLE_RE = re.compile(r'<div class="rank-table">')
RANK_HEAD_RE = re.compile(
    r"<h4>(.*?)</h4>\s*<div class=\"sub\">(.*?)</div>", re.S)
RANK_ROW_RE = re.compile(
    r'<td class="rank">(\d+)</td>'
    r'\s*<td class="name">(.*?)</td>\s*<td class="value">(.*?)</td>'
)


def flight_blob(html: str) -> str:
    """Decode all self.__next_f.push([1,"..."]) chunks into one blob.

    Next.js streams a page as a sequence of string chunks. Concatenating
    the decoded strings reconstructs the underlying JSON payload, which
    the parsers below can search with ordinary regex/index logic.
    """
    pushes = re.findall(
        r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]', html)
    return "".join(json.loads(push) for push in pushes)


def match_bracket(s: str, start: int) -> int:
    """Return the index of the bracket closing the JSON value at ``start``.

    The fragments passed by the extractors are valid JSON objects or
    arrays, so the stdlib decoder can find the end for us. That removes
    the hand-rolled string/escape/nesting state machine and its edge
    cases; -1 means the fragment is not a complete JSON value.
    """
    if start < 0 or start >= len(s) or s[start] not in PAIR:
        return -1
    try:
        _, end = _DECODER.raw_decode(s, start)
    except json.JSONDecodeError:
        return -1
    return end - 1


# Backwards-compatible name used by the extract tests.
match_braces = match_bracket


# ------------------------------------------------------- flight-payload charts
def extract_charts(page: str, html: str,
                   rc: RunContext) -> tuple[list[dict], list[dict]]:
    """Pull {"meta":{...},"data":[...]} chart objects from a chapter page.

    Returns the chart metadata and every data point with its parent meta
    attached under ``_chart_meta``. Malformed objects are recorded as
    failures and skipped so one bad chart cannot abort the page.
    """
    blob = flight_blob(html)
    charts: list[dict] = []
    points: list[dict] = []

    for match in re.finditer(r'"meta":\{"chart_id"', blob):
        meta, obj_end = _parse_chart_meta(blob, match.start(), page, rc)
        if meta is None:
            continue
        charts.append(meta)

        data = _extract_chart_data(blob, obj_end, page, rc)
        if data is None:
            continue
        points.extend(_attach_chart_meta(data, meta))

    return charts, points


def _parse_chart_meta(blob: str, match_start: int, page: str,
                      rc: RunContext) -> tuple[dict | None, int]:
    """Parse one chart meta object.

    Returns (meta, closer_index) on success, or (None, -1) after recording
    a balanced/unbalanced/JSON failure. The ``$D`` prefix on flight dates
    is stripped so updated_at is a plain ISO string.
    """
    key_idx = match_start + len('"meta":')
    obj_end = match_braces(blob, key_idx)
    if obj_end < 0:
        rc.record_failure("flight", page, "unbalanced meta object")
        return None, -1

    try:
        meta = json.loads(blob[key_idx:obj_end + 1])
    except json.JSONDecodeError as e:
        rc.record_failure("flight", page, f"meta JSONDecodeError: {e}")
        return None, -1

    updated_at = meta.get("updated_at")
    if isinstance(updated_at, str) and updated_at.startswith("$D"):
        meta["updated_at"] = updated_at[2:]
    return meta, obj_end


def _extract_chart_data(blob: str, obj_end: int, page: str,
                        rc: RunContext) -> list[dict] | None:
    """Return the data array following a meta object, or None.

    The array is the sibling of the meta object and starts within a
    small window, so the search is bounded rather than scanning the rest
    of the page. A missing array is not an error; a broken one is.
    """
    match = _DATA_AFTER_META.search(blob, obj_end, obj_end + 16)
    if match is None:
        return None

    arr_start = blob.rindex("[", match.start(), match.end() + 1)
    arr_end = match_bracket(blob, arr_start)
    if arr_end <= arr_start:
        rc.record_failure("flight", page, "unbalanced data array")
        return None

    try:
        return json.loads(blob[arr_start:arr_end + 1])
    except json.JSONDecodeError as e:
        rc.record_failure("flight", page, f"data JSONDecodeError: {e}")
        return None


def _attach_chart_meta(data: list[dict], meta: dict) -> list[dict]:
    """Attach the parent meta to each row and return the enriched rows."""
    points = []
    for row in data:
        row["_chart_meta"] = {
            key: meta[key] for key in _CHART_META_KEYS if key in meta
        }
        points.append(row)
    return points


def extract_spec_charts(page: str, html: str, rc: RunContext) -> list[dict]:
    """Inline chart spec objects (used on /priorities).

    A spec has the shape {"spec":{"id","title","unit","views",
    "labels":[...],"series":[{"data":[...],"name":...}]}}. Each object is
    decoded independently; a malformed one is recorded and skipped.
    """
    blob = flight_blob(html)
    specs: list[dict] = []

    for match in re.finditer(r'"spec":\{"id"', blob):
        key_idx = blob.index("{", match.start())  # '{' opening the spec
        obj_end = match_bracket(blob, key_idx)
        if obj_end < 0:
            rc.record_failure("spec", page, "unbalanced spec object")
            continue
        try:
            specs.append(json.loads(blob[key_idx:obj_end + 1]))
        except json.JSONDecodeError as e:
            rc.record_failure("spec", page, f"JSONDecodeError: {e}")
    return specs


# --------------------------------------------------------------- HTML tables
def parse_annex_tables(page: str, html: str) -> list[dict]:
    """Annex budget tables on /priorities (class="annex-tbl").

    Each table is assumed to start with a header row; the first row is
    skipped and every following row becomes one budget record. The budget
    is the third cell and is parsed to a float when it contains digits.
    """
    out: list[dict] = []
    for match in ANNEX_TABLE_RE.finditer(html):
        segment = _annex_segment(html, match.start())
        heading = _nearest_heading(html, match.start())
        for row_html in ANNEX_ROW_RE.findall(segment)[1:]:
            cells = [_clean_html(c) for c in ANNEX_CELL_RE.findall(row_html)]
            if not cells:
                continue
            out.append(_annex_record(page, heading, cells))
    return out


def _annex_segment(html: str, start: int) -> str:
    """Return the annex table HTML starting at ``start``.

    The original slicing behaviour is preserved: a missing closer yields
    a short segment, which the row regex simply does not match.
    """
    end = html.find("</table>", start)
    return html[start:end + 8]


def _nearest_heading(html: str, start: int) -> str:
    """Return the nearest preceding h2/h3 text, or an empty string.

    The heading is used as the budget section for provenance. Looking
    back 1,500 chars keeps the lookup local to the table.
    """
    back = html[max(0, start - 1500):start]
    headings = HEADING_RE.findall(back)
    return _clean_html(headings[-1]) if headings else ""


def _clean_html(fragment: str) -> str:
    """Strip tags and collapse whitespace from an HTML fragment."""
    return TAG_OR_SPACE_RE.sub(" ", fragment).strip()


def _annex_record(page: str, heading: str, cells: list[str]) -> dict:
    """Build one annex row; the budget is the third cell when present."""
    budget = cells[2] if len(cells) > 2 else ""
    number = re.sub(r"[^0-9.]", "", budget)
    return {
        "section": heading,
        "sub_target": cells[0] if cells else "",
        "planned_output": cells[1] if len(cells) > 1 else "",
        "budget_text": budget,
        "budget_ksh_m": float(number) if number else None,
        "page": page,
    }


def parse_rank_tables(page: str, html: str, rc: RunContext) -> list[dict]:
    """Top-5 county rank tables (server-rendered <table> in .rank-table).

    Each rank-table div has an h4 commodity group and a subtitle with
    unit/period/source, followed by rank/name/value rows. Tables that
    yield no head or no rows are recorded as failures and skipped.
    """
    out: list[dict] = []
    for match in RANK_TABLE_RE.finditer(html):
        offset = match.start()
        block = _rank_block(html, offset)
        head = RANK_HEAD_RE.search(block)
        rows = RANK_ROW_RE.findall(block)
        if not head or not rows:
            rc.record_failure("rank_table", page,
                              f"no rows parsed near offset {offset}")
            continue

        unit, period, source = _rank_meta(head.group(2))
        for rank, county, value in rows:
            out.append(_rank_record(page, head.group(1), county, rank, value,
                                    unit, period, source))
    return out


def _rank_block(html: str, start: int) -> str:
    """Return one rank table's HTML, bounded when the closer is missing."""
    end = html.find("</table>", start)
    if end > 0:
        return html[start:end + 8]
    return html[start:start + 4000]


def _rank_meta(subtitle: str) -> tuple[str, str, str]:
    """Split a rank table subtitle into unit, period, and source.

    The subtitle is middle-dot separated, e.g.
    "Tonnes · 2023/24 · MoALD". The unit is the leading segment, the
    period the middle segment, and the source the trailing segment.
    """
    unit = re.sub(r"\s*·.*$", "", subtitle).strip()
    period_match = re.search(r"·\s*([^·]+?)\s*·", subtitle)
    period = period_match.group(1).strip() if period_match else ""
    source = re.sub(r"^.*·\s*", "", subtitle).strip()
    return unit, period, source


def _rank_record(page: str, commodity_group: str, county: str, rank: str,
                 value: str, unit: str, period: str,
                 source: str) -> dict:
    """Build one county rank row, trimming whitespace from scraped fields."""
    return {
        "commodity_group": commodity_group.strip(),
        "county": county.strip(),
        "rank": int(rank),
        "value": value.strip(),
        "unit": unit,
        "time_period": period,
        "source": source,
        "page": page,
    }


def parse_sources_table(html: str) -> list[dict]:
    """Bibliography table on /sources.

    Rows need at least four cells: name, publisher, coverage, and a link
    cell whose first href is used as the URL. Missing URLs become None.
    """
    out: list[dict] = []
    start = html.find('<table class="aa-source-table"')
    if start < 0:
        return out

    end = html.find("</table>", start)
    segment = html[start:end + 8]
    for row_html in re.findall(r"<tr>(.*?)</tr>", segment, re.S)[1:]:
        cells = re.findall(r"<td[^>]*>(.*?)</td>", row_html, re.S)
        if len(cells) < 4:
            continue
        link = re.search(r'href="([^"]+)"', cells[3])
        out.append({
            "source": re.sub(r"<[^>]+>", "", cells[0]).strip(),
            "publisher": re.sub(r"<[^>]+>", "", cells[1]).strip(),
            "coverage": re.sub(r"<[^>]+>", "", cells[2]).strip(),
            "url": link.group(1) if link else None,
        })
    return out


# ------------------------------------------------------------ page runners
def scrape_page(rc: RunContext, page: str) -> None:
    """Fetch one chapter page and write its intermediates.

    /sources and /counties have custom shapes and return before the chart
    extraction; /priorities additionally writes its spec/annex files.
    Every page also writes charts_<page>.json and chart_points_<page>.json
    (empty lists for the custom-shape pages when they have no flight data).
    """
    html_b = fetch(rc, f"{config.BASE_URL}/{page}", f"{page}.html")
    if html_b is None:
        rc.bump(f"pages_failed:{page}")
        return
    html = html_b.decode("utf-8", errors="replace")

    if page == "sources":
        _write_bibliography(rc, html)
        return
    if page == "counties":
        _write_county_ranks(rc, html)
    if page == "priorities":
        _write_priorities(rc, html)

    charts, points = extract_charts(page, html, rc)
    _write_json(rc.clean / f"charts_{page}.json", charts)
    _write_json(rc.clean / f"chart_points_{page}.json", points)
    rc.bump("charts", len(charts))
    rc.bump("chart_points", len(points))
    rc.log(f"/{page}: {len(charts)} charts, {len(points)} data points")


def _write_json(path, payload) -> None:
    """Write a JSON artifact with stable indentation and unicode."""
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False))


def _write_bibliography(rc: RunContext, html: str) -> None:
    """Extract and write the /sources bibliography rows."""
    records = parse_sources_table(html)
    _write_json(rc.clean / "sources_bibliography.json", records)
    rc.bump("sources_rows", len(records))
    rc.log(f"/sources: {len(records)} bibliography rows")


def _write_county_ranks(rc: RunContext, html: str) -> None:
    """Extract and write the /counties top-N rank rows."""
    ranks = parse_rank_tables("counties", html, rc)
    _write_json(rc.clean / "counties_rank_tables.json", ranks)
    rc.bump("rank_rows", len(ranks))
    rc.log(f"/counties: {len(ranks)} rank rows")


def _write_priorities(rc: RunContext, html: str) -> None:
    """Extract and write the /priorities specs and annex budget rows."""
    specs = extract_spec_charts("priorities", html, rc)
    annex = parse_annex_tables("priorities", html)
    _write_json(rc.clean / "priorities_specs.json", specs)
    _write_json(rc.clean / "priorities_annex_tables.json", annex)
    rc.bump("priorities_specs", len(specs))
    rc.bump("priorities_annex_rows", len(annex))
    rc.log(f"/priorities: {len(specs)} spec charts, {len(annex)} annex rows")


def scrape_story(rc: RunContext, slug: str) -> None:
    """Fetch a story page and archive its flight blob plus title metadata.

    Stories embed brief-level statistics in the flight payload; the full
    decoded blob is kept for audit, while a small meta file records the
    title and URL. A failed fetch increments stories_failed and returns.
    """
    html_b = fetch(rc, f"{config.BASE_URL}/stories/{slug}",
                   f"story_{slug}.html")
    if html_b is None:
        rc.bump("stories_failed")
        return
    html = html_b.decode("utf-8", errors="replace")

    title = re.search(r"<h1[^>]*>(.*?)</h1>", html, re.S)
    blob = flight_blob(html)
    # Stories embed brief-level stats; keep the whole decoded blob for audit.
    (rc.clean / f"story_{slug}.flight.txt").write_text(blob)
    (rc.clean / f"story_{slug}.meta.json").write_text(json.dumps({
        "slug": slug,
        "title": re.sub(r"<[^>]+>", "", title.group(1)).strip() if title else slug,
        "url": f"{config.BASE_URL}/stories/{slug}",
        "scraped_at": rc.now_iso,
    }, ensure_ascii=False))
    rc.bump("stories", 1)
    rc.log(f"/stories/{slug}: saved ({len(blob)} chars flight payload)")


def archive_modelling(rc: RunContext) -> None:
    """Archive /Modelling.html for audit.

    The page is a standalone static page linked in the nav; it has no CMS
    chart payload, so only its title and table count are recorded.
    """
    body = fetch(rc, f"{config.BASE_URL}/Modelling.html", "Modelling.html")
    if body is None:
        return
    html = body.decode("utf-8", errors="replace")
    title = re.search(r"<title>(.*?)</title>", html, re.S)
    _write_json(rc.clean / "modelling_meta.json", {
        "url": f"{config.BASE_URL}/Modelling.html",
        "title": title.group(1).strip() if title else None,
        "tables_in_page": html.count("<table"),
        "scraped_at": rc.now_iso,
    })
    rc.bump("modelling_archived", 1)
    rc.log(f"/Modelling.html archived ({len(body)}B, "
           f"{html.count('<table')} tables)")


# --------------------------------------------------------------- KAMIS APIs
def api(rc: RunContext, url_suffix: str, cache_name: str):
    """Fetch a JSON endpoint and decode it, or return None.

    A 404 is tolerated by fetch and yields None. Invalid JSON is recorded
    as an api failure and also yields None so one bad payload cannot
    abort the rest of the API sweep.
    """
    body = fetch(rc, f"{config.BASE_URL}{url_suffix}", cache_name,
                 expect_json=True, allow_404=True)
    if body is None:
        return None
    try:
        return json.loads(body)
    except json.JSONDecodeError as e:
        rc.record_failure("api", url_suffix, f"invalid JSON: {e}")
        return None


# Base endpoints fetched once, in display order, before the per-county calls.
BASE_API_ENDPOINTS = (
    ("national_analysis", "/api/kamis/national-analysis",
     "api_kamis_national-analysis.json"),
    ("county_metrics", "/api/kamis/county-metrics",
     "api_kamis_county-metrics.json"),
    ("value_chains", "/api/agristatistics/value-chains",
     "api_agristatistics_value-chains.json"),
    ("commodity_comparison", "/api/kamis/commodity-comparison",
     "api_kamis_commodity-comparison.json"),
)


def scrape_apis(rc: RunContext) -> None:
    """Fetch the KAMIS options payload and every derived endpoint.

    The options call discovers the county list; each county then gets a
    county-analysis call. Payloads are accumulated in memory and written
    once as a single audit file. A failed endpoint is skipped, not fatal.
    """
    options = api(rc, "/api/kamis/options", "api_kamis_options.json")
    counties = _counties_from_options(options, rc)

    payloads: list[dict] = []
    _fetch_endpoints(rc, payloads, BASE_API_ENDPOINTS)
    for county in counties:
        _fetch_endpoints(rc, payloads, (_county_endpoint(county),))

    _write_payloads(rc, payloads)


def _counties_from_options(options, rc: RunContext) -> list[str]:
    """Return the county list from the options payload, with a safe fallback.

    The options payload is the only source of the full county list. If it
    is unavailable or malformed, fall back to one county and record the
    failure; individual county calls then fail visibly rather than silently
    producing an empty extract.
    """
    if options and isinstance(options.get("counties"), list):
        counties = options["counties"]
        rc.bump("counties_discovered", len(counties))
        rc.bump("commodities_discovered", len(options.get("commodities") or []))
        return counties

    rc.record_failure("api", "options", "could not read county list")
    return ["Bungoma"]


def _fetch_endpoints(rc: RunContext, payloads: list[dict],
                     endpoints: tuple[tuple[str, str, str], ...]) -> None:
    """Fetch and collect (name, url_suffix, cache_name) endpoint triples."""
    for name, url_suffix, cache_name in endpoints:
        payload = api(rc, url_suffix, cache_name)
        if payload is not None:
            payloads.append({"endpoint": name, "payload": payload})
            rc.bump(f"api_{name}", 1)


def _county_endpoint(county: str) -> tuple[str, str, str]:
    """Build the county-analysis endpoint and cache name for one county."""
    name = f"county_analysis[{county}]"
    url_suffix = f"/api/kamis/county-analysis?county={quote(county)}"
    cache_name = f"api_kamis_county-analysis_{county.replace(' ', '_')}.json"
    return name, url_suffix, cache_name


def _write_payloads(rc: RunContext, payloads: list[dict]) -> None:
    """Write the combined KAMIS payload audit file and summary stats."""
    _write_json(rc.clean / "kamis_api_payloads.json", payloads)
    price_rows = sum(
        len(entry["payload"].get("latestPrices", []))
        for entry in payloads
        if isinstance(entry["payload"], dict)
    )
    rc.bump("kamis_price_rows", price_rows)
    rc.log(f"KAMIS APIs: {len(payloads)} payloads, {price_rows} price rows")

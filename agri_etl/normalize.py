"""Build the normalized single-record schema from clean/ intermediates.

The extractor leaves one intermediate file per source shape in clean/:

* chart_points_<page>.json / charts_<page>.json — RSC flight payload data
* priorities_specs.json / priorities_annex_tables.json — /priorities
* counties_rank_tables.json — /counties top-5 tables
* sources_bibliography.json — /sources
* kamis_api_payloads.json — the KAMIS/agristatistics API responses

This module turns those intermediates into one record per data point,
partitioned by chapter, and writes each partition as both JSON and CSV.
The JSON twin is canonical; the CSV twin flattens ``extra`` to a JSON
string so the row stays spreadsheet-friendly.
"""
from __future__ import annotations

import csv
import json
import re

from . import config
from .runctx import RunContext

CSV_FIELDS = ["chapter", "metric_name", "value", "unit", "time_period",
              "county", "commodity", "source_citation", "source_url",
              "scraped_at", "extra"]

# Matches the year/period token in a subtitle such as
# "Kenya · KSh billion · 2023/24 · SAFIC Knowledge Base".
_PERIOD_RE = re.compile(
    r"\b20\d{2}(?:\s*[–/-]\s*(?:20)?\d{2,4})?(?:/\d{2})?"
)


def build_normalized(rc: RunContext) -> None:
    """Build every partition and write the JSON/CSV twins.

    This is the orchestrator only: it collects records into an in-memory
    dict keyed by chapter, then hands the complete set to the writer.
    Collecting first keeps the writer simple and gives the DQ gate one
    consistent view of the outputs for the run.
    """
    by_chapter: dict[str, list[dict]] = {}

    _append_chart_points(rc, by_chapter)
    _append_priority_specs(rc, by_chapter)
    _append_priority_annex(rc, by_chapter)
    _append_county_ranks(rc, by_chapter)
    _append_sources(rc, by_chapter)
    _append_kamis(rc, by_chapter)

    _write_partitions(rc, by_chapter)


def _add_record(by_chapter: dict[str, list[dict]], rc: RunContext, *,
                chapter: str, metric: str, value, unit=None, county=None,
                commodity=None, period=None, citation=None, source_url=None,
                extra=None) -> None:
    """Append one canonical record to its chapter partition.

    Defaults mirror the extractor contract: an empty citation, the chapter
    page URL as the source, and an empty extra mapping. Keeping the shape
    in one place prevents the individual emitters from drifting.
    """
    by_chapter.setdefault(chapter, []).append({
        "chapter": chapter,
        "metric_name": metric,
        "value": value,
        "unit": unit,
        "time_period": period,
        "county": county,
        "commodity": commodity,
        "source_citation": citation or "",
        "source_url": source_url or f"{config.BASE_URL}/{chapter}",
        "scraped_at": rc.now_iso,
        "extra": extra or {},
    })


def _coerce_value(raw):
    """Return a float when ``raw`` is truthy and numeric, else raw.

    Truthiness is intentional: zero is already numeric, while empty
    strings and None must stay as-is instead of becoming 0.0. A numeric
    string such as "218" is converted; a non-numeric string is preserved.
    """
    if raw:
        try:
            return float(raw)
        except (TypeError, ValueError):
            return raw
    return raw


def _period_from_subtitle(subtitle: str) -> str | None:
    """Extract a period token from a chart subtitle, or None.

    Subtitles look like "Kenya · KSh billion · 2023/24 · SAFIC Knowledge
    Base". The first year-like token is treated as the period; spaces are
    removed so "2023 / 24" normalizes to "2023/24".
    """
    match = _PERIOD_RE.search(subtitle)
    return match.group(0).replace(" ", "") if match else None


def _load_chart_meta(path) -> dict[str, dict]:
    """Map chart_id -> meta for a page, or an empty mapping on any error.

    A missing or malformed charts file must not abort normalization: the
    point's own ``_chart_meta`` fallback still carries the title, type,
    and source. The broad exception is deliberate for optional metadata.
    """
    try:
        metas = json.loads(path.read_text())
        return {m["chart_id"]: m for m in metas}
    except Exception:
        return {}


def _append_chart_points(rc: RunContext, by_chapter: dict[str, list[dict]]) -> None:
    """Normalize every chart data point from every chapter page."""
    for points_path in sorted(rc.clean.glob("chart_points_*.json")):
        page = points_path.stem.removeprefix("chart_points_")
        meta_by_id = _load_chart_meta(rc.clean / f"charts_{page}.json")
        for row in json.loads(points_path.read_text()):
            # Prefer the page-level meta; fall back to the copy embedded in
            # the point itself when the meta file is unavailable.
            meta = meta_by_id.get(row.get("chart_id")) or row.get("_chart_meta", {})
            _append_chart_point(rc, by_chapter, page, row, meta)


def _chart_metric(meta: dict, row: dict) -> str:
    """Chart title, falling back to the chart id when the title is empty."""
    return meta.get("title") or row.get("chart_id")


def _chart_unit(row: dict, meta: dict):
    """Series name when present, else the chart's y-axis label."""
    return row.get("series_name") or meta.get("y_label")


def _append_chart_point(rc: RunContext, by_chapter: dict[str, list[dict]],
                       page: str, row: dict, meta: dict) -> None:
    """Convert one chart point to the canonical record.

    Bar charts use x_label as the commodity; line charts use it as the
    time period. For other chart types the period falls back to a
    year-like token in the subtitle.
    """
    x_label = row.get("x_label")
    chart_type = meta.get("type")
    commodity = x_label if chart_type == "bar" else None
    period = x_label if chart_type == "line" else None
    subtitle = meta.get("subtitle") or ""
    if period is None:
        period = _period_from_subtitle(subtitle)

    _add_record(
        by_chapter, rc,
        chapter=page,
        metric=_chart_metric(meta, row),
        value=_coerce_value(row["value"]),
        unit=_chart_unit(row, meta),
        commodity=commodity,
        period=period,
        citation=meta.get("source_text"),
        source_url=f"{config.BASE_URL}/{page}",
        extra={
            "chart_id": row.get("chart_id"),
            "series_name": row.get("series_name"),
            "series_axis": row.get("series_axis"),
            "x_label": x_label,
            "sort_order": row.get("sort_order"),
            "chart_type": chart_type,
            "chart_updated_at": meta.get("updated_at"),
            "chart_updated_by": meta.get("updated_by"),
            "subtitle": subtitle or None,
        },
    )


def _append_priority_specs(rc: RunContext, by_chapter: dict[str, list[dict]]) -> None:
    """Expand inline /priorities chart specs into one record per point.

    Each spec has labels and series; every series/data pair becomes a
    record carrying the series name and the matching label in extra.
    """
    specs_path = rc.clean / "priorities_specs.json"
    if not specs_path.exists():
        return

    for spec in json.loads(specs_path.read_text()):
        _append_priority_spec(rc, by_chapter, spec)


def _append_priority_spec(rc: RunContext, by_chapter: dict[str, list[dict]],
                         spec: dict) -> None:
    """Emit every point of one inline priority spec."""
    labels = spec.get("labels") or []
    for series in spec.get("series", []):
        for index, value in enumerate(series.get("data", [])):
            _append_priority_point(rc, by_chapter, spec, labels, series,
                                   index, value)


def _spec_metric(spec: dict) -> str:
    """Spec title, falling back to its id; empty only if both are absent."""
    return str(spec.get("title") or spec.get("id") or "")


def _append_priority_point(rc: RunContext, by_chapter: dict[str, list[dict]],
                          spec: dict, labels: list[str], series: dict,
                          index: int, value) -> None:
    """Build one record for a (series, point) pair in a priority spec."""
    _add_record(
        by_chapter, rc,
        chapter="priorities",
        metric=_spec_metric(spec),
        value=value,
        unit=spec.get("unit"),
        # Preserve current behaviour: the spec title doubles as
        # the period. See the audit note on priorities time_period.
        period=spec.get("title") or "",
        citation="Kenya Agri Atlas — /priorities budget dashboard",
        source_url=f"{config.BASE_URL}/priorities",
        extra={
            "chart_id": spec.get("id"),
            "series": series.get("name"),
            "label": labels[index] if index < len(labels) else None,
            "views": spec.get("views"),
        },
    )


def _append_priority_annex(rc: RunContext, by_chapter: dict[str, list[dict]]) -> None:
    """Add annex budget rows that have a parseable KSh M value."""
    annex_path = rc.clean / "priorities_annex_tables.json"
    if not annex_path.exists():
        return

    for row in json.loads(annex_path.read_text()):
        budget = row.get("budget_ksh_m")
        if budget is None:
            continue
        _add_record(
            by_chapter, rc,
            chapter="priorities",
            metric=f"Annex budget: {row['section']}",
            value=budget,
            unit="KSh M",
            period="planned",
            citation="Kenya Agri Atlas — /priorities annex tables",
            source_url=f"{config.BASE_URL}/priorities",
            extra={
                "sub_target": row["sub_target"],
                "planned_output": row["planned_output"],
                "budget_text": row["budget_text"],
            },
        )


def _append_county_ranks(rc: RunContext, by_chapter: dict[str, list[dict]]) -> None:
    """Add top-N county rank rows.

    Values are kept exactly as scraped, including percentage strings, so
    normalization never loses source precision. The warehouse schema and
    loader decide how each value is stored.
    """
    ranks_path = rc.clean / "counties_rank_tables.json"
    if not ranks_path.exists():
        return

    for row in json.loads(ranks_path.read_text()):
        _add_record(
            by_chapter, rc,
            chapter="counties",
            metric=f"{row['commodity_group']} production rank",
            value=row["value"],
            unit=row["unit"],
            county=row["county"],
            commodity=row["commodity_group"],
            period=row["time_period"],
            citation=row["source"],
            source_url=f"{config.BASE_URL}/counties",
            extra={"rank": row["rank"]},
        )


def _append_sources(rc: RunContext, by_chapter: dict[str, list[dict]]) -> None:
    """Add the bibliography as one reference record per source."""
    sources_path = rc.clean / "sources_bibliography.json"
    if not sources_path.exists():
        return

    for source in json.loads(sources_path.read_text()):
        _add_record(
            by_chapter, rc,
            chapter="sources",
            metric="source_reference",
            value=source["source"],
            period=source.get("coverage"),
            citation=f"{source['source']} — {source['publisher']}",
            source_url=source.get("url") or f"{config.BASE_URL}/sources",
            extra={"publisher": source.get("publisher")},
        )


def _append_kamis(rc: RunContext, by_chapter: dict[str, list[dict]]) -> None:
    """Extract price points from every KAMIS API payload.

    Payloads are nested, so a depth-first walk finds price objects and
    emits one record per match. The walk stops at a matched object so a
    price nested inside a price object is not counted twice.
    """
    kamis_path = rc.clean / "kamis_api_payloads.json"
    if not kamis_path.exists():
        return

    for entry in json.loads(kamis_path.read_text()):
        endpoint = entry["endpoint"]
        _walk_kamis_payload(entry["payload"], entry["payload"], endpoint,
                            endpoint.split("[")[0], rc, by_chapter)


def _is_kamis_price(node: dict) -> bool:
    """True when a node carries a commodity and a price field."""
    return "commodity" in node and (
        "price" in node or "wholesalePrice" in node)


def _walk_kamis_payload(node, root_payload, endpoint: str, base_name: str,
                        rc: RunContext,
                        by_chapter: dict[str, list[dict]]) -> None:
    """Depth-first search for price objects in one API payload.

    A node is a price object when it has commodity plus price or
    wholesalePrice. The county comes from the payload root when present;
    an individual node may override it. Emitting stops at that node to
    avoid double-counting a price nested inside a price object.
    """
    if isinstance(node, dict):
        if _is_kamis_price(node):
            _emit_kamis_price(node, root_payload, endpoint, base_name,
                              rc, by_chapter)
            return
        for value in node.values():
            _walk_kamis_payload(value, root_payload, endpoint, base_name,
                                rc, by_chapter)
    elif isinstance(node, list):
        for item in node:
            _walk_kamis_payload(item, root_payload, endpoint, base_name,
                                rc, by_chapter)


def _emit_kamis_price(node: dict, root_payload, endpoint: str, base_name: str,
                      rc: RunContext,
                      by_chapter: dict[str, list[dict]]) -> None:
    """Build one agristatistics record from a matched price object."""
    county = root_payload.get("county") if isinstance(root_payload, dict) else None
    _add_record(
        by_chapter, rc,
        chapter="agristatistics",
        metric=f"kamis_{base_name}_price",
        value=node.get("wholesalePrice", node.get("price")),
        unit=node.get("unit"),
        county=node.get("county", county),
        commodity=node.get("commodity"),
        period=node.get("lastUpdated") or node.get("priceDate"),
        citation=("Kenya Agri Atlas — KAMIS market information "
                  "(saficagriatlas.strathmore.edu)"),
        source_url=f"{config.BASE_URL}/agristatistics",
        extra={
            "retail_price": node.get("retailPrice"),
            "market": node.get("market"),
            "endpoint": endpoint,
        },
    )


def _write_partitions(rc: RunContext,
                      by_chapter: dict[str, list[dict]]) -> None:
    """Write each partition as JSON and a flat CSV twin.

    The JSON file is canonical. The CSV duplicates it for spreadsheet
    consumers and serializes extra as a JSON string so the row stays
    flat. Statistics and events use the same per-partition counts.
    """
    total = 0
    for chapter, records in sorted(by_chapter.items()):
        json_path = rc.clean / f"normalized__{chapter}.json"
        json_path.write_text(json.dumps(records, indent=2, ensure_ascii=False))
        with open(rc.clean / f"normalized__{chapter}.csv", "w", newline="",
                  encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
            writer.writeheader()
            for record in records:
                row = dict(record)
                row["extra"] = json.dumps(row["extra"], ensure_ascii=False)
                writer.writerow(row)

        total += len(records)
        rc.bump(f"rows__{chapter}", len(records))
        rc.event("rows_written", chapter=chapter, rows=len(records))
        rc.log(f"normalized__{chapter}: {len(records)} rows")

    rc.bump("rows_total", total)
    rc.log(f"normalization done: {total} rows across "
           f"{len(by_chapter)} partitions")

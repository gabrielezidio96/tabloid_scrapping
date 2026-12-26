"""Pure transforms from scraped tabloid items to Supabase row payloads.

The raw JSON Lines feeds keep ``pages`` in S3. Rows produced here intentionally
never contain any page/media data; flyers only record the S3 key of the feed
they were last seen in so a later AI step can process the pages separately.

Store addresses and coordinates live in ``store_locations`` rows keyed by the
store's ``source_key`` until the loader resolves database ids. City/state
lookup rows are normalized into ``cities`` and ``states``.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime
from pathlib import Path
from typing import Any

LOCATION_HASH_FIELDS = (
    "address_line_1",
    "address_line_2",
    "number",
    "district",
    "city",
    "state",
    "zip_code",
)
STORE_HASH_FIELDS = ("name", *LOCATION_HASH_FIELDS)
HOURS_FIELDS = ("hours_week", "hours_saturday", "hours_sunday", "hours_holiday")
HOURS_ANCHOR_DATE = "1970-01-01"
_HOURS_RANGE_RE = re.compile(
    r"^\s*(\d{1,2}):(\d{2})\s*[-\u2013\u2014]\s*(\d{1,2}):(\d{2})\s*$"
)


@dataclass
class SkippedItem:
    line: int
    reasons: list[str]


@dataclass
class TransformResult:
    stores: list[dict[str, Any]] = field(default_factory=list)
    store_locations: list[dict[str, Any]] = field(default_factory=list)
    states: list[dict[str, Any]] = field(default_factory=list)
    cities: list[dict[str, Any]] = field(default_factory=list)
    flyers: list[dict[str, Any]] = field(default_factory=list)
    flyer_stores: list[dict[str, str]] = field(default_factory=list)
    items_read: int = 0
    skipped: list[SkippedItem] = field(default_factory=list)

    @property
    def items_skipped(self) -> int:
        return len(self.skipped)


def normalize_text(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        stripped = value.strip()
        return stripped or None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return None


def parse_hours(value: Any) -> tuple[str | None, str | None]:
    """Split an ``HH:MM-HH:MM`` range into anchor-date timestamp strings.

    Source hours are recurring local wall-clock ranges with no date, so the
    fixed ``1970-01-01`` date is used as a sentinel. Missing, malformed, or
    multi-range values return ``(None, None)``.
    """
    text = normalize_text(value)
    if text is None:
        return None, None
    match = _HOURS_RANGE_RE.match(text)
    if match is None:
        return None, None
    open_hour, open_minute, close_hour, close_minute = map(int, match.groups())
    if not (
        0 <= open_hour <= 23
        and 0 <= open_minute <= 59
        and 0 <= close_hour <= 23
        and 0 <= close_minute <= 59
    ):
        return None, None
    return (
        f"{HOURS_ANCHOR_DATE} {open_hour:02d}:{open_minute:02d}:00",
        f"{HOURS_ANCHOR_DATE} {close_hour:02d}:{close_minute:02d}:00",
    )


def normalize_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    else:
        text = normalize_text(value)
        if text is None:
            return None
        try:
            number = float(text)
        except ValueError:
            return None
    return number if math.isfinite(number) else None


def normalize_date(value: Any) -> str | None:
    """Return ``YYYY-MM-DD`` in the date's own offset (no UTC conversion)."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = normalize_text(value)
    if text is None:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed.date().isoformat()


def normalize_city_key(value: str) -> str:
    """Normalize a city name for cross-source deduplication."""
    decomposed = unicodedata.normalize("NFKD", value)
    without_marks = "".join(
        character for character in decomposed if not unicodedata.combining(character)
    )
    return " ".join(without_marks.casefold().split())


def _canonical(value: str | None) -> str:
    if not value:
        return ""
    return " ".join(value.casefold().split())


def _hash(*parts: str) -> str:
    digest = hashlib.sha256("\x1f".join(parts).encode("utf-8"))
    return digest.hexdigest()


def read_feed(path: Path) -> list[dict[str, Any]]:
    """Load a JSON Lines feed; malformed lines are fatal (corrupt feed)."""
    items: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as handle:
        for line_number, raw_line in enumerate(handle, start=1):
            line = raw_line.strip()
            if not line:
                continue
            try:
                item = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(
                    f"Malformed JSON on line {line_number} of {path}: {exc}"
                ) from exc
            if not isinstance(item, dict):
                raise TypeError(
                    f"Expected a JSON object on line {line_number} of {path}"
                )
            items.append(item)
    return items


def _normalize_store(
    source: str, raw_store: Any, reasons: list[str]
) -> (
    tuple[
        str,
        dict[str, Any],
        dict[str, Any],
        dict[str, Any] | None,
        dict[str, Any] | None,
    ]
    | None
):
    if not isinstance(raw_store, dict):
        reasons.append("missing store")
        return None
    raw_address = raw_store.get("address")
    address = raw_address if isinstance(raw_address, dict) else {}

    row: dict[str, Any] = {
        "source": source,
        "name": normalize_text(raw_store.get("name")),
        "code": normalize_text(raw_store.get("code")),
        "slug": normalize_text(raw_store.get("slug")),
        "email": normalize_text(raw_store.get("email")),
        "telephone_1": normalize_text(raw_store.get("telephone_1")),
        "telephone_2": normalize_text(raw_store.get("telephone_2")),
        "whatsapp": normalize_text(raw_store.get("whatsapp")),
    }
    for hours_field in HOURS_FIELDS:
        opening, closing = parse_hours(raw_store.get(hours_field))
        row[f"{hours_field}_opening"] = opening
        row[f"{hours_field}_closing"] = closing

    address_values = {
        "address_line_1": normalize_text(address.get("address_line_1")),
        "address_line_2": normalize_text(address.get("address_line_2")),
        "number": normalize_text(address.get("number")),
        "district": normalize_text(address.get("district")),
        "city": normalize_text(address.get("city")),
        "state": normalize_text(address.get("state")),
        "zip_code": normalize_text(address.get("zip_code")),
    }
    if address_values["state"] and len(address_values["state"]) == 2:
        address_values["state"] = address_values["state"].upper()

    if row["code"]:
        source_key = f"code:{row['code']}"
    elif row["slug"]:
        source_key = f"slug:{row['slug']}"
    else:
        hash_values = {**row, **address_values}
        parts = [
            _canonical(hash_values[field])
            for field in STORE_HASH_FIELDS
            if _canonical(hash_values[field])
        ]
        if not parts:
            reasons.append("missing store identity")
            return None
        source_key = f"hash:{_hash(*parts)}"

    row["source_key"] = source_key

    state = address_values["state"]
    state_code = state if state and len(state) == 2 else None
    city = address_values["city"]
    city_key = normalize_city_key(city) if city and state_code else ""
    city_normalized_name = city_key or None

    location_row: dict[str, Any] = {
        "store_source_key": source_key,
        "address_line_1": address_values["address_line_1"],
        "address_line_2": address_values["address_line_2"],
        "number": address_values["number"],
        "district": address_values["district"],
        "state_code": state_code,
        "city_normalized_name": city_normalized_name,
        "zip_code": address_values["zip_code"],
        "latitude": normalize_float(address.get("latitude")),
        "longitude": normalize_float(address.get("longitude")),
    }
    state_row = {"code": state_code} if state_code else None
    city_row = (
        {
            "state_code": state_code,
            "name": city,
            "normalized_name": city_normalized_name,
        }
        if state_code and city and city_normalized_name
        else None
    )
    return source_key, row, location_row, state_row, city_row


def flyer_source_key(
    *,
    source: str,
    external_id: Any,
    title: Any,
    start_date: Any,
    end_date: Any,
) -> str | None:
    """Return the stable shared-flyer key, or ``None`` when dates are invalid."""
    normalized_external_id = normalize_text(external_id)
    normalized_start = normalize_date(start_date)
    normalized_end = normalize_date(end_date)
    if normalized_start is None or normalized_end is None:
        return None
    if normalized_external_id:
        return f"id:{normalized_external_id}"
    return "hash:" + _hash(
        _canonical(source),
        _canonical(normalize_text(title)),
        normalized_start,
        normalized_end,
    )


def _normalize_flyer(
    source: str,
    raw_item: dict[str, Any],
    feed_key: str,
    reasons: list[str],
) -> tuple[str, dict[str, Any]] | None:
    external_id = normalize_text(raw_item.get("external_id"))
    title = normalize_text(raw_item.get("title"))
    start_date = normalize_date(raw_item.get("start_date"))
    end_date = normalize_date(raw_item.get("end_date"))

    if start_date is None:
        reasons.append("missing or invalid start_date")
    if end_date is None:
        reasons.append("missing or invalid end_date")
    if start_date is None or end_date is None:
        return None

    source_key = flyer_source_key(
        source=source,
        external_id=external_id,
        title=title,
        start_date=start_date,
        end_date=end_date,
    )
    assert source_key is not None

    row: dict[str, Any] = {
        "source": source,
        "source_key": source_key,
        "external_id": external_id,
        "title": title,
        "start_date": start_date,
        "end_date": end_date,
        "source_feed_key": feed_key,
    }
    return source_key, row


def transform_items(
    items: Iterable[dict[str, Any]],
    *,
    source: str,
    feed_key: str,
) -> TransformResult:
    """Collapse scraped items into deduplicated store, location, and flyer rows."""
    stores: dict[str, dict[str, Any]] = {}
    store_locations: dict[str, dict[str, Any]] = {}
    states: dict[str, dict[str, Any]] = {}
    cities: dict[tuple[str, str], dict[str, Any]] = {}
    flyers: dict[str, dict[str, Any]] = {}
    links: dict[tuple[str, str], dict[str, str]] = {}
    skipped: list[SkippedItem] = []
    items_read = 0

    for line, item in enumerate(items, start=1):
        items_read += 1
        if not isinstance(item, dict):
            skipped.append(SkippedItem(line=line, reasons=["item is not an object"]))
            continue

        store_reasons: list[str] = []
        flyer_reasons: list[str] = []
        store = _normalize_store(source, item.get("store"), store_reasons)
        flyer = _normalize_flyer(source, item, feed_key, flyer_reasons)

        if store is None or flyer is None:
            skipped.append(
                SkippedItem(line=line, reasons=store_reasons + flyer_reasons)
            )
            continue

        store_key, store_row, location_row, state_row, city_row = store
        flyer_key, flyer_row = flyer
        stores[store_key] = store_row
        store_locations[store_key] = location_row
        if state_row is not None:
            states.setdefault(state_row["code"], state_row)
        if city_row is not None:
            cities.setdefault(
                (city_row["state_code"], city_row["normalized_name"]), city_row
            )
        flyers[flyer_key] = flyer_row
        links[(flyer_key, store_key)] = {
            "flyer_source_key": flyer_key,
            "store_source_key": store_key,
        }

    return TransformResult(
        stores=list(stores.values()),
        store_locations=list(store_locations.values()),
        states=list(states.values()),
        cities=list(cities.values()),
        flyers=list(flyers.values()),
        flyer_stores=list(links.values()),
        items_read=items_read,
        skipped=skipped,
    )


def transform_feed(
    path: Path | str,
    *,
    source: str,
    feed_key: str,
) -> TransformResult:
    """Read a JSON Lines feed and transform it."""
    return transform_items(read_feed(Path(path)), source=source, feed_key=feed_key)

#!/usr/bin/env python3
"""
Export every stored collected item (transcripts) to files on disk.

Layout: DIR/<channel-slug>/<YYYY-MM>/<YYYY-MM-DD>_<item_id>.json, items without
a publish time under DIR/<channel-slug>/undated/, plus DIR/<channel-slug>/index.csv.
Items are deduped by id across all CollectedData rows: the latest one with text wins (the
feeder's own rows are a ledger without transcripts). Text the database does not have is taken
from ``--transcripts DIR`` (``DIR/<source type>/<item id>.json``, the collectors' transcript
store). A file that has text is never replaced by one without. Idempotent; items left without
text are counted and printed.

Usage (from backend/):
    python scripts/export_transcripts.py --out ./export [--source-type youtube|telegram]
        [--transcripts ./transcripts]
"""
import argparse
import asyncio
import csv
import io
import json
import os
import re
import sys
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, List, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import select  # noqa: E402

from src.database import AsyncSessionLocal  # noqa: E402
from src.models import CollectedData  # noqa: E402
from src.services.scheduler_service import SchedulerService  # noqa: E402
from src.services.timestamps import normalize_published  # noqa: E402

_NON_ALNUM = re.compile(r"[\W_]+", re.UNICODE)  # unicode-aware: Hebrew letters survive


def slugify(name: Any) -> str:
    slug = _NON_ALNUM.sub("-", str(name or "").lower()).strip("-")
    return slug or "unknown"


def _safe_id(item_id: str) -> str:
    return re.sub(r"[^\w.-]+", "-", item_id, flags=re.UNICODE).strip("-") or "item"


def _channel(item: Dict[str, Any]) -> str:
    return (item.get("channel") or item.get("channel_title") or item.get("channel_name")
            or item.get("chat") or item.get("chat_title") or item.get("source") or "unknown")


def _text(item: Dict[str, Any]) -> str:
    """The item's text, or "" when it only has whitespace."""
    text = item.get("transcript") or item.get("text") or ""
    return text if text.strip() else ""


@dataclass
class ExportStats:
    items: int = 0
    from_folder: int = 0  # text taken from the transcript folder
    kept: int = 0         # a file with text left alone because the item has none now
    blank_by_source: Counter = field(default_factory=Counter)

    @property
    def blank(self) -> int:
        return sum(self.blank_by_source.values())


def collect_items(rows: List[CollectedData]) -> Dict[tuple, Dict[str, Any]]:
    """{(source_type, item_id): item}, rows ordered oldest -> newest.

    The latest item wins, but one without text never replaces one with text.
    """
    out: Dict[tuple, Dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row.data, list):
            continue
        for it in row.data:
            if it.get("status") == "failed":  # collection failed: no transcript to keep
                continue
            item_id = SchedulerService._item_id(it, row.source_type)
            if item_id is None:
                continue
            key = (row.source_type, item_id)
            if key in out and _text(out[key]) and not _text(it):
                continue
            out[key] = it
    return out


def _read_json(path: Path) -> Dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write(path: Path, text: str) -> None:
    """Replace ``path`` in one step, so an interrupted run never leaves half a file."""
    tmp = path.with_name(f".{path.name}.tmp")
    try:
        tmp.write_bytes(text.encode("utf-8"))
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def fill_from_folder(item: Dict[str, Any], source_type: str, item_id: str,
                     transcripts: Path) -> Dict[str, Any]:
    """``item`` with the text of its file in the transcript folder, unchanged if there is none."""
    # The store uses the id as it is (video ids may start with "-", which _safe_id strips).
    name = item_id if re.fullmatch(r"[\w.-]+", item_id) else _safe_id(item_id)
    stored = _read_json(transcripts / source_type / f"{name}.json")
    text = _text(stored)
    if not text:
        return item
    return {**item, "transcript": text,
            "transcript_segments": stored.get("segments"),
            "transcript_source": item.get("transcript_source") or stored.get("source")}


def build_record(item: Dict[str, Any], source_type: str, item_id: str) -> Dict[str, Any]:
    raw = item.get("published_at") or item.get("upload_date") or item.get("date")
    ts, precision = normalize_published(raw)
    rec: Dict[str, Any] = {
        "item_id": item_id,
        "source_type": source_type,
        "channel": _channel(item),
        "title": item.get("title"),
        "url": item.get("url") or item.get("webpage_url") or item.get("message_link"),
        "published_at": ts,
        "ts_precision": precision,
    }
    if item.get("transcript_source"):
        rec["transcript_source"] = item["transcript_source"]
    rec["transcript"] = _text(item)
    if item.get("transcript_segments"):
        rec["transcript_segments"] = item["transcript_segments"]
    return rec


def export(rows: List[CollectedData], out_dir: Path, source_type: Optional[str] = None,
           transcripts: Optional[Path] = None) -> ExportStats:
    stats = ExportStats()
    items = collect_items([r for r in rows if source_type in (None, r.source_type)])
    index: Dict[str, List[Dict[str, Any]]] = {}
    for (stype, item_id), item in items.items():
        stats.items += 1
        if transcripts is not None and not _text(item):
            item = fill_from_folder(item, stype, item_id, transcripts)
            stats.from_folder += bool(_text(item))
        rec = build_record(item, stype, item_id)
        slug = slugify(rec["channel"])
        day = rec["published_at"][:10] if rec["published_at"] else None
        folder = Path(slug) / (day[:7] if day else "undated")
        name = f"{day}_{_safe_id(item_id)}.json" if day else f"{_safe_id(item_id)}.json"
        path = out_dir / folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        chars = len(rec["transcript"])
        existing = "" if chars else _text(_read_json(path))
        if existing:  # never replace a file that has text with an empty one
            stats.kept += 1
            chars = len(existing)
        else:
            _write(path, json.dumps(rec, ensure_ascii=False, indent=2, default=str))
            if not chars:
                stats.blank_by_source[stype] += 1
        index.setdefault(slug, []).append({
            "date": day or "", "item_id": item_id, "title": rec["title"] or "",
            "url": rec["url"] or "", "transcript_chars": chars,
            "file": str(folder / name),
        })
    for slug, rows_ in index.items():
        rows_.sort(key=lambda r: (r["date"], r["item_id"]))
        buffer = io.StringIO(newline="")
        w = csv.DictWriter(buffer, fieldnames=["date", "item_id", "title", "url",
                                               "transcript_chars", "file"])
        w.writeheader()
        w.writerows(rows_)
        _write(out_dir / slug / "index.csv", buffer.getvalue())
    return stats


async def load_rows(session_factory) -> List[CollectedData]:
    async with session_factory() as db:
        return list((await db.execute(
            select(CollectedData).order_by(CollectedData.collected_at.asc())
        )).scalars().all())


async def main(args) -> None:
    transcripts = Path(args.transcripts) if args.transcripts else None
    if transcripts is not None and not transcripts.is_dir():
        sys.exit(f"error: --transcripts {transcripts} is not a folder")
    rows = await load_rows(AsyncSessionLocal)
    stats = export(rows, Path(args.out), args.source_type, transcripts)
    print(f"exported {stats.items} item(s) to {args.out}")
    if stats.from_folder:
        print(f"{stats.from_folder} item(s) got their text from {transcripts}")
    if stats.kept:
        print(f"{stats.kept} file(s) with text kept: the item has no text any more")
    per_source = ", ".join(f"{k} {n}" for k, n in sorted(stats.blank_by_source.items()))
    print(f"{stats.blank} item(s) without text" + (f": {per_source}" if per_source else ""))


def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    p.add_argument("--out", required=True, help="output directory")
    p.add_argument("--transcripts", metavar="DIR",
                   help="transcript store to take missing texts from (DIR/youtube/<video id>.json)")
    p.add_argument("--source-type", choices=["youtube", "telegram"])
    return p.parse_args(argv)


if __name__ == "__main__":
    asyncio.run(main(parse_args()))

"""export_transcripts script: paths, content, undated/Hebrew handling, idempotency."""
import csv
import importlib.util
import json
import uuid
from pathlib import Path

import pytest

from src.models import CollectedData, Cycle
from src.models.cycle import CycleStatus

_spec = importlib.util.spec_from_file_location(
    "export_transcripts", Path(__file__).resolve().parent.parent / "scripts" / "export_transcripts.py")
et = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(et)


async def _store(session_factory, items, source_type="youtube"):  # each call = one newer row
    async with session_factory() as db:
        cycle = Cycle(id=uuid.uuid4(), name="backfill:x", status=CycleStatus.COMPLETED,
                      config_snapshot={})
        db.add(cycle)
        await db.flush()
        db.add(CollectedData(cycle_id=cycle.id, source_type=source_type, data=items,
                             item_count=len(items)))
        await db.commit()


ITEMS = [
    {"video_id": "AAA", "channel": "Fin Guy!", "title": "One", "url": "https://y/AAA",
     "transcript": "hello", "upload_date": "20260115", "transcript_source": "captions",
     "transcript_segments": [{"start": 0, "text": "hello"}]},
    {"video_id": "BBB", "channel": "ערוץ הכסף", "title": "שתיים", "transcript": "שלום עולם",
     "published_at": "2026-02-03T10:00:00Z"},
    {"video_id": "CCC", "channel": "Fin Guy!", "title": "No date", "transcript": "x"},
]


@pytest.mark.asyncio
async def test_export_paths_and_content(session_factory, tmp_path):
    await _store(session_factory, ITEMS)
    assert et.export(await et.load_rows(session_factory), tmp_path).items == 3
    a = tmp_path / "fin-guy" / "2026-01" / "2026-01-15_AAA.json"
    rec = json.loads(a.read_text(encoding="utf-8"))
    assert rec["item_id"] == "AAA" and rec["source_type"] == "youtube"
    assert rec["published_at"] == "2026-01-15T00:00:00Z" and rec["ts_precision"] == "date"
    assert rec["transcript"] == "hello" and rec["transcript_source"] == "captions"
    assert rec["transcript_segments"] == [{"start": 0, "text": "hello"}]
    assert (tmp_path / "fin-guy" / "undated" / "CCC.json").exists()
    heb = tmp_path / "ערוץ-הכסף" / "2026-02" / "2026-02-03_BBB.json"
    assert "שלום עולם" in heb.read_text(encoding="utf-8")  # ensure_ascii=False
    rows = list(csv.DictReader(open(tmp_path / "fin-guy" / "index.csv", encoding="utf-8")))
    assert [r["item_id"] for r in rows] == ["CCC", "AAA"]  # undated ("") sorts first
    assert rows[1]["transcript_chars"] == "5" and rows[1]["url"] == "https://y/AAA"
    assert rows[1]["file"] == "fin-guy/2026-01/2026-01-15_AAA.json"


@pytest.mark.asyncio
async def test_export_idempotent_dedupe_latest_wins_and_filter(session_factory, tmp_path):
    await _store(session_factory, ITEMS)
    await _store(session_factory, [dict(ITEMS[0], transcript="newer")])
    await _store(session_factory, [{"message_id": 7, "channel": "tg", "text": "msg",
                                    "date": "2026-03-01T00:00:00Z"}], source_type="telegram")
    rows = await et.load_rows(session_factory)
    assert et.export(rows, tmp_path, "youtube").items == 3
    first = {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
    assert not (tmp_path / "tg").exists()
    assert json.loads((tmp_path / "fin-guy/2026-01/2026-01-15_AAA.json").read_text())["transcript"] == "newer"
    et.export(rows, tmp_path, "youtube")
    assert {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()} == first
    et.export(rows, tmp_path, "telegram")
    # telegram ids are "<channel>:<message_id>" (message ids are only unique per channel)
    assert (tmp_path / "tg/2026-03/2026-03-01_tg-7.json").exists()


@pytest.mark.asyncio
async def test_export_skips_failed_items_and_keeps_telegram_link(session_factory, tmp_path):
    await _store(session_factory, ITEMS[:1])
    await _store(session_factory, [{"video_id": "AAA", "status": "failed", "error": "blocked"},
                                   {"video_id": "DDD", "status": "failed", "error": "blocked"}])
    await _store(session_factory, [{"message_id": 9, "channel": "tg", "text": "msg",
                                    "message_link": "https://t.me/tg/9",
                                    "date": "2026-03-01T00:00:00Z"}], source_type="telegram")
    assert et.export(await et.load_rows(session_factory), tmp_path).items == 2
    assert not (tmp_path / "unknown").exists()
    assert json.loads((tmp_path / "fin-guy/2026-01/2026-01-15_AAA.json").read_text())["transcript"] == "hello"
    rows = list(csv.DictReader(open(tmp_path / "tg" / "index.csv", encoding="utf-8")))
    assert rows[0]["url"] == "https://t.me/tg/9"


SLIM = {k: v for k, v in ITEMS[0].items() if not k.startswith("transcript")}  # the ledger's copy
A_FILE = "fin-guy/2026-01/2026-01-15_AAA.json"


def _transcript_file(folder, video_id, text):
    path = folder / "youtube" / f"{video_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"video_id": video_id, "source": "captions", "transcript": text,
                                "segments": [{"start": 0, "text": text}] if text else []}))
    return folder


@pytest.mark.asyncio
@pytest.mark.parametrize("blank", [{}, {"transcript": None}, {"transcript": "  \n"}])
async def test_newer_item_without_text_does_not_replace_one_with_text(session_factory, tmp_path, blank):
    await _store(session_factory, ITEMS[:1])
    await _store(session_factory, [{**SLIM, **blank}])
    stats = et.export(await et.load_rows(session_factory), tmp_path)
    assert json.loads((tmp_path / A_FILE).read_text())["transcript"] == "hello"
    assert (stats.items, stats.blank) == (1, 0)


@pytest.mark.asyncio
async def test_text_missing_in_the_database_comes_from_the_transcript_folder(session_factory, tmp_path):
    await _store(session_factory, [SLIM, dict(ITEMS[2], transcript=" "), ITEMS[1]])
    folder = _transcript_file(tmp_path / "t", "AAA", "from the folder")
    _transcript_file(folder, "CCC", "  ")  # a blank file is no text either
    _transcript_file(folder, "BBB", "not used")  # the database has this one
    stats = et.export(await et.load_rows(session_factory), tmp_path / "out", transcripts=folder)
    rec = json.loads((tmp_path / "out" / A_FILE).read_text())
    assert rec["transcript"] == "from the folder" and rec["transcript_source"] == "captions"
    assert rec["transcript_segments"] == [{"start": 0, "text": "from the folder"}]
    assert "שלום עולם" in (tmp_path / "out/ערוץ-הכסף/2026-02/2026-02-03_BBB.json").read_text(encoding="utf-8")
    assert (stats.items, stats.from_folder, stats.blank) == (3, 1, 1)


@pytest.mark.asyncio
async def test_a_file_with_text_is_never_overwritten_by_an_empty_one(session_factory, tmp_path):
    await _store(session_factory, [SLIM])
    rows = await et.load_rows(session_factory)
    target = tmp_path / A_FILE
    target.parent.mkdir(parents=True)
    before = json.dumps({"item_id": "AAA", "transcript": "kept"}).encode()
    target.write_bytes(before)
    stats = et.export(rows, tmp_path)
    assert target.read_bytes() == before
    assert (stats.kept, stats.blank) == (1, 0)
    index = list(csv.DictReader(open(tmp_path / "fin-guy/index.csv", encoding="utf-8")))
    assert index[0]["transcript_chars"] == "4"

    target.write_text("{broken")  # unreadable = no text to protect
    assert et.export(rows, tmp_path).blank == 1
    assert json.loads(target.read_text())["transcript"] == ""


@pytest.mark.asyncio
async def test_main_prints_the_blanks_per_source(session_factory, tmp_path, monkeypatch, capsys):
    await _store(session_factory, [SLIM, ITEMS[1]])
    await _store(session_factory, [{"message_id": 7, "channel": "tg", "text": "",
                                    "date": "2026-03-01T00:00:00Z"}], source_type="telegram")
    monkeypatch.setattr(et, "AsyncSessionLocal", session_factory)
    await et.main(et.parse_args(["--out", str(tmp_path)]))
    out = capsys.readouterr().out
    assert "exported 3 item(s)" in out
    assert "2 item(s) without text: telegram 1, youtube 1" in out
    with pytest.raises(SystemExit, match="not a folder"):
        await et.main(et.parse_args(["--out", str(tmp_path), "--transcripts", str(tmp_path / "no")]))


@pytest.mark.asyncio
async def test_transcript_of_a_video_id_starting_with_a_dash_is_found(session_factory, tmp_path):
    await _store(session_factory, [{**SLIM, "video_id": "-aa_B"}])
    folder = _transcript_file(tmp_path / "t", "-aa_B", "found")
    stats = et.export(await et.load_rows(session_factory), tmp_path / "out", transcripts=folder)
    assert stats.from_folder == 1 and stats.blank == 0


@pytest.mark.asyncio
async def test_folder_file_with_its_text_under_another_key_is_used(session_factory, tmp_path):
    await _store(session_factory, [SLIM])
    path = tmp_path / "t/youtube/AAA.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"text": "other key"}))
    et.export(await et.load_rows(session_factory), tmp_path / "out", transcripts=tmp_path / "t")
    assert json.loads((tmp_path / "out" / A_FILE).read_text())["transcript"] == "other key"


@pytest.mark.asyncio
@pytest.mark.parametrize("target", [A_FILE, "fin-guy/index.csv"])
async def test_an_interrupted_write_leaves_the_old_file_whole(session_factory, tmp_path, monkeypatch, target):
    await _store(session_factory, ITEMS[:1])
    et.export(await et.load_rows(session_factory), tmp_path)
    before = (tmp_path / target).read_bytes()
    await _store(session_factory, [dict(ITEMS[0], transcript="much newer text")])
    real = et.os.replace

    def replace(src, dst):
        if str(dst).endswith(target):
            raise OSError("disk full")
        return real(src, dst)

    monkeypatch.setattr(et.os, "replace", replace)
    with pytest.raises(OSError, match="disk full"):
        et.export(await et.load_rows(session_factory), tmp_path)
    assert (tmp_path / target).read_bytes() == before
    assert not list(tmp_path.rglob("*.tmp"))

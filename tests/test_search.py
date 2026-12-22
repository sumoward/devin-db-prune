from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from devin_db_prune.cli import main, search_transcripts


def test_search_transcripts_json_and_jsonl(tmp_path: Path):
    tdir = tmp_path / "transcripts"
    tdir.mkdir()
    (tdir / "sess-001.json").write_text(
        json.dumps(
            {
                "session_id": "sess-001",
                "branch": "feat/payments",
                "messages": [
                    {"role": "assistant", "content": "Running pytest tests/test_billing.py"},
                ],
            }
        ),
        encoding="utf-8",
    )
    (tdir / "sess-002.jsonl").write_text(
        json.dumps({"branch": "main", "command": "git rebase origin/main"}) + "\n",
        encoding="utf-8",
    )

    hits = search_transcripts("pytest", transcripts_dir=tdir, source="transcripts")
    assert len(hits) == 1
    assert hits[0].session_id == "sess-001"
    assert hits[0].branch == "feat/payments"
    assert "pytest" in hits[0].snippet

    hits_branch = search_transcripts("git rebase", transcripts_dir=tdir, branch_filter="main", source="transcripts")
    assert len(hits_branch) == 1
    assert hits_branch[0].session_id == "sess-002"

    assert search_transcripts("git rebase", transcripts_dir=tdir, branch_filter="other", source="transcripts") == []


def test_search_sessions_db_prompt_history(tmp_path: Path):
    db = tmp_path / "sessions.db"
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE sessions (id TEXT PRIMARY KEY, last_activity_at INTEGER, hidden INTEGER)")
    conn.execute("CREATE TABLE prompt_history (id INTEGER PRIMARY KEY, session_id TEXT, prompt TEXT)")
    conn.execute("INSERT INTO sessions VALUES ('s-db-1', 1700000000, 0)")
    conn.execute("INSERT INTO prompt_history (session_id, prompt) VALUES ('s-db-1', 'deploy worker to cloudflare')")
    conn.commit()
    conn.close()

    hits = search_transcripts("cloudflare", db_path=db, source="db")
    assert len(hits) == 1
    assert hits[0].source == "db:prompt_history"
    assert hits[0].session_id == "s-db-1"


def test_cli_search_json_output(tmp_path: Path, capsys):
    tdir = tmp_path / "transcripts"
    tdir.mkdir()
    (tdir / "sess-xyz.json").write_text(json.dumps({"cmd": "cargo clippy --all-targets"}), encoding="utf-8")

    rc = main(["--json", "search", "clippy", "--transcripts-dir", str(tdir), "--source", "transcripts"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert len(payload) == 1
    assert payload[0]["session_id"] == "sess-xyz"

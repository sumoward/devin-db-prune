from __future__ import annotations

import sqlite3
import tempfile
import time
import unittest
from pathlib import Path

from devin_db_prune.cli import checkpoint_wal, get_stats, prune_sessions

_FTS5_OPTS = (
    "content = '', contentless_delete = 1, "
    if sqlite3.sqlite_version_info >= (3, 43, 0)
    else ""
)

SCHEMA_SQL = f"""
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE sessions (
  id TEXT PRIMARY KEY,
  working_directory TEXT NOT NULL,
  backend_type TEXT NOT NULL,
  model TEXT NOT NULL,
  agent_mode TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  last_activity_at INTEGER NOT NULL,
  title TEXT,
  hidden INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE message_nodes (
  row_id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  node_id INTEGER NOT NULL,
  parent_node_id INTEGER,
  chat_message TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  metadata TEXT,
  FOREIGN KEY (session_id) REFERENCES sessions(id),
  UNIQUE(session_id, node_id)
);

CREATE VIRTUAL TABLE message_search USING fts5(
  content,
  {_FTS5_OPTS}tokenize = 'unicode61'
);

CREATE TRIGGER message_search_after_insert
AFTER INSERT ON message_nodes
WHEN json_valid(new.chat_message) AND json_extract(new.chat_message, '$.role') = 'assistant'
BEGIN
  INSERT INTO message_search (rowid, content)
  VALUES (new.row_id, json_extract(new.chat_message, '$.content'));
END;

CREATE TRIGGER message_search_after_delete
AFTER DELETE ON message_nodes
BEGIN
  DELETE FROM message_search WHERE rowid = old.row_id;
END;

CREATE TABLE tool_call_state (
  session_id TEXT NOT NULL,
  tool_call_id TEXT NOT NULL,
  tool_call_json TEXT,
  tool_call_update_json TEXT,
  PRIMARY KEY (session_id, tool_call_id),
  FOREIGN KEY (session_id) REFERENCES sessions(id)
);

CREATE TABLE rendered_commits (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  sequence_number INTEGER NOT NULL,
  rendered_html TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  FOREIGN KEY (session_id) REFERENCES sessions(id)
);

CREATE TABLE subagent_heads (
  session_id TEXT NOT NULL,
  agent_id TEXT NOT NULL,
  chain_node_id INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (session_id, agent_id),
  FOREIGN KEY (session_id) REFERENCES sessions(id)
);

CREATE TABLE live_row_times (
  session_id TEXT NOT NULL,
  row_key TEXT NOT NULL,
  started_at TEXT NOT NULL,
  PRIMARY KEY (session_id, row_key)
);

CREATE TABLE prompt_history (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  content TEXT NOT NULL,
  timestamp INTEGER NOT NULL,
  session_id TEXT NOT NULL,
  is_shell INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE session_window_tools (
  session_id TEXT PRIMARY KEY,
  window_tools_json TEXT NOT NULL,
  FOREIGN KEY (session_id) REFERENCES sessions(id) ON DELETE CASCADE
);
"""


def _seed_db(db_path: Path, now: int) -> None:
    conn = sqlite3.connect(str(db_path))
    conn.executescript(SCHEMA_SQL)
    sessions = [
        ("s-old", "/tmp/a", "local", "swe-2-1", "normal", now - 40 * 86400, now - 40 * 86400, "Old", 0),
        ("s-hidden", "/tmp/b", "local", "swe-2-1", "normal", now - 5 * 86400, now - 5 * 86400, "Hidden", 1),
        ("s-recent", "/tmp/c", "local", "swe-2-1", "normal", now - 1 * 86400, now - 1 * 86400, "Recent", 0),
    ]
    conn.executemany("INSERT INTO sessions VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", sessions)
    for sid in ("s-old", "s-hidden", "s-recent"):
        conn.execute(
            "INSERT INTO message_nodes (session_id, node_id, chat_message, created_at) VALUES (?, 1, ?, ?)",
            (sid, '{"role":"assistant","content":"hello ' + sid + ' ' + ("x" * 2048) + '"}', now),
        )
        conn.execute("INSERT INTO tool_call_state VALUES (?, 'tc-1', '{}', '{}')", (sid,))
        conn.execute("INSERT INTO rendered_commits (session_id, sequence_number, rendered_html, created_at) VALUES (?, 1, '<p>x</p>', ?)", (sid, now))
        conn.execute("INSERT INTO subagent_heads VALUES (?, 'ag-1', 1, ?)", (sid, now))
        conn.execute("INSERT INTO live_row_times VALUES (?, 'r1', '2026-12-01')", (sid,))
        conn.execute("INSERT INTO prompt_history (content, timestamp, session_id) VALUES ('hi', ?, ?)", (now, sid))
        conn.execute("INSERT INTO session_window_tools VALUES (?, '[]')", (sid,))
    conn.commit()
    conn.close()


class TestDevinDbPrune(unittest.TestCase):
    def test_stats_dry_run_prune_and_wal_truncate(self) -> None:
        now = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "sessions.db"
            _seed_db(db, now)

            stats = get_stats(db)
            self.assertEqual(stats["row_counts"]["sessions"], 3)
            self.assertEqual(stats["row_counts"]["message_nodes"], 3)

            dry = prune_sessions(db, older_than_days=30, dry_run=True, now_unix=now)
            self.assertEqual(dry.matched_sessions, 1)
            self.assertEqual(dry.deleted_rows["sessions"], 1)
            self.assertEqual(get_stats(db)["row_counts"]["sessions"], 3)

            res = prune_sessions(db, older_than_days=30, vacuum=True, now_unix=now)
            self.assertEqual(res.matched_sessions, 1)
            self.assertTrue(res.vacuumed)
            self.assertEqual(res.after["wal_bytes"], 0)
            self.assertEqual(get_stats(db)["row_counts"]["sessions"], 2)
            self.assertEqual(get_stats(db)["row_counts"]["message_nodes"], 2)

            # Verify FTS5 trigger deleted s-old from message_search
            conn = sqlite3.connect(str(db))
            hits = conn.execute("SELECT rowid FROM message_search WHERE message_search MATCH 'old'").fetchall()
            conn.close()
            self.assertEqual(hits, [])

    def test_keep_latest_and_hidden_only(self) -> None:
        now = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            db = Path(td) / "sessions.db"
            _seed_db(db, now)

            res = prune_sessions(db, hidden_only=True, keep_latest=1, now_unix=now)
            self.assertEqual(res.matched_sessions, 1)
            self.assertEqual(get_stats(db)["row_counts"]["sessions"], 2)

            chk = checkpoint_wal(db)
            self.assertFalse(chk["busy"])
            self.assertEqual(chk["after"]["wal_bytes"], 0)


if __name__ == "__main__":
    unittest.main()

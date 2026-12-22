from __future__ import annotations

import argparse
import json
import os
import platform
import sqlite3
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable

# Child tables referencing sessions(id) in Devin CLI's sessions.db schema.
# Deleting in this order satisfies FOREIGN KEY constraints and fires
# message_search_after_delete so FTS5 stays in sync.
CHILD_TABLES: tuple[str, ...] = (
    "message_nodes",
    "tool_call_state",
    "rendered_commits",
    "subagent_heads",
    "live_row_times",
    "prompt_history",
    "session_window_tools",
)


def default_db_path() -> Path:
    env = os.environ.get("DEVIN_SESSIONS_DB")
    if env:
        return Path(env).expanduser()
    system = platform.system()
    if system == "Darwin":
        return Path.home() / "Library" / "Application Support" / "devin" / "cli" / "sessions.db"
    if system == "Windows":
        appdata = os.environ.get("APPDATA") or str(Path.home() / "AppData" / "Roaming")
        return Path(appdata) / "devin" / "cli" / "sessions.db"
    xdg = os.environ.get("XDG_DATA_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "share"
    return base / "devin" / "cli" / "sessions.db"


def _file_sizes(db_path: Path) -> dict[str, int]:
    sizes: dict[str, int] = {}
    for suffix, key in (("", "db_bytes"), ("-wal", "wal_bytes"), ("-shm", "shm_bytes")):
        p = Path(f"{db_path}{suffix}")
        sizes[key] = p.stat().st_size if p.exists() else 0
    sizes["total_bytes"] = sizes["db_bytes"] + sizes["wal_bytes"] + sizes["shm_bytes"]
    return sizes


def _fmt_bytes(num: int) -> str:
    value = float(num)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1024 or unit == "TB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024
    return f"{num} B"


def _connect(db_path: Path, busy_timeout_ms: int = 10000) -> sqlite3.Connection:
    if not db_path.exists():
        raise FileNotFoundError(f"sessions.db not found at {db_path}")
    conn = sqlite3.connect(str(db_path), timeout=busy_timeout_ms / 1000.0)
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def _existing_tables(conn: sqlite3.Connection) -> set[str]:
    rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    return {r[0] for r in rows}


def _normalize_timestamp_seconds(ts: int | float) -> float:
    # Devin CLI stores timestamps as Unix epoch seconds or milliseconds; normalize to seconds.
    return ts / 1000.0 if ts > 10_000_000_000 else float(ts)


def _timestamp_scale(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT MAX(last_activity_at) FROM sessions").fetchone()
    max_ts = row[0] if row and row[0] is not None else 0
    return 1000 if max_ts > 10_000_000_000 else 1


def get_stats(db_path: Path, busy_timeout_ms: int = 10000) -> dict:
    sizes = _file_sizes(db_path)
    conn = _connect(db_path, busy_timeout_ms=busy_timeout_ms)
    try:
        tables = _existing_tables(conn)
        counts: dict[str, int] = {}
        for t in ("sessions",) + CHILD_TABLES:
            if t in tables:
                counts[t] = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        bounds = conn.execute(
            "SELECT MIN(last_activity_at), MAX(last_activity_at) FROM sessions"
        ).fetchone()
        oldest = _normalize_timestamp_seconds(bounds[0]) if bounds[0] is not None else None
        newest = _normalize_timestamp_seconds(bounds[1]) if bounds[1] is not None else None
        return {
            "db_path": str(db_path),
            "sizes": sizes,
            "row_counts": counts,
            "oldest_activity_unix": oldest,
            "newest_activity_unix": newest,
        }
    finally:
        conn.close()


def checkpoint_wal(db_path: Path, busy_timeout_ms: int = 10000) -> dict:
    before = _file_sizes(db_path)
    conn = _connect(db_path, busy_timeout_ms=busy_timeout_ms)
    try:
        busy, log_frames, checkpointed = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    finally:
        conn.close()
    after = _file_sizes(db_path)
    return {
        "db_path": str(db_path),
        "busy": bool(busy),
        "log_frames": int(log_frames),
        "checkpointed_frames": int(checkpointed),
        "before": before,
        "after": after,
        "reclaimed_bytes": before["total_bytes"] - after["total_bytes"],
    }


@dataclass
class PruneResult:
    db_path: str
    dry_run: bool
    matched_sessions: int
    deleted_rows: dict[str, int]
    checkpoint: dict | None
    vacuumed: bool
    before: dict[str, int]
    after: dict[str, int]
    reclaimed_bytes: int


def select_sessions_to_prune(
    conn: sqlite3.Connection,
    older_than_days: float | None = None,
    keep_latest: int | None = None,
    hidden_only: bool = False,
    now_unix: float | None = None,
) -> list[str]:
    if older_than_days is None and keep_latest is None and not hidden_only:
        raise ValueError("Specify at least one filter: --older-than-days, --keep-latest, or --hidden-only")

    now = time.time() if now_unix is None else now_unix
    scale = _timestamp_scale(conn)
    rows = conn.execute(
        "SELECT id, last_activity_at, hidden FROM sessions ORDER BY last_activity_at DESC, id ASC"
    ).fetchall()

    protected_ids: set[str] = set()
    if keep_latest is not None:
        if keep_latest < 0:
            raise ValueError("--keep-latest must be >= 0")
        protected_ids = {r["id"] for r in rows[:keep_latest]}

    cutoff_raw = None
    if older_than_days is not None:
        if older_than_days < 0:
            raise ValueError("--older-than-days must be >= 0")
        cutoff_raw = int((now - older_than_days * 86400.0) * scale)

    selected: list[str] = []
    for r in rows:
        sid = r["id"]
        if sid in protected_ids:
            continue
        if hidden_only and not r["hidden"]:
            continue
        if cutoff_raw is not None and r["last_activity_at"] >= cutoff_raw:
            continue
        selected.append(sid)
    return selected


def _chunked(items: list[str], size: int = 400) -> Iterable[list[str]]:
    for idx in range(0, len(items), size):
        yield items[idx : idx + size]


def prune_sessions(
    db_path: Path,
    older_than_days: float | None = None,
    keep_latest: int | None = None,
    hidden_only: bool = False,
    dry_run: bool = False,
    vacuum: bool = False,
    busy_timeout_ms: int = 10000,
    now_unix: float | None = None,
) -> PruneResult:
    before = _file_sizes(db_path)
    conn = _connect(db_path, busy_timeout_ms=busy_timeout_ms)
    deleted_rows: dict[str, int] = {}
    checkpoint_info: dict | None = None
    vacuumed = False
    try:
        tables = _existing_tables(conn)
        targets = select_sessions_to_prune(
            conn,
            older_than_days=older_than_days,
            keep_latest=keep_latest,
            hidden_only=hidden_only,
            now_unix=now_unix,
        )
        if dry_run or not targets:
            for table in CHILD_TABLES:
                if table in tables:
                    count = 0
                    for chunk in _chunked(targets):
                        placeholders = ",".join("?" for _ in chunk)
                        count += conn.execute(
                            f"SELECT COUNT(*) FROM {table} WHERE session_id IN ({placeholders})",
                            chunk,
                        ).fetchone()[0]
                    deleted_rows[table] = count
            deleted_rows["sessions"] = len(targets)
        else:
            with conn:
                for table in CHILD_TABLES:
                    if table not in tables:
                        continue
                    removed = 0
                    for chunk in _chunked(targets):
                        placeholders = ",".join("?" for _ in chunk)
                        cur = conn.execute(
                            f"DELETE FROM {table} WHERE session_id IN ({placeholders})",
                            chunk,
                        )
                        removed += cur.rowcount
                    deleted_rows[table] = removed
                removed_sessions = 0
                for chunk in _chunked(targets):
                    placeholders = ",".join("?" for _ in chunk)
                    cur = conn.execute(
                        f"DELETE FROM sessions WHERE id IN ({placeholders})",
                        chunk,
                    )
                    removed_sessions += cur.rowcount
                deleted_rows["sessions"] = removed_sessions

            busy, log_frames, checkpointed = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            checkpoint_info = {
                "busy": bool(busy),
                "log_frames": int(log_frames),
                "checkpointed_frames": int(checkpointed),
            }
            if vacuum:
                conn.execute("VACUUM")
                vacuumed = True
                busy2, log2, chk2 = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                checkpoint_info = {
                    "busy": bool(busy2),
                    "log_frames": int(log2),
                    "checkpointed_frames": int(chk2),
                }
    finally:
        conn.close()

    after = _file_sizes(db_path)
    return PruneResult(
        db_path=str(db_path),
        dry_run=dry_run,
        matched_sessions=len(targets),
        deleted_rows=deleted_rows,
        checkpoint=checkpoint_info,
        vacuumed=vacuumed,
        before=before,
        after=after,
        reclaimed_bytes=before["total_bytes"] - after["total_bytes"],
    )


def default_transcripts_dir(db_path: Path | None = None) -> Path:
    env = os.environ.get("DEVIN_TRANSCRIPTS_DIR")
    if env:
        return Path(env).expanduser()
    base = (db_path or default_db_path()).parent
    return base / "transcripts"


@dataclass
class SearchHit:
    source: str
    session_id: str
    location: str
    branch: str | None
    snippet: str


def _extract_strings(obj: object) -> Iterable[str]:
    if isinstance(obj, str):
        yield obj
    elif isinstance(obj, dict):
        for v in obj.values():
            yield from _extract_strings(v)
    elif isinstance(obj, list):
        for item in obj:
            yield from _extract_strings(item)


def _make_snippet(text: str, query: str, case_sensitive: bool, radius: int = 80) -> str:
    hay = text if case_sensitive else text.lower()
    needle = query if case_sensitive else query.lower()
    idx = hay.find(needle)
    if idx < 0:
        return text[: radius * 2].replace("\n", " ")
    start = max(0, idx - radius)
    end = min(len(text), idx + len(query) + radius)
    snippet = text[start:end].replace("\n", " ")
    if start > 0:
        snippet = "..." + snippet
    if end < len(text):
        snippet = snippet + "..."
    return snippet


def search_transcripts(
    query: str,
    transcripts_dir: Path | None = None,
    db_path: Path | None = None,
    session_filter: str | None = None,
    branch_filter: str | None = None,
    case_sensitive: bool = False,
    limit: int = 50,
    source: str = "all",
    busy_timeout_ms: int = 10000,
) -> list[SearchHit]:
    if not query:
        raise ValueError("Search query must not be empty")
    if limit <= 0:
        raise ValueError("--limit must be > 0")

    hits: list[SearchHit] = []
    needle = query if case_sensitive else query.lower()

    if source in ("all", "transcripts"):
        tdir = transcripts_dir or default_transcripts_dir(db_path)
        if tdir.is_dir():
            files = sorted(
                (p for p in tdir.iterdir() if p.is_file() and p.suffix in (".json", ".jsonl")),
                key=lambda p: p.stat().st_mtime,
                reverse=True,
            )
            for path in files:
                if len(hits) >= limit:
                    break
                sid = path.stem
                if session_filter and session_filter not in sid:
                    continue
                try:
                    raw = path.read_text(encoding="utf-8", errors="replace")
                except OSError:
                    continue
                branch: str | None = None
                texts: list[str] = []
                if path.suffix == ".jsonl":
                    for line in raw.splitlines():
                        line = line.strip()
                        if not line:
                            continue
                        try:
                            parsed = json.loads(line)
                            if branch is None and isinstance(parsed, dict):
                                b = parsed.get("branch") or parsed.get("git_branch")
                                if isinstance(b, str) and b:
                                    branch = b
                            texts.extend(_extract_strings(parsed))
                        except json.JSONDecodeError:
                            texts.append(line)
                else:
                    try:
                        parsed = json.loads(raw)
                        if isinstance(parsed, dict):
                            b = parsed.get("branch") or parsed.get("git_branch")
                            if isinstance(b, str) and b:
                                branch = b
                            if isinstance(parsed.get("session_id"), str) and parsed["session_id"]:
                                sid = parsed["session_id"]
                        texts.extend(_extract_strings(parsed))
                    except json.JSONDecodeError:
                        texts.append(raw)
                if session_filter and session_filter not in sid:
                    continue
                if branch_filter and (not branch or branch_filter.lower() not in branch.lower()):
                    continue
                for text in texts:
                    hay = text if case_sensitive else text.lower()
                    if needle in hay:
                        hits.append(
                            SearchHit(
                                source="transcript",
                                session_id=sid,
                                location=str(path),
                                branch=branch,
                                snippet=_make_snippet(text, query, case_sensitive),
                            )
                        )
                        if len(hits) >= limit:
                            break

    if source in ("all", "db") and len(hits) < limit:
        db = db_path or default_db_path()
        if db.exists():
            conn = _connect(db, busy_timeout_ms=busy_timeout_ms)
            try:
                tables = _existing_tables(conn)
                for table in ("prompt_history", "message_nodes"):
                    if table not in tables or len(hits) >= limit:
                        continue
                    cols = [r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
                    text_cols = [c for c in cols if c in ("content", "text", "prompt", "body", "message")]
                    if not text_cols:
                        continue
                    sid_col = "session_id" if "session_id" in cols else None
                    select_cols = ([sid_col] if sid_col else []) + text_cols
                    rows = conn.execute(f"SELECT {', '.join(select_cols)} FROM {table}").fetchall()
                    for row in rows:
                        if len(hits) >= limit:
                            break
                        sid = str(row[sid_col]) if sid_col and row[sid_col] is not None else "unknown"
                        if session_filter and session_filter not in sid:
                            continue
                        if branch_filter:
                            continue
                        for col in text_cols:
                            val = row[col]
                            if not isinstance(val, str):
                                continue
                            hay = val if case_sensitive else val.lower()
                            if needle in hay:
                                hits.append(
                                    SearchHit(
                                        source=f"db:{table}",
                                        session_id=sid,
                                        location=f"{db}#{table}.{col}",
                                        branch=None,
                                        snippet=_make_snippet(val, query, case_sensitive),
                                    )
                                )
                                break
            finally:
                conn.close()

    return hits


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="devin-db-prune",
        description="Safe SQLite WAL checkpoint and retention pruner for Devin CLI sessions.db",
    )
    p.add_argument("--db", type=Path, default=default_db_path(), help="Path to sessions.db")
    p.add_argument("--busy-timeout-ms", type=int, default=10000, help="SQLite busy timeout in ms")
    p.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output")

    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("stats", help="Show sessions.db, -wal, -shm sizes and row counts")
    sub.add_parser("checkpoint", help="Run PRAGMA wal_checkpoint(TRUNCATE) without deleting sessions")

    pr = sub.add_parser("prune", help="Prune old or excess sessions and truncate the WAL")
    pr.add_argument("--older-than-days", type=float, default=None, help="Delete sessions inactive for N+ days")
    pr.add_argument("--keep-latest", type=int, default=None, help="Always keep the N most recently active sessions")
    pr.add_argument("--hidden-only", action="store_true", help="Only delete sessions marked hidden=1")
    pr.add_argument("--dry-run", action="store_true", help="Report what would be deleted without modifying the DB")
    pr.add_argument("--vacuum", action="store_true", help="Run VACUUM after pruning to shrink sessions.db on disk")

    sr = sub.add_parser("search", help="Search Devin CLI transcripts and sessions.db across sessions")
    sr.add_argument("query", help="Substring to search for (e.g., command, file path, error text)")
    sr.add_argument("--transcripts-dir", type=Path, default=None, help="Override transcripts directory")
    sr.add_argument("--session", default=None, help="Filter by session ID substring")
    sr.add_argument("--branch", default=None, help="Filter transcript matches by git branch substring")
    sr.add_argument("--source", choices=("all", "transcripts", "db"), default="all", help="Where to search")
    sr.add_argument("--case-sensitive", action="store_true", help="Match case sensitively")
    sr.add_argument("--limit", type=int, default=50, help="Maximum matches to return (default 50)")
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "stats":
            res = get_stats(args.db, busy_timeout_ms=args.busy_timeout_ms)
            if args.as_json:
                print(json.dumps(res, indent=2))
            else:
                s = res["sizes"]
                print(f"DB:    {res['db_path']}")
                print(f"Sizes: db={_fmt_bytes(s['db_bytes'])}  wal={_fmt_bytes(s['wal_bytes'])}  shm={_fmt_bytes(s['shm_bytes'])}  total={_fmt_bytes(s['total_bytes'])}")
                print("Rows:")
                for k, v in res["row_counts"].items():
                    print(f"  {k}: {v}")
            return 0

        if args.command == "checkpoint":
            res = checkpoint_wal(args.db, busy_timeout_ms=args.busy_timeout_ms)
            if args.as_json:
                print(json.dumps(res, indent=2))
            else:
                print(f"WAL checkpoint(TRUNCATE): busy={res['busy']} log={res['log_frames']} checkpointed={res['checkpointed_frames']}")
                print(f"WAL size: {_fmt_bytes(res['before']['wal_bytes'])} -> {_fmt_bytes(res['after']['wal_bytes'])} (reclaimed {_fmt_bytes(res['reclaimed_bytes'])})")
            return 0

        if args.command == "prune":
            res = prune_sessions(
                args.db,
                older_than_days=args.older_than_days,
                keep_latest=args.keep_latest,
                hidden_only=args.hidden_only,
                dry_run=args.dry_run,
                vacuum=args.vacuum,
                busy_timeout_ms=args.busy_timeout_ms,
            )
            if args.as_json:
                print(json.dumps(asdict(res), indent=2))
            else:
                mode = "DRY RUN" if res.dry_run else "PRUNED"
                print(f"[{mode}] matched_sessions={res.matched_sessions} vacuumed={res.vacuumed}")
                for k, v in res.deleted_rows.items():
                    if v:
                        print(f"  {k}: {v} rows")
                print(f"Total size: {_fmt_bytes(res.before['total_bytes'])} -> {_fmt_bytes(res.after['total_bytes'])} (reclaimed {_fmt_bytes(res.reclaimed_bytes)})")
            return 0

        if args.command == "search":
            hits = search_transcripts(
                args.query,
                transcripts_dir=args.transcripts_dir,
                db_path=args.db,
                session_filter=args.session,
                branch_filter=args.branch,
                case_sensitive=args.case_sensitive,
                limit=args.limit,
                source=args.source,
                busy_timeout_ms=args.busy_timeout_ms,
            )
            if args.as_json:
                print(json.dumps([asdict(h) for h in hits], indent=2))
            elif not hits:
                print("No matches found.")
            else:
                for h in hits:
                    br = f" [{h.branch}]" if h.branch else ""
                    print(f"[{h.source}] session={h.session_id}{br}: {h.snippet}")
            return 0
    except (FileNotFoundError, ValueError, sqlite3.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

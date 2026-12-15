# devin-db-prune

Safe SQLite WAL checkpoint and age-based retention pruner for Devin CLI's `sessions.db` (addresses [CognitionAI/devin-cli#48](https://github.com/CognitionAI/devin-cli/issues/48)).

Long-lived `devin` / `devin acp` sessions accumulate gigabytes in `message_nodes`, `tool_call_state`, and an untruncated `sessions.db-wal` sidecar. `devin-db-prune` safely deletes child rows in foreign-key order (firing `message_search_after_delete` so FTS5 stays consistent), runs `PRAGMA wal_checkpoint(TRUNCATE)`, and optionally `VACUUM`s the database.

## Install

```bash
pip install -e .
```

Zero third-party dependencies (Python 3.10+ stdlib only).

## Usage

```bash
# Inspect DB, WAL, and per-table row counts
devin-db-prune stats

# Truncate sessions.db-wal without deleting any sessions
devin-db-prune checkpoint

# Preview what would be pruned
devin-db-prune prune --older-than-days 30 --keep-latest 50 --dry-run

# Prune sessions inactive for 30+ days (keeping at least 50), truncate WAL, and reclaim disk space
devin-db-prune prune --older-than-days 30 --keep-latest 50 --vacuum
```

## Optional daily systemd user timer (Linux / Omarchy)

```bash
mkdir -p ~/.config/systemd/user
cp contrib/systemd/devin-db-prune.{service,timer} ~/.config/systemd/user/
systemctl --user enable --now devin-db-prune.timer
```

## Documentation

- [Wiki](https://github.com/sumoward/devin-db-prune/wiki) — project notes and AI lessons learned. In-repo seed pages are under [`wiki/`](wiki/Home.md) until published to the GitHub wiki.
- [Contributing](CONTRIBUTING.md)
- [Security](SECURITY.md)
- [Code of Conduct](CODE_OF_CONDUCT.md)
- Licence: MIT — see [`LICENSE`](LICENSE).

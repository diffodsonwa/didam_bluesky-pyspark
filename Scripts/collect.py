#!/usr/bin/env python3
"""Collect the Bluesky repositories of the accounts in first_150k_accounts.csv.gz straight into Parquet tables.

Each account's repository is downloaded (com.atproto.sync.getRepo) into memory, decoded, and its records are
added to Parquet tables; repository files are never written to disk.

    pip install libipld pyarrow
    python3 collect.py first_150k_accounts.csv.gz --out data --limit 20                 # small test
    python3 collect.py first_150k_accounts.csv.gz --out data                            # full run, records up to 2024-01-01
    python3 collect.py first_150k_accounts.csv.gz --out data_all --until none           # all records, no date cut
    python3 collect.py first_150k_accounts.csv.gz --out data --report                   # progress only

Stop with Ctrl-C at any time and rerun the same command to continue. See README.md for the tables.
"""
from __future__ import annotations

import argparse
import csv
import gzip 
import logging
import os
import queue
import signal
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any, List, Optional, Tuple

from fetcher import TERMINAL, Fetcher, Job
from repo_decode import SCHEMAS, Rows, parse_until, remove_uncommitted, write_parts

logger = logging.getLogger("collect")


class State:
    """<out>/state.sqlite: one row per account, the committed Parquet batches, and run settings."""

    def __init__(self, path: Path) -> None:
        self.db = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.db.execute("pragma journal_mode=wal")
        self.db.execute("""create table if not exists acct (did text primary key, created_at text, pds text,
            list_status text, status text, http int, err text, bytes int, saved int, attempts int default 0,
            fetched_at real, batch int)""")
        self.db.execute("create table if not exists batches (batch int primary key, accounts int, finished real)")
        self.db.execute("create table if not exists meta (key text primary key, value text)")
        self.lock = threading.Lock()

    def load(self, csv_path: Path) -> int:
        if self.db.execute("select count(*) from acct").fetchone()[0]:
            return 0
        with (gzip.open if csv_path.suffix == ".gz" else open)(csv_path, "rt", newline="") as f:
            rows = ((r["did"], r["created_at"], r["pds"], r["status"]) for r in csv.DictReader(f))
            self.db.execute("begin")
            self.db.executemany("insert or ignore into acct (did, created_at, pds, list_status) values (?,?,?,?)", rows)
            self.db.execute("commit")
        return self.db.execute("select count(*) from acct").fetchone()[0]

    def check_setting(self, key: str, value: str) -> None:
        """Refuse to mix outputs made with different settings (e.g. two --until dates) in one folder."""
        row = self.db.execute("select value from meta where key=?", (key,)).fetchone()
        if row is None:
            self.db.execute("insert into meta values (?, ?)", (key, value))
        elif row[0] != value:
            raise SystemExit(f"this folder was collected with {key}={row[0]!r}; use another --out for {value!r}")

    def committed(self) -> set:
        return {b for (b,) in self.db.execute("select batch from batches")}

    def pending(self, statuses: List[str], offset: int, limit: Optional[int], max_attempts: int,
                retry_gave_up: bool) -> List[Job]:
        if retry_gave_up:
            self.db.execute("update acct set status='retry', attempts=0 where status='gave_up'")
        where = "" if statuses == ["all"] else f"and list_status in ({','.join('?' * len(statuses))})"
        args: List[Any] = [] if statuses == ["all"] else list(statuses)
        sql = f"select did, pds, attempts, status from acct where 1=1 {where} order by created_at, did limit ? offset ?"
        rows = self.db.execute(sql, args + [limit if limit is not None else -1, offset]).fetchall()
        return [Job(d, p or "", a or 0) for d, p, a, s in rows if s not in TERMINAL and (a or 0) < max_attempts]

    def save(self, job: Job, status: str, http: Optional[int], err: str) -> None:
        with self.lock:
            self.db.execute("update acct set status=?, http=?, err=?, attempts=?, fetched_at=?, pds=? where did=?",
                            (status, http, err[:300], job.attempts, time.time(), job.pds, job.did))

    def commit_batch(self, batch: int, done: List[Tuple[Job, int, int]]) -> None:
        """Mark accounts ok once their rows are on disk (same transaction as the batch record)."""
        with self.lock:
            self.db.execute("begin")
            self.db.executemany(
                "update acct set status='ok', http=200, err='', bytes=?, saved=?, attempts=?, fetched_at=?, pds=?, "
                "batch=? where did=?", [(b, n, j.attempts, time.time(), j.pds, batch, j.did) for j, b, n in done])
            self.db.execute("insert into batches values (?, ?, ?)", (batch, len(done), time.time()))
            self.db.execute("commit")

    def report(self) -> str:
        rows = self.db.execute("select coalesce(status,'(pending)'), count(*), sum(bytes), sum(saved) from acct "
                               "group by 1 order by 2 desc").fetchall()
        lines = [f"{'status':>16} {'accounts':>9}  {'downloaded':>11}  {'records saved':>13}"]
        lines += [f"{s:>16} {n:>9,}  {(b or 0) / 2**30:7.2f} GiB  {r or 0:>13,}" for s, n, b, r in rows]
        return "\n".join(lines)


class Writer(threading.Thread):
    """Collects decoded rows and writes them as Parquet parts every --flush-rows rows (or 10 minutes)."""

    def __init__(self, out: Path, state: State, flush_rows: int) -> None:
        super().__init__(daemon=True)
        self.out, self.state, self.flush_rows = out, state, flush_rows
        self.q: "queue.Queue[Optional[Tuple[Job, Rows]]]" = queue.Queue(maxsize=64)
        self.buf: Rows = {t: [] for t in SCHEMAS}
        self.done: List[Tuple[Job, int, int]] = []
        self.n_rows = 0
        self.batch = max(state.committed(), default=0) + 1
        self.last = time.monotonic()

    def run(self) -> None:
        while True:
            try:
                item = self.q.get(timeout=30)
            except queue.Empty:
                item = ()  # type: ignore[assignment]
            if item is None:
                self.flush()
                return
            if item:
                job, rows = item
                acct = rows["accounts"][0]
                for t, r in rows.items():
                    self.buf[t].extend(r)
                self.n_rows += acct["n_saved"]
                self.done.append((job, acct["car_bytes"], acct["n_saved"]))
            if self.n_rows >= self.flush_rows or time.monotonic() - self.last > 600:
                self.flush()

    def flush(self) -> None:
        self.last = time.monotonic()
        if not self.done:
            return
        write_parts(self.out, self.batch, self.buf)
        self.state.commit_batch(self.batch, self.done)
        logger.info("saved batch %d: %d accounts, %d records", self.batch, len(self.done), self.n_rows)
        self.batch += 1
        self.buf, self.done, self.n_rows = {t: [] for t in SCHEMAS}, [], 0


DEFAULT_UNTIL = "2024-01-01"


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("accounts", type=Path, help="first_150k_accounts.csv.gz")
    p.add_argument("--out", type=Path, default=Path("data"), help="output folder (default: data)")
    p.add_argument("--until", default=DEFAULT_UNTIL,
                   help="keep only records created on or before this UTC date/time (YYYY-MM-DD or ISO-8601; "
                        f"a bare date includes the whole day; default: {DEFAULT_UNTIL}; 'none' keeps everything)")
    p.add_argument("--status", nargs="+", default=["active"],
                   help="list statuses to collect (default: active; 'all' for every account)")
    p.add_argument("--offset", type=int, default=0, help="skip the first N accounts of the list")
    p.add_argument("--limit", type=int, default=None, help="only consider N accounts (for tests)")
    p.add_argument("--workers", type=int, default=32, help="parallel downloads in total (default: 32)")
    p.add_argument("--per-host", type=int, default=4, help="parallel downloads per PDS host (default: 4)")
    p.add_argument("--rate", type=float, default=8.0, help="max requests/s per PDS host (default: 8)")
    p.add_argument("--plc-rate", type=float, default=5.0, help="max requests/s to plc.directory (default: 5)")
    p.add_argument("--decoders", type=int, default=max(1, (os.cpu_count() or 2) - 1),
                   help="decoding processes (default: CPU cores - 1)")
    p.add_argument("--flush-rows", type=int, default=500_000, help="records per Parquet part (default: 500000)")
    p.add_argument("--max-attempts", type=int, default=3, help="attempts before 'gave_up' (default: 3)")
    p.add_argument("--max-bytes", type=int, default=1 << 30,
                   help="skip repositories larger than this, they are decoded in memory (default: 1 GiB)")
    p.add_argument("--timeout", type=float, default=120.0, help="socket timeout in seconds (default: 120)")
    p.add_argument("--retry-gave-up", action="store_true", help="also retry accounts marked gave_up")
    p.add_argument("--report", action="store_true", help="print progress counts and exit")
    p.add_argument("-v", "--verbose", action="store_true")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    if args.until.lower() == "none":
        args.until = None
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    args.out.mkdir(parents=True, exist_ok=True)
    state = State(args.out / "state.sqlite")
    if state.load(args.accounts):
        logger.info("loaded the account list into %s", args.out / "state.sqlite")
    if args.report:
        print(state.report())
        return
    until_us = parse_until(args.until) if args.until else None
    state.check_setting("until", args.until or "none")
    if removed := remove_uncommitted(args.out, state.committed()):
        logger.info("removed %d unfinished part files from an interrupted run", removed)
    jobs = state.pending(args.status, args.offset, args.limit, args.max_attempts, args.retry_gave_up)
    logger.info("%d accounts to collect%s", len(jobs), f" (records up to {args.until})" if args.until else "")
    writer = Writer(args.out, state, args.flush_rows)
    writer.start()
    fetcher = Fetcher(args, state, writer, until_us)

    def on_signal(signum: int, _frame: object) -> None:
        logger.warning("stopping: finishing current downloads and saving (signal %d); rerun to continue", signum)
        fetcher.stop.set()
        with fetcher.cond:
            fetcher.cond.notify_all()

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    fetcher.run(jobs)
    writer.q.put(None)
    writer.join()
    print(state.report())


if __name__ == "__main__":
    main()

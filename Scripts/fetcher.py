"""Download repositories with per-host rate limits, decode them in worker processes, hand rows to the writer.

Used by collect.py; not meant to be run directly.
"""
from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
import time
import urllib.error
import urllib.request
from collections import deque
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass, field
from http.client import HTTPException
from typing import TYPE_CHECKING, Any, Deque, Dict, List, Optional, Tuple

from repo_decode import decode_repo

if TYPE_CHECKING:
    from collect import State, Writer

logger = logging.getLogger("collect")

USER_AGENT = "research-repo-collector/1.0 (academic research)"
PLC_URL = "https://plc.directory/"
TERMINAL = {"ok", "too_large", "RepoNotFound", "RepoTakendown", "RepoDeactivated", "RepoSuspended",
            "did_gone", "no_pds", "not_hosted", "not_car", "car_unusable", "gave_up"}
MOVED_HINTS = {"RepoNotFound", "http404", "AuthMissing", "dns_err", "neterr"}  # check plc.directory once
FINAL_IF_UNMOVED = {"AuthMissing": "not_hosted", "http404": "not_hosted"}  # DNS errors stay retryable
CHUNK = 1 << 20
Result = Tuple[str, Optional[int], str, Optional[bytes], Optional[float]]  # status, http, err, data, retry_after


@dataclass
class Job:
    did: str
    pds: str
    attempts: int
    resolved: bool = False
    not_before: float = 0.0


@dataclass
class Host:
    """Per-host rate limiter and in-flight counter."""
    rate: float
    slots: int
    queue: Deque[Job] = field(default_factory=deque)
    busy: int = 0
    next_at: float = 0.0
    lock: threading.Lock = field(default_factory=threading.Lock)

    def wait_turn(self) -> None:
        with self.lock:
            now = time.monotonic()
            start = max(now, self.next_at)
            self.next_at = start + 1.0 / self.rate
        if start > now:
            time.sleep(start - now)

    def pause(self, seconds: float) -> None:
        with self.lock:
            self.next_at = max(self.next_at, time.monotonic() + seconds)


def _ignore_sigint() -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # Ctrl-C is handled by the main process only


def looks_like_car(head: bytes) -> bool:
    """CAR v1 starts with a varint (header length) followed by a CBOR map; HTML/JSON pages do not."""
    i = 0
    while i < min(len(head), 9) and head[i] & 0x80:
        i += 1
    return i + 1 < len(head) and 0xA0 <= head[i + 1] <= 0xBF


def http_get(url: str, timeout: float) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "*/*"})
    return urllib.request.urlopen(req, timeout=timeout)


def error_name(e: urllib.error.HTTPError) -> str:
    """XRPC error name from the JSON body, else 'http<code>'."""
    try:
        body = json.loads(e.read(65536) or b"{}")
        if isinstance(body, dict) and body.get("error"):
            return str(body["error"])
    except (ValueError, OSError):
        pass
    return f"http{e.code}"


def retry_after_secs(e: urllib.error.HTTPError) -> Optional[float]:
    if not e.headers:
        return None
    retry, reset = e.headers.get("Retry-After"), e.headers.get("ratelimit-reset")
    if retry and retry.isdigit():
        return float(retry)
    if reset and reset.isdigit():
        return max(1.0, float(reset) - time.time())
    return None


class Fetcher:
    def __init__(self, args: argparse.Namespace, state: "State", writer: "Writer", until_us: Optional[int]) -> None:
        self.args, self.state, self.writer, self.until_us = args, state, writer, until_us
        self.hosts: Dict[str, Host] = {}
        self.cond = threading.Condition()
        self.stop = threading.Event()
        self.plc = Host(rate=args.plc_rate, slots=10**6)
        self.pool_lock = threading.Lock()
        self.pool = self._new_pool()
        self.done = 0
        self.t0 = time.monotonic()

    def _new_pool(self) -> ProcessPoolExecutor:
        return ProcessPoolExecutor(self.args.decoders, initializer=_ignore_sigint)

    # ---- scheduling -------------------------------------------------------------------------------------------
    def enqueue(self, job: Job) -> None:
        with self.cond:
            self.hosts.setdefault(job.pds, Host(self.args.rate, self.args.per_host)).queue.append(job)
            self.cond.notify()

    def next_job(self) -> Optional[Tuple[Job, Host]]:
        """Pick a job from a host with a free slot (round robin over hosts)."""
        with self.cond:
            while not self.stop.is_set():
                if not any(h.queue or h.busy for h in self.hosts.values()):
                    return None
                now = time.monotonic()
                for pds in list(self.hosts):
                    h = self.hosts[pds]
                    if not h.queue or h.busy >= h.slots:
                        continue
                    if h.queue[0].not_before > now:  # waiting for its retry back-off
                        h.queue.rotate(-1)
                        continue
                    h.busy += 1
                    self.hosts[pds] = self.hosts.pop(pds)  # move to the end: round robin
                    return h.queue.popleft(), h
                self.cond.wait(0.5)
            return None

    def worker(self) -> None:
        while (picked := self.next_job()) is not None:
            job, host = picked
            data: Optional[bytes] = None
            try:
                data = self.handle(job, host)
            except Exception:  # noqa: BLE001 - one bad account must not kill the worker
                logger.exception("unexpected error on %s", job.did)
                self.state.save(job, "error", None, "unexpected")
            finally:
                with self.cond:  # free the host slot before decoding
                    host.busy -= 1
                    self.cond.notify_all()
            if data is not None:
                self.finish(job, data)

    # ---- one account ------------------------------------------------------------------------------------------
    def handle(self, job: Job, host: Host) -> Optional[bytes]:
        """Download one account; returns the repository bytes when they still need decoding."""
        if not job.pds.startswith("https://"):
            if job.resolved or self.reroute(job, "bad_pds") == "unchanged":
                self.state.save(job, "no_pds", None, f"unusable endpoint {job.pds!r}")
            return None
        job.attempts += 1
        host.wait_turn()
        status, http, err, data, retry_after = self.download(job)
        if http == 429:  # rate limited: wait, and do not count it as an attempt
            status, job.attempts = "http429", job.attempts - 1
            host.pause(retry_after or 60.0)
        elif status in ("neterr", "truncated") or (http or 0) >= 500:
            host.pause(10.0)
        if status in MOVED_HINTS and not job.resolved and self.reroute(job, status) != "unchanged":
            return None
        if status in FINAL_IF_UNMOVED and job.resolved:
            status, err = FINAL_IF_UNMOVED[status], f"{status}: {err}"
        if status == "ok" and data is not None:
            return data
        self.record(job, status, http, err)
        return None

    def finish(self, job: Job, data: bytes) -> None:
        """Decode a downloaded repository and pass its rows to the writer (which marks the account ok)."""
        rows, err = self.decode(data, job)
        if rows is not None:
            self.writer.q.put((job, rows))
            self.tick()
        else:
            self.record(job, "car_unusable", 200, err)

    def record(self, job: Job, status: str, http: Optional[int], err: str) -> None:
        """Store a non-ok outcome; requeue transient ones with back-off."""
        if status not in TERMINAL and job.attempts >= self.args.max_attempts:
            status, err = "gave_up", f"{status}: {err}"
        self.state.save(job, status, http, err)
        if status not in TERMINAL and not self.stop.is_set():
            job.not_before = time.monotonic() + min(60.0, 5.0 * 2 ** job.attempts)
            self.enqueue(job)
        self.tick()

    def tick(self) -> None:
        with self.cond:
            self.done += 1
            if self.done % 500 == 0:
                logger.info("%d accounts handled (%.1f/s)", self.done, self.done / (time.monotonic() - self.t0))

    def decode(self, data: bytes, job: Job) -> Tuple[Optional[Dict[str, List[Dict[str, Any]]]], str]:
        for _ in range(2):
            pool = self.pool
            try:
                return pool.submit(decode_repo, data, job.pds, self.until_us).result(), ""
            except BrokenProcessPool:  # a decoder died (e.g. out of memory): restart the pool, try once more
                with self.pool_lock:
                    if self.pool is pool:
                        self.pool = self._new_pool()
            except Exception as e:  # noqa: BLE001 - any decoding error means an unusable repository
                return None, f"{type(e).__name__}: {e}"[:300]
        return None, "decoder crashed twice (too large for memory?)"

    def download(self, job: Job) -> Result:
        """getRepo into memory. Returns (status, http, err, data, retry_after)."""
        url = f"{job.pds.rstrip('/')}/xrpc/com.atproto.sync.getRepo?did={job.did}"
        try:
            with http_get(url, self.args.timeout) as resp:
                expected = resp.headers.get("Content-Length")
                chunks: List[bytes] = []
                n = 0
                while chunk := resp.read(CHUNK):
                    if n == 0 and not looks_like_car(chunk):
                        ctype = resp.headers.get("Content-Type", "") or "not a CAR"
                        return "not_car", resp.status, f"response is {ctype}", None, None
                    n += len(chunk)
                    if n > self.args.max_bytes:
                        return "too_large", resp.status, f"> {self.args.max_bytes} bytes", None, None
                    chunks.append(chunk)
            if expected is not None and int(expected) != n:
                return "truncated", resp.status, f"{n} of {expected} bytes", None, None
            if n == 0:
                return "empty", resp.status, "", None, None
            return "ok", resp.status, "", b"".join(chunks), None
        except urllib.error.HTTPError as e:
            return error_name(e), e.code, str(e.reason), None, retry_after_secs(e)
        except urllib.error.URLError as e:
            kind = "dns_err" if "Name or service" in str(e.reason) or "nodename" in str(e.reason) else "neterr"
            return kind, None, str(e.reason), None, None
        except (OSError, ValueError, HTTPException) as e:  # timeouts, resets, cut streams
            return "neterr", None, repr(e), None, None

    def reroute(self, job: Job, reason: str) -> str:
        """Look the DID up on plc.directory (once per account per run): 'requeued', 'saved' or 'unchanged'."""
        job.resolved = True
        if not job.did.startswith("did:plc:"):
            return "unchanged"
        self.plc.wait_turn()
        try:
            with http_get(PLC_URL + job.did, self.args.timeout) as resp:
                doc = json.load(resp)
        except urllib.error.HTTPError as e:
            if e.code in (404, 410):
                self.state.save(job, "did_gone", e.code, reason)
                return "saved"
            return "unchanged"
        except (urllib.error.URLError, OSError, ValueError, HTTPException):
            return "unchanged"
        pds = next((s.get("serviceEndpoint", "") for s in doc.get("service", [])
                    if s.get("id", "").endswith("#atproto_pds")), "")
        if not pds:
            self.state.save(job, "no_pds", None, reason)
            return "saved"
        if pds.rstrip("/") == job.pds.rstrip("/"):
            return "unchanged"
        logger.debug("%s moved %s -> %s", job.did, job.pds, pds)
        job.pds = pds
        self.enqueue(job)
        return "requeued"

    def run(self, jobs: List[Job]) -> None:
        for job in jobs:
            self.enqueue(job)
        threads = [threading.Thread(target=self.worker, daemon=True) for _ in range(self.args.workers)]
        for t in threads:
            t.start()
        for t in threads:
            while t.is_alive():
                t.join(1.0)
        self.pool.shutdown()

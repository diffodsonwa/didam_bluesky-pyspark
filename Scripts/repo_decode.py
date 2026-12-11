"""Decode an atproto repository (CAR bytes) into table rows, and write rows as Parquet parts.

Used by collect.py; not meant to be run directly.
"""
from __future__ import annotations

import base64
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Set, Tuple

import libipld
import pyarrow as pa
import pyarrow.parquet as pq

S, I64, I32 = pa.string(), pa.int64(), pa.int32()
TS = pa.timestamp("us", tz="UTC")
LS = pa.list_(pa.string())
BASE = [("did", S), ("rkey", S), ("tid_time", TS), ("created_at", S)]
SUBJ = [("subject_uri", S), ("subject_cid", S)]
SCHEMAS: Dict[str, pa.Schema] = {
    "accounts": pa.schema([("did", S), ("pds", S), ("rev", S), ("n_records", I64), ("n_saved", I64),
                           ("car_bytes", I64), ("missing_blocks", I64)]),
    "post": pa.schema(BASE + [("text", S), ("langs", LS), ("reply_root_uri", S), ("reply_parent_uri", S),
                              ("embed_type", S), ("embed_uri", S), ("n_images", I32), ("mentions", LS),
                              ("links", LS), ("hashtags", LS)]),
    "like": pa.schema(BASE + SUBJ),
    "repost": pa.schema(BASE + SUBJ),
    "follow": pa.schema(BASE + [("subject_did", S)]),
    "block": pa.schema(BASE + [("subject_did", S)]),
    "list": pa.schema(BASE + [("name", S), ("purpose", S), ("description", S)]),
    "listitem": pa.schema(BASE + [("list_uri", S), ("subject_did", S)]),
    "profile": pa.schema(BASE + [("display_name", S), ("description", S)]),
    "other": pa.schema(BASE + [("collection", S), ("json", S)]),
}
COLLECTIONS = {
    "app.bsky.feed.post": "post", "app.bsky.feed.like": "like", "app.bsky.feed.repost": "repost",
    "app.bsky.graph.follow": "follow", "app.bsky.graph.block": "block", "app.bsky.graph.list": "list",
    "app.bsky.graph.listitem": "listitem", "app.bsky.actor.profile": "profile",
}
Rows = Dict[str, List[Dict[str, Any]]]

B32 = {c: i for i, c in enumerate("234567abcdefghijklmnopqrstuvwxyz")}
MIN_US = 1_640_995_200_000_000  # 2022-01-01: no atproto record is older


# ---- times ---------------------------------------------------------------------------------------------------
def tid_us(rkey: str) -> Optional[int]:
    """Microseconds since 1970 encoded in a TID record key, or None if the key is not a plausible TID."""
    if len(rkey) != 13:
        return None
    v = 0
    for ch in rkey:
        i = B32.get(ch)
        if i is None:
            return None
        v = v * 32 + i
    if v >= 1 << 63:
        return None
    us = v >> 10
    return us if MIN_US <= us <= (time.time() + 86400) * 1e6 else None


def iso_us(s: Any) -> Optional[int]:
    """Microseconds since 1970 from an ISO-8601 string (None if missing or unparsable)."""
    if not isinstance(s, str):
        return None
    try:
        dt = datetime.fromisoformat(s.strip().replace("Z", "+00:00").replace("z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        return int(dt.timestamp() * 1_000_000)
    except (OverflowError, OSError, ValueError):
        return None


def parse_until(s: str) -> int:
    """--until value -> inclusive cutoff in µs. A bare date (YYYY-MM-DD) includes that whole UTC day."""
    if len(s) == 10:
        return iso_us(s + "T23:59:59.999999+00:00") or 0
    us = iso_us(s)
    if us is None:
        raise ValueError(f"cannot read --until {s!r}; use YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ")
    return us


# ---- decoding ------------------------------------------------------------------------------------------------
def walk_mst(blocks: Dict[bytes, Any], node_cid: Optional[bytes]) -> Iterator[Tuple[str, bytes]]:
    """Yield (collection/rkey, record CID) from the repository's Merkle Search Tree, in key order."""
    if node_cid is None or node_cid not in blocks:
        return
    node = blocks[node_cid]
    yield from walk_mst(blocks, node.get("l"))
    key = b""
    for e in node.get("e", []):
        key = key[: e["p"]] + e["k"]
        yield key.decode("utf-8", "replace"), e["v"]
        yield from walk_mst(blocks, e.get("t"))


def to_json(obj: Any) -> Any:
    """JSON fallback for CBOR bytes: CID links become 'bafy…' strings, other bytes base64."""
    if isinstance(obj, bytes):
        try:
            return {"$link": libipld.encode_cid(obj)}
        except ValueError:
            return {"$bytes": base64.b64encode(obj).decode()}
    raise TypeError(type(obj))


def _str(v: Any) -> Optional[str]:
    return v if isinstance(v, str) else None


def _get(d: Any, *path: str) -> Optional[str]:
    for p in path:
        d = d.get(p) if isinstance(d, dict) else None
    return _str(d)


def post_fields(r: Dict[str, Any]) -> Dict[str, Any]:
    embed = r.get("embed") if isinstance(r.get("embed"), dict) else {}
    inner = embed.get("media") if isinstance(embed.get("media"), dict) else embed  # recordWithMedia
    mentions, links, tags = [], [], []
    for facet in r.get("facets") or []:
        for f in (facet.get("features") or []) if isinstance(facet, dict) else []:
            t = f.get("$type", "") if isinstance(f, dict) else ""
            if t.endswith("#mention") and _str(f.get("did")):
                mentions.append(f["did"])
            elif t.endswith("#link") and _str(f.get("uri")):
                links.append(f["uri"])
            elif t.endswith("#tag") and _str(f.get("tag")):
                tags.append(f["tag"])
    langs = [x for x in r.get("langs") or [] if isinstance(x, str)]
    images = inner.get("images") if isinstance(inner.get("images"), list) else []
    return {"text": _str(r.get("text")), "langs": langs or None,
            "reply_root_uri": _get(r, "reply", "root", "uri"), "reply_parent_uri": _get(r, "reply", "parent", "uri"),
            "embed_type": _str(embed.get("$type")),
            "embed_uri": _get(embed, "record", "uri") or _get(embed, "record", "record", "uri")
            or _get(embed, "external", "uri"),
            "n_images": len(images), "mentions": mentions or None, "links": links or None, "hashtags": tags or None}


def record_row(table: str, base: Dict[str, Any], coll: str, r: Dict[str, Any]) -> Dict[str, Any]:
    row = dict(base)
    if table == "post":
        row.update(post_fields(r))
    elif table in ("like", "repost"):
        row.update(subject_uri=_get(r, "subject", "uri"), subject_cid=_get(r, "subject", "cid"))
    elif table in ("follow", "block"):
        row["subject_did"] = _str(r.get("subject"))
    elif table == "listitem":
        row.update(list_uri=_str(r.get("list")), subject_did=_str(r.get("subject")))
    elif table == "list":
        row.update(name=_str(r.get("name")), purpose=_str(r.get("purpose")), description=_str(r.get("description")))
    elif table == "profile":
        row.update(display_name=_str(r.get("displayName")), description=_str(r.get("description")))
    else:
        row.update(collection=coll, json=json.dumps(r, default=to_json, ensure_ascii=False))
    return row


def decode_repo(data: bytes, pds: str, until_us: Optional[int]) -> Rows:
    """CAR bytes -> rows per table (plus one 'accounts' row). Records dated after until_us are dropped.

    A record's date is its TID record key when the key is a TID, else its createdAt field;
    records with neither (rare) are kept.
    """
    header, blocks = libipld.decode_car(data)
    commit = blocks[header["roots"][0]]
    did = commit["did"]
    rows: Rows = {t: [] for t in SCHEMAS}
    total = missing = 0
    for key, cid in walk_mst(blocks, commit.get("data")):
        total += 1
        coll, _, rkey = key.partition("/")
        rec = blocks.get(cid)
        if not isinstance(rec, dict):
            missing += 1
            continue
        tid = tid_us(rkey)
        when = tid if tid is not None else iso_us(rec.get("createdAt"))
        if until_us is not None and when is not None and when > until_us:
            continue
        table = COLLECTIONS.get(coll, "other")
        base = {"did": did, "rkey": rkey, "tid_time": tid, "created_at": _str(rec.get("createdAt"))}
        rows[table].append(record_row(table, base, coll, rec))
    rows["accounts"].append({"did": did, "pds": pds, "rev": _str(commit.get("rev")), "n_records": total,
                             "n_saved": sum(len(v) for v in rows.values()), "car_bytes": len(data),
                             "missing_blocks": missing})
    return rows


# ---- output --------------------------------------------------------------------------------------------------
def write_parts(out: Path, batch: int, rows: Rows) -> None:
    """Write one Parquet part per non-empty table: <out>/<table>/part-<batch>.parquet (atomic rename)."""
    for table, schema in SCHEMAS.items():
        if not rows[table]:
            continue
        dest = out / table / f"part-{batch:06d}.parquet"
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_suffix(".parquet.tmp")
        pq.write_table(pa.Table.from_pylist(rows[table], schema=schema), tmp, compression="zstd")
        os.replace(tmp, dest)


def remove_uncommitted(out: Path, committed: Set[int]) -> int:
    """Delete part files of batches that were being written when a previous run stopped."""
    n = 0
    for part in out.glob("*/part-*.parquet*"):
        if int(part.name.split("-")[1].split(".")[0]) not in committed:
            part.unlink()
            n += 1
    return n

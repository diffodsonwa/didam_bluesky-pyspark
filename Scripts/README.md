# First 150K Bluesky accounts: collection kit

This kit collects the records of the first 150,000 accounts ever created on Bluesky into Parquet tables: posts, likes, reposts, follows, blocks, lists and profiles.
By default it keeps records created up to 2024-01-01 (UTC).

| File | What it is |
|---|---|
| `first_150k_accounts.csv.gz` | The account list (4 MB). |
| `collect.py` | The command you run. |
| `fetcher.py`, `repo_decode.py` | Used by `collect.py`; keep them in the same folder. |

Requirements: Python ≥ 3.9 and `pip install libipld pyarrow`.

## Run

```bash
python3 collect.py first_150k_accounts.csv.gz --out data --limit 20     # try 20 accounts first
python3 collect.py first_150k_accounts.csv.gz --out data                # all accounts, records up to 2024-01-01
python3 collect.py first_150k_accounts.csv.gz --out data --report       # progress counts
```

`--until` sets the last day kept (UTC, the whole day included). The default is `2024-01-01`. Use another date, or `--until none` to keep every record:

```bash
python3 collect.py first_150k_accounts.csv.gz --out data_2023_06 --until 2023-06-30
python3 collect.py first_150k_accounts.csv.gz --out data_all --until none
```

How the script works:
- **No repository files on disk:** each account's repository is downloaded into memory, converted, and its records are appended to the Parquet tables.
- **Stopping and restarting:** stop with Ctrl-C at any time and rerun the same command. Accounts already saved are skipped, and the ones in progress are downloaded again.
- **Which accounts:** only `active` accounts by default (`--status all` tries every account).
- **Speed limits:**
  - 8 requests/s and 4 parallel downloads per PDS, 32 downloads in total.
  - Decoding uses all CPU cores but one (`--decoders`).
  - Do not raise `--rate` above ~9: Bluesky's servers allow 3,000 downloads per 5 minutes per IP and answer with HTTP 429 beyond that.
- **Moved accounts:** if a PDS says the account is not there, the script looks up its current PDS on plc.directory and follows it.
- **Large repositories:** repositories over 1 GiB (`--max-bytes`) are skipped and recorded as `too_large`, because decoding needs several times the repository size in memory.
- **`gave_up`:** accounts that failed 3 times (`--max-attempts`) are marked `gave_up`. They are retried only with `--retry-gave-up`, e.g. after a network outage.
- **`--until` and folders:** a folder keeps the `--until` value of its first run. Use a new `--out` folder for a different date.

## The account list

| Column | Meaning |
|---|---|
| `did` | The account's permanent identifier (`did:plc:…`). |
| `created_at` | When the account was created (UTC). The list runs from 2022-11-17 to 2023-06-18, oldest first. |
| `pds` | The server (PDS) hosting the account in October 2026. |
| `status` | Account state in October 2026; counts below. |

| status | accounts | meaning |
|---|---|---|
| `active` | 129,982 | Account exists and can be collected. |
| `not_listed` | 17,749 | No server lists the account; mostly deleted. |
| `deactivated` | 1,154 | Deactivated by the user. |
| `takendown` | 1,115 | Removed by moderation. |

## Output

```
data/
├── state.sqlite                    progress: one row per account (table acct)
├── accounts/part-000001.parquet    one row per collected account
├── post/part-000001.parquet …      one folder per table, a new part every 500,000 records
└── like/, repost/, follow/, block/, list/, listitem/, profile/, other/
```

Read a table with e.g. `pandas.read_parquet("data/post")` or DuckDB `select * from 'data/post/*.parquet'`.

Every record table has these columns:

| Column | Meaning |
|---|---|
| `did` | The author. |
| `rkey` | The record key. A record's URI is `at://<did>/<collection>/<rkey>`; likes, reposts and replies point to posts by this URI. |
| `tid_time` | Creation time encoded in the record key (UTC). Null for keys that are not timestamps (e.g. the profile, key `self`). |
| `created_at` | The record's own `createdAt` text, as written by the user's app. Usually equal to `tid_time`, but it can be missing, malformed, or deliberately backdated. For example, posts imported from Twitter keep the tweet's date. |

| Table | Records | Extra columns |
|---|---|---|
| `accounts` | one row per collected account | `pds`, `rev` (repository version), `n_records` (in the repository), `n_saved` (after the `--until` cut), `car_bytes` (download size), `missing_blocks` |
| `post` | posts | `text`, `langs`, `reply_root_uri`, `reply_parent_uri`, `embed_type`, `embed_uri` (quoted post or link card), `n_images`, `mentions` (DIDs), `links`, `hashtags` |
| `like`, `repost` | likes, reposts | `subject_uri`, `subject_cid` (the post liked or reposted) |
| `follow`, `block` | follows, blocks | `subject_did` |
| `list`, `listitem` | user and moderation lists, list members | `name`, `purpose`, `description` / `list_uri`, `subject_did` |
| `profile` | profile | `display_name`, `description` |
| `other` | everything else: threadgates, starter packs, chat settings, other AT Protocol apps | `collection`, `json` (the full record) |

`--until` uses `tid_time`, and `created_at` only when the key carries no time. Records with neither (rare, e.g. some profiles) are kept.

Things to know:
- **Current state only:** a repository holds the account's current records. Posts, likes and follows deleted before collection are not in it.
- **Account statuses** in `state.sqlite`, table `acct`, column `status`:

| status | meaning |
|---|---|
| `ok` | Collected. |
| `RepoTakendown`, `RepoDeactivated`, `RepoSuspended` | Not available. |
| `RepoNotFound`, `not_hosted`, `did_gone` | Account no longer exists. |
| `no_pds` | No server is declared for the account. |
| `not_car`, `car_unusable` | The server's answer was not a usable repository. |
| `too_large` | Over `--max-bytes`. |
| `gave_up` | Failed `--max-attempts` times. |



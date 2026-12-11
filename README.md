* **Distributed Data Analysis & Mining: Bluesky Social Network (PySpark)**

An end-to-end distributed data engineering, exploratory analysis and machine learning pipeline built in **Apache Spark (PySpark)** to analyze user engagement, network topology and behavioral archetypes across **12.02 million records** from Bluesky's early invite-only growth phase (2022–2024).

---

## 1. Repository Structure

```text
didam_bluesky-pyspark/
├── README.md                                          # Setup, data collection and execution guide
├── requirements.txt                                   # Python & PySpark dependencies
├── .gitignore                                         # Excludes raw Parquet datasets & checkpoints
├── scripts/                                           # AT Protocol repository collection kit
│   ├── collect.py                                     # Main multi-threaded collector & Parquet writer
│   ├── fetcher.py                                     # Per-host rate limiter & plc.directory resolver
│   └── repo_decode.py                                 # IPLD CAR decoder & Arrow schema definitions
└── notebooks/                                         # Sequential PySpark pipeline (with saved outputs)
    ├── 01_data_Understanding.ipynb                    # Schema inspection, Exploratory Data Analysis (EDA)
    ├── 02_Data_Quality_Assessment_Cleaning.ipynb      # Nulls, duplicates, outliers & timestamp validation
    ├── 03_Data_Preprocessing_Feature_Engineering.ipynb # User-level & temporal feature tables (leak-free)
    ├── 04_Analytics_Tasks.ipynb                     # Analytical questions A1–A3 (concentration, temporal, graph)
    ├── 05_UnSupervised_Learning.ipynb                 # Distributed K-Means & Bisecting K-Means (M1)
    └── 06_Supervised_Learning.ipynb                   # Influential user prediction: Dataset A vs. B (M2)
```

---

## 2. Environment Setup

```bash
git clone https://github.com/diffodsonwa/didam_bluesky-pyspark.git
cd didam_bluesky-pyspark
pip install -r requirements.txt
```

---

## 3. Data Acquisition & Schema

Because the partitioned Parquet dataset (~450 MB compressed / ~1.1 GB uncompressed across 12,020,453 rows) exceeds GitHub's single-file size limit, raw data files are excluded from version control and reproduced via the collection kit in `scripts/`.

### Partial Cohort Coverage (11,531 Active Accounts)
The seed file `first_150k_accounts.csv.gz` indexes the first 150,000 Bluesky accounts created between November 17, 2022 and June 18, 2023 (of which **129,982** were `active` at collection time)[cite: 4]. Rather than collecting all 129,982 active accounts, this project analyzes a **partial cohort of 11,531 active accounts** collected chronologically (oldest first) by running `collect.py` with `--limit` and stopping early via transactional checkpoint tracking in `state.sqlite`.

For each collected account, `collect.py` retrieves its public AT Protocol repository (`com.atproto.sync.getRepo`) into memory, decodes IPLD CAR blocks, and writes records created up to **`2024-01-01` (UTC)** into 10 partitioned Parquet tables (`part-000001.parquet`, flushed every 500,000 rows)[cite: 4]:

| Table | Records | Columns | Description |
| :--- | ---: | :---: | :--- |
| `accounts` | 11,531 | 7 | Collected account metadata (`did`, `pds`, `rev`, `n_records`, `n_saved`, `car_bytes`, `missing_blocks`) |
| `post` | 2,406,065 | 14 | Published posts & replies (`text`, `langs`, `reply_*`, `embed_*`, `n_images`, `mentions`, `links`, `hashtags`) |
| `like` | 7,412,057 | 6 | Outbound post likes (`did`, `rkey`, `tid_time`, `created_at`, `subject_uri`, `subject_cid`) |
| `repost` | 562,684 | 6 | Outbound post reshares (`did`, `rkey`, `tid_time`, `created_at`, `subject_uri`, `subject_cid`) |
| `follow` | 1,249,807 | 5 | Directed follow edges (`did` $\rightarrow$ `subject_did`, `tid_time`, `created_at`) |
| `block` | 67,053 | 5 | Directed block edges (`did` $\rightarrow$ `subject_did`, `tid_time`, `created_at`) |
| `profile` | 11,038 | 6 | User profile records (`did`, `display_name`, `description`) |
| `list` | 375 | 7 | User curation and moderation lists (`did`, `name`, `purpose`, `description`) |
| `listitem` | 13,592 | 6 | List membership records (`did`, `list_uri`, `subject_did`) |
| `other` | 286,251 | 6 | Miscellaneous AT Protocol records (`collection`, raw `json` payload) |
| **Total** | **12,020,453** | — | **10 partitioned Parquet tables (11,531-account cohort)** |

### Running the Data Collector
Place `first_150k_accounts.csv.gz` in the project root and run:

```bash
# 1. Quick verification test on 20 accounts
python3 scripts/collect.py first_150k_accounts.csv.gz --out data --limit 20

# 2. Reproduce the 11,531-account partial cohort (records up to 2024-01-01 UTC)
python3 scripts/collect.py first_150k_accounts.csv.gz --out data --limit 11531

# 3. Inspect progress and account statuses in state.sqlite
python3 scripts/collect.py first_150k_accounts.csv.gz --out data --report
```
---

## 4. Execution Workflow 

All notebooks in `notebooks/` contain **pre-executed cell outputs and visualizations** for immediate inspection. To reproduce the pipeline from scratch:

1. **Data Availability:** notebook path configuration (`SAMPLE_DIR`) to your existing Bluesky Parquet directory.
2. **Run Notebooks Sequentially (`01` $\rightarrow$ `06`):**
   * **Start:** Run **`notebooks/01_data_Understanding.ipynb`** first to validate Parquet schemas and Explore.
   * **Next:** Run **`notebooks/02_Data_Quality_Assessment_Cleaning.ipynb`** to audit nulls, duplicates, outliers and timestamp anomalies (`tid_time` vs. `created_at`).
   * **Next:** Run **`notebooks/03_Data_Preprocessing_Feature_Engineering.ipynb`** to materialize the user-level behavioral feature table and temporal activity tables used by all downstream phases.
   * **Finally:** Run **`notebooks/04_Analytics_Tasks.ipynb`**, **`notebooks/05_UnSupervised_Learning.ipynb`**, and **`notebooks/06_Supervised_Learning.ipynb`** in order.

---

## 5. Author
* **Armand Diffodsonwa** — University of Pisa (DIDAM Project)
* 

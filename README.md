# Distributed Data Analysis & Mining: Bluesky Social Network (PySpark)

An end-to-end distributed data engineering, exploratory analysis and machine learning pipeline built in **Apache Spark (PySpark)** to analyze user engagement, network topology and behavioral archetypes across **12.02 million records** from Bluesky's early invite-only growth phase (2022–2024).

---

## 1. Repository Structure

```text
didam_bluesky-pyspark/
├── README.md                                        # Setup, data collection and execution guide
├── requirements.txt                                 # Python & PySpark dependencies
├── .gitignore                                       # Excludes raw Parquet datasets & checkpoints
├── scripts/                                         # AT Protocol repository collection kit
│   ├── collect.py                                   # Main multi-threaded collector & Parquet writer
│   ├── fetcher.py                                   # Per-host rate limiter & plc.directory resolver
│   └── repo_decode.py                               # IPLD CAR decoder & Arrow schema definitions
└── notebooks/                                       # Sequential PySpark pipeline (with saved outputs)
    ├── 01_data_Understanding.ipynb                  # Schema inspection, Exploratory Data Analysis(EDA) 
    ├── 02_Data_Quality_Assessment_Cleaning.ipynb    # Nulls, duplicates, outliers & timestamp validation
    ├── 03_Data_Preprocessing_Feature_Engineering.ipynb # User-level & temporal feature tables (leak-free)
    ├── 04_Analytics_Tasks.ipynb                     # Analytical questions A1–A3 (concentration, temporal, graph)
    ├── 05_UnSupervised_Learning.ipynb               # Distributed K-Means & Bisecting K-Means (M1)
    └── 06_Supervised_Learning.ipynb                 # Influential user prediction: Dataset A vs. B (M2)

## Environment Setup

git clone https://github.com/diffodsonwa/didam_bluesky-pyspak.git
cd didam_bluesky-pyspark
pip install -r requirements.txt

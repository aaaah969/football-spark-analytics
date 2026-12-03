<div align="center">

# ⚽ Football Spark Analytics

**Large-scale football event analytics with PySpark: from raw StatsBomb JSON to Spark SQL insights, an MLlib expected-goals model and an interactive Streamlit dashboard.**

[![Tests](https://github.com/aaaah969/football-spark-analytics/actions/workflows/tests.yml/badge.svg)](https://github.com/aaaah969/football-spark-analytics/actions/workflows/tests.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Java](https://img.shields.io/badge/Java-17%20%7C%2021-007396?logo=openjdk&logoColor=white)
![Streamlit](https://img.shields.io/badge/Dashboard-Streamlit-FF4B4B?logo=streamlit&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

*Big Data course project · runs entirely on a laptop in Spark local mode · free tools only*

</div>

---

## 📌 Overview

Every football match produces thousands of events: passes, shots, pressures and carries, each with pitch coordinates. This project processes the **complete Premier League 2015/16 season** (380 matches) from [StatsBomb Open Data](https://github.com/statsbomb/open-data). The data is hundreds of nested JSON files plus match and line-up tables, so it is a natural fit for Apache Spark.

**Questions we answer**

1. How big is home advantage, measured in goals *and* in expected goals (xG)?
2. Which teams and players over- or under-perform their chance quality?
3. How does team form evolve across the season (rolling windows)?
4. Can we build our **own leakage-free xG model** with Spark MLlib, and how well calibrated is it?
5. Which playing roles emerge when we cluster players by their per-90 actions?

> 🚧 **Status: in development (10-day sprint, started 2 Dec 2026).** The table below shows what is already done and what is planned. Results are added as they are produced.

## ✨ Features

| | Feature | Status |
|---|---|---|
| 🗂️ | Native Spark ingestion of nested StatsBomb JSON (`multiLine`, `input_file_name`) | ⬜ planned |
| 🧹 | Cleaning module with before/after data-quality report | ⬜ planned |
| 🔗 | Spark SQL: league table, home advantage, rolling form (window functions), 3-table joins | ⬜ planned |
| 🎯 | MLlib xG model: Logistic Regression vs Random Forest vs GBT, `CrossValidator`, calibration | ⬜ planned |
| 🧩 | KMeans player-role clustering (silhouette) | ⬜ planned |
| 📊 | Streamlit dashboard: KPIs, filters, shot maps, model results | ⬜ planned |
| ⚙️ | Windows setup + run scripts (`scripts/`) | ✅ done |
| 🧪 | Unit tests on tiny in-memory DataFrames + CI on every push | ✅ done (original tests + CI) |

## 🏗️ Architecture

```mermaid
flowchart LR
    A[StatsBomb Open Data<br/>events · matches · lineups<br/>JSON] --> B[Ingestion<br/>spark.read.json]
    B --> C[(Bronze/Silver<br/>Parquet, partitioned)]
    C --> D[Cleaning &<br/>quality report]
    D --> E[Spark SQL<br/>joins · windows]
    E --> F[(Gold tables)]
    D --> G[MLlib<br/>xG model · KMeans]
    G --> F
    F --> H[Streamlit<br/>dashboard]
```

Spark does the heavy work offline and writes small **gold** tables. The dashboard only reads those tables, so it stays fast and can be deployed for free.

## 📁 Repository structure

```
football-spark-analytics/
├── src/                    # Spark jobs
│   ├── ingestion.py        # load + persist events and matches
│   ├── transformations.py  # analytical queries (DataFrame API)
│   ├── ml_pipeline.py      # MLlib model
│   └── streaming.py        # Structured Streaming demo
├── tests/                  # pytest unit tests (local[1] Spark)
├── scripts/
│   ├── setup_env.ps1       # Windows: Java, venv Python, memory, winutils
│   └── run_windows.ps1     # Windows: run the full pipeline
├── docs/
│   ├── PROJECT_PLAN.md     # team plan, 10-day schedule, viva prep
│   ├── ORIGINAL_README.md  # README of the project we built on
│   └── ...                 # methodology, results, limitations, slides
├── report/REPORT.md        # course report (in progress)
├── WHAT_WE_CHANGED.md      # every change we made vs the original
└── requirements.txt
```

## 🚀 Quick start

### Prerequisites
- **Python 3.11**
- **Java 17 or 21**: PySpark 4 does not run on Java 22+
- **Windows only:** `winutils.exe` + `hadoop.dll` in `C:\hadoop\bin`, needed by Spark to write files

### Windows (PowerShell)
```powershell
git clone https://github.com/aaaah969/football-spark-analytics.git
cd football-spark-analytics
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt   # exact tested versions
. .\scripts\setup_env.ps1          # sets JAVA_HOME, PYSPARK_PYTHON, memory, HADOOP_HOME
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe scripts\download_statsbomb.py   # ~1.2 GB raw JSON into data\raw (resumable)
.\scripts\run_windows.ps1          # full pipeline
```

### macOS / Linux
```bash
git clone https://github.com/aaaah969/football-spark-analytics.git
cd football-spark-analytics
python3.11 -m venv .venv && source .venv/bin/activate
pip install -r requirements-lock.txt
export PYSPARK_SUBMIT_ARGS="--driver-memory 4g --conf spark.sql.shuffle.partitions=8 pyspark-shell"
pytest -q
python scripts/download_statsbomb.py
bash run.sh
```

<details>
<summary><b>Troubleshooting</b></summary>

| Symptom | Fix |
|---|---|
| `JAVA_HOME is not set` / `Java gateway process exited` | Install JDK 17/21, set `JAVA_HOME`, open a new terminal |
| `getSubject is not supported` | You are on Java 22+; use Java 17 or 21 |
| `HADOOP_HOME and hadoop.home.dir are unset` | Add winutils to `C:\hadoop\bin` (Windows) |
| `Python worker failed to connect back` | Dot-source `scripts/setup_env.ps1` so Spark uses the venv Python |
| `OutOfMemoryError: Java heap space` | Raise `--driver-memory` in `setup_env.ps1` (e.g. `6g` on 16 GB RAM) |
| pip `CERTIFICATE_VERIFY_FAILED` | `pip install --use-feature=truststore -r requirements.txt` |
| statsbombpy / requests `CERTIFICATE_VERIFY_FAILED` (antivirus HTTPS scanning, e.g. Avast) | `.\.venv\Scripts\python.exe scripts\make_ca_bundle.py`, then re-run `. .\scripts\setup_env.ps1` |
| `run_windows.ps1` stops on a Java `WARNING` line | Fixed: stages are judged by exit code only. Pull the latest version |

</details>

## 📊 Data

| | |
|---|---|
| Source | [StatsBomb Open Data](https://github.com/statsbomb/open-data) |
| Scope | Premier League 2015/16: 380 matches (competition 2, season 27) |
| Tables | events (one JSON file per match), matches, lineups |
| Size | ≈1.2 GB raw JSON, ≈1.5 M events (estimate; exact figures go in the report) |
| Terms | StatsBomb open-data user agreement; attribution to StatsBomb is required |

Raw data is **not committed**. It is downloaded by a script (see `docs/PROJECT_PLAN.md`, item A-M1).

## 📈 Results

_To be added during the sprint:_ league table check, home-advantage numbers, xG model comparison (ROC-AUC, log loss, Brier, calibration) and dashboard screenshots. The original project's results on La Liga 2020/21 are in [`docs/results.md`](docs/results.md).

## 👥 Team

| Member | Role |
|---|---|
| _Name_ | Data & cleaning |
| _Name_ | Spark engineering |
| _Name_ | EDA & visualisation |
| _Name_ | Modelling |
| _Name_ | Dashboard |
| _Name_ | Report, QA & presentation |

See [CONTRIBUTING.md](CONTRIBUTING.md) for how we work.

## 🙏 Credits

This project builds on **[soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis)** by Senaye2003 (© 2025 ITCS6190-Fall2025, MIT License). We kept its modular structure, query style and tests. Every change we made is listed in [**WHAT_WE_CHANGED.md**](WHAT_WE_CHANGED.md), and the original README is preserved in [`docs/ORIGINAL_README.md`](docs/ORIGINAL_README.md).

Data © [StatsBomb](https://statsbomb.com/), provided free under the StatsBomb Open Data terms.

## 📄 License

Released under the [MIT License](LICENSE). The original copyright notice is retained as the license requires.

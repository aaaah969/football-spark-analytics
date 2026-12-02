# Football Big Data + ML Projects: Repo Selection, Reverse-Engineering, Gap Plan & Viva Prep

> Prepared 2 December 2026. Every repo and dataset below was opened and checked (file tree, code and README) with the GitHub CLI.
> Star counts and dates are as of that day. Numbers marked **(est.)** are estimates, not measurements. Run the check given next to each one.

**Assumptions made (stated, not asked):**
- Team size is 6 for the plan. Section 4.3 explains how to adapt it for 5 or 7.
- Both courses are taken by the same team at the same time, so the two projects run in parallel. **Timeline updated: 10 days maximum** (see section 4.3).
- The machines are Windows 10/11 laptops with 8–16 GB RAM. Mac notes are added where they differ.
- "Football" is the target domain. Football repos scored well enough, so we did not fall back to finance or transport. Section 1.3 explains why.

---

## 0. TL;DR – the decision

| | **Project A – Big Data** | **Project B – Machine Learning** |
|---|---|---|
| Base repo | [Senaye2003/soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis) (MIT) | [Anubhav1989/football-player-market-value-prediction](https://github.com/Anubhav1989/football-player-market-value-prediction) (MIT) |
| Dataset | [StatsBomb Open Data](https://github.com/statsbomb/open-data): event-level match data (JSON) | [Kaggle "Football Data from Transfermarkt" (davidcariboo/player-scores)](https://www.kaggle.com/datasets/davidcariboo/player-scores) (CC0) |
| Our angle | Grow from 35 Barcelona matches to the **full Premier League 2015/16 season (380 matches)**. Read raw JSON natively in Spark, use Spark SQL joins and window functions, train **our own xG model in MLlib** (the original leaks StatsBomb's xG), and build a **Streamlit dashboard** | Rebuild the notebooks as a pipeline, run the **test set once**, add **SHAP** (global + local), **prediction intervals with a coverage check**, new leakage-safe features, and a **Streamlit app** with input validation (the repo's `app.py` is missing) |
| Runner-up | [andrzej-konczyk/Spark](https://github.com/andrzej-konczyk/Spark) (European Soccer DB, MIT) | [bk1210/Football-Match-Outcome-Prediction-](https://github.com/bk1210/Football-Match-Outcome-Prediction-) (European Soccer DB; no LICENSE file) |

The two projects use different repos and different datasets: StatsBomb events vs Transfermarkt player profiles and appearances. Both are football.

**ملخص عربي:** اخترنا مستودعين مختلفين ومجموعتي بيانات مختلفتين، وكلاهما في مجال كرة القدم. المشروع (A) يحلّل أحداث المباريات من StatsBomb باستخدام (PySpark) ولوحة تحكم (Streamlit dashboard). المشروع (B) يتنبأ بالقيمة السوقية للاعبين من بيانات Transfermarkt، مع تفسير التنبؤات (SHAP) وتطبيق (Streamlit app).

---

# PHASE 1 – SEARCH

All searches used `gh search repos … --sort stars` against the GitHub API. Some also used the `in:readme`, `in:name` and `topic:` qualifiers.

## 1.1 Queries used – Project A (Big Data), 26 distinct queries

| # | Query | Useful hits |
|---|---|---|
| 1 | `pyspark football` | chiragsrinivas72/FPL, Data-Analysis-Hub/pyspark-football (empty) |
| 2 | `pyspark soccer` | AVSBharadwaj/Pyspark_Soccer_Analytics (2022, 0★) |
| 3 | `spark statsbomb` | none at name level |
| 4 | `pyspark european soccer database` | none at name level |
| 5 | `pyspark transfermarkt` | none at name level |
| 6 | `pyspark fifa` | jrtorresb/Pyspark_FIFA, aminagn/pyspark-fifa-worldcup-analysis |
| 7 | `pyspark football in:name,description,readme` | **Muhammadatef/ArsenalFC-Data-Pipeline-Project** |
| 8 | `pyspark soccer in:name,description,readme` | karsten-s-nielsen/luxury-lakehouse (Databricks) |
| 9 | `spark statsbomb in:name,description,readme` | **Kvriem/football-lakehouse**, Yehia06/sports-analytics-pipeline |
| 10 | `pyspark transfermarkt in:readme` | ialonsolinares/Football-Scouting-using-ML-with-PySpark |
| 11 | `pyspark statsbomb in:readme` | **Senaye2003/soccer-spark-analysis**, Mariochiappini1996/Football-BigData, yanisece/… |
| 12 | `pyspark european soccer database in:readme` | **andrzej-konczyk/Spark** |
| 13 | `topic:pyspark topic:football` | **Big-Data-FC/project**, Hamzask05/xG-Data-Science_football-project |
| 14 | `topic:spark topic:football` | Haidendoo/Football-etl-pipeline |
| 15 | `topic:pyspark topic:sports-analytics` | sidk25/football-analytics-epl (Databricks) |
| 16 | `football spark in:name` | MEDINCODEX/…, SalimM21/… (Databricks + Power BI) |
| 17 | `soccer spark in:name` | aiga6111/PySpark-Soccer, VinGit-droid/Soccer_PySpark |
| 18 | `pyspark premier league in:readme` | 2000aliali/Streaming-Premier-League-Champions-Data |
| 19 | `spark football dashboard in:readme` | nothing relevant |
| 20 | `pyspark football streamlit in:readme` | nothing relevant |
| 21 | `spark mllib football in:readme` | Yehia06/sports-analytics-pipeline |
| 22 | `pyspark fraud streamlit in:readme` | only "awesome" lists |
| 23 | `pyspark nyc taxi streamlit in:readme` | karolinajoz/NYC-Yellow-Taxi-Forecasts (not Spark-centred) |
| 24 | `pyspark flight delays` / `… streamlit in:readme` | ghaliela/pyspark-flight-delays (2021), UNNC-BD-Group/Flight-Foresight |
| 25 | `pyspark energy consumption` | ZahryAkram-13/PYSPARK_Energy_Consumption… |
| 26 | `pyspark retail streamlit in:readme` | nothing relevant |

## 1.2 Queries used – Project B (ML), 18 distinct queries

| # | Query | Useful hits |
|---|---|---|
| 1 | `football match prediction shap streamlit in:readme` | justMouad/XG_MODEL |
| 2 | `xg model streamlit in:readme` | lists only |
| 3 | `expected goals shap in:readme` | lists only |
| 4 | `player market value prediction shap in:readme` | lists only |
| 5 | `football player value streamlit in:readme` | lists only |
| 6 | `football match outcome prediction streamlit in:readme` | MatejFrnka/ScalableML-project |
| 7 | `soccer prediction shap in:readme` | ronyka77/SoccerPredictor_byRichardSzita (MIT, 58★, complex) |
| 8 | `premier league prediction streamlit shap in:readme` | **Aarivg/soccer-transfer-valuation**, Cavidan-oss/XAI-Soccer |
| 9 | `statsbomb xg model in:readme` | ML-KULeuven/soccer_xg (library, not a project) |
| 10 | `transfermarkt market value prediction in:readme` | **Anubhav1989/football-player-market-value-prediction**, sanjitva/…, mgh595/… |
| 11 | `credit risk shap streamlit in:readme` | lists only |
| 12 | `churn shap streamlit in:readme` | lists only |
| 13 | `topic:shap topic:football` | **Vanshcloud/Transfer-Value-Predictor**, **bk1210/Football-Match-Outcome-Prediction-** |
| 14 | `topic:streamlit topic:football` | **dk3yyyy/football_predictor**, tarekmasryo/football-matches-dashboard |
| 15 | `topic:shap topic:soccer` | pinthoz/FootyVision |
| 16 | `topic:streamlit topic:soccer` | Vanshcloud/Match-Outcome-Predictor |
| 17 | `market value football shap streamlit in:readme` | Aarivg/soccer-transfer-valuation |
| 18 | `football match prediction xgboost shap in:readme` | mgh595/ea-fc-transfermarkt-analysis |

## 1.3 What the search showed

- **Football repos dominated the useful results.** The finance and transport queries (`fraud`, `churn`, `credit risk`, `taxi`, `flight`, `retail`) mostly returned "awesome-…" link lists or 0-star repos from 2021. None of them beat the football candidates, so we followed your rule and did not fall back.
- Many football Spark repos depend on **Databricks, Azure, Kafka, Airflow, Iceberg or MinIO**. That breaks the "laptop, local mode, free" constraint, so we scored them down.
- Many "fully featured" football ML repos (FastAPI + Next.js + CI + migrations) are **too large to defend line by line** in 3–4 weeks.
- **Datasets confirmed available (2 Dec 2026):**
  - StatsBomb open-data: GitHub repo last pushed 2026-11-12, about 7.6 GB, 80 competition-seasons. **Premier League 2015/16 = 380 matches, La Liga 2015/16 = 380, Ligue 1 2015/16 = 377** (we counted the matches files). Bundesliga 2015/16 has only 34 matches in the open set. One PL event file = 3.08 MB.
  - Kaggle `davidcariboo/player-scores`: the page returns HTTP 200. The source repo [dcaribou/transfermarkt-datasets](https://github.com/dcaribou/transfermarkt-datasets) is CC0-1.0, last pushed 2026-09-05. The ML repo's README says the dataset is current to July 2026 and updates are paused.
  - Kaggle `hugomathien/soccer` (European Soccer Database): the page returns HTTP 200.

---

# PHASE 2 – SCORE AND SHORTLIST

Legend: ✅ done · ⚠️ partial / needs work · ❌ missing.

## 2.1 Project A shortlist (Big Data)

| Repo | Domain | Dataset & size | ★ / last commit | License | Laptop? | A1 / A2 / A3 / A4 / A5 / A6 / A7 | Effort to close gaps | Originality potential |
|---|---|---|---|---|---|---|---|---|
| [Senaye2003/soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis) | Football events | StatsBomb, La Liga 2020/21: 35 matches, **139,030 events** (from its `docs/results.md`) | 1★ / 2026-06-19 | MIT | ✅ (Java 17) | ✅ / ⚠️ / ✅ / ⚠️ / ⚠️ (MLlib LR, leaks xG) / ❌ / ⚠️ (README, docs, pptx; no dashboard) | **Medium** | **High**: scale up, own xG, dashboard |
| [andrzej-konczyk/Spark](https://github.com/andrzej-konczyk/Spark) | Football matches/players | Kaggle European Soccer DB (SQLite, 7 tables, 25k+ matches, "250K+ records" per README) | 0★ / 2026-02-15 | MIT | ⚠️ written for Databricks (`/Volumes/...` paths, `# MAGIC` cells); portable with path changes | ✅ / ✅ (DQ checks) / ✅ (broadcast joins, `stack`, partitioning) / ❌ / ❌ / ❌ / ⚠️ | Medium-High | High |
| [Kvriem/football-lakehouse](https://github.com/Kvriem/football-lakehouse) | Football events | StatsBomb → bronze/silver/gold | 5★ / 2026-04-30 | **None** (cannot legally reuse) | ❌ Airflow + MinIO + Nessie + Iceberg + Dremio in Docker | ✅ / ✅ / ✅ / ⚠️ / ❌ / ❌ / ⚠️ | High | Medium |
| [Big-Data-FC/project](https://github.com/Big-Data-FC/project) | Football players → season points | The team's own scraped player data + rankings (separate repo) | 7★ / 2022-09-07 | MIT | ✅ | ⚠️ (self-scraped provenance) / ✅ / ✅ (MLlib, many models) / ✅ / ✅ / ❌ / ⚠️ (one huge notebook) | Medium | Low (already heavily explored) |
| [Muhammadatef/ArsenalFC-Data-Pipeline-Project](https://github.com/Muhammadatef/ArsenalFC-Data-Pipeline-Project) | Football (Arsenal 2017–23) | Small CSVs (`players.csv` ≈ 250 KB) | 45★ / 2024-10-24 | **None** | ⚠️ Docker + Airflow + Postgres + Power BI | ✅ / ✅ / ⚠️ (data too small to justify Spark) / ⚠️ / ❌ / ✅ (Power BI) / ⚠️ | Medium | Low |

**Recommendation – Project A: `Senaye2003/soccer-spark-analysis`.**
It is the only candidate that is laptop-native, MIT-licensed, modular (`src/ingestion.py`, `transformations.py`, `ml_pipeline.py`, `streaming.py`) and already unit-tested with pytest.
Its own `docs/limitations.md` lists its weaknesses honestly: Barcelona-only data, xG leakage, no tuning. That gives us a ready-made, defensible list of things to improve.
StatsBomb Open Data is the best-known free football event dataset. It also comes as nested JSON spread over hundreds of files, which is exactly where Spark earns its place.
**Runner-up:** `andrzej-konczyk/Spark`. It has good multi-table joins on the European Soccer DB, but it needs a Databricks-to-local port and has no EDA, ML or dashboard.

**ملخص عربي:** نوصي بمستودع (Senaye2003/soccer-spark-analysis) لأنه يعمل محلياً على الحاسوب المحمول، ومرخّص بترخيص (MIT)، ومقسّم إلى وحدات (modules) مع اختبارات (tests). كما أن توثيقه يعترف بنقاط ضعفه، مما يعطينا خطة تحسين واضحة. البديل هو (andrzej-konczyk/Spark).

## 2.2 Project B shortlist (Machine Learning)

| Repo | Domain | Dataset & size | ★ / last commit | License | Laptop? | B1 / B2 / B3 / B4 / B5 / B6 / B7 / B8 / B9 | Effort | Originality |
|---|---|---|---|---|---|---|---|---|
| [Anubhav1989/football-player-market-value-prediction](https://github.com/Anubhav1989/football-player-market-value-prediction) | Player market value (regression) | Transfermarkt Kaggle (CC0): **18,404 players** after cleaning; 1.89M appearance rows aggregated | 20★ / 2026-11-13 | MIT | ✅ (trains in minutes) | ✅ / ✅ / ⚠️ / ✅ (with- vs without-feature comparison) / ✅ (6 models, CV, grid + random search) / ⚠️ (test reused; no intervals) / ❌ / ❌ (README's Flask `app.py` **is not in the repo**) / ⚠️ | **Low–Medium** | **High** |
| [bk1210/Football-Match-Outcome-Prediction-](https://github.com/bk1210/Football-Match-Outcome-Prediction-) | Match result H/D/A (classification) | European Soccer DB, 5 leagues, 2008/09–2015/16 | 0★ / 2026-04-23 | ⚠️ README badge says MIT, but **no LICENSE file** | ✅ | ✅ / ⚠️ / ⚠️ / ✅ (temporal split, ELO) / ⚠️ / ⚠️ / ✅ SHAP / ✅ app.py (HF Spaces) / ⚠️ (one 1.6 MB notebook) | Medium | Medium |
| [Aarivg/soccer-transfer-valuation](https://github.com/Aarivg/soccer-transfer-valuation) | Player value | FBref scrapes + Transfermarkt | 5★ / 2026-10-29 | MIT | ✅ | ⚠️ / ⚠️ / ⚠️ / ⚠️ / ⚠️ (XGBoost only) / ⚠️ / ⚠️ / ✅ Streamlit (live) / ✅ | High | Low |
| [Vanshcloud/Transfer-Value-Predictor](https://github.com/Vanshcloud/Transfer-Value-Predictor) | Player value | Transfermarkt Kaggle tables | 0★ / 2026-11-01 | MIT | ✅ | ✅ / ✅ / ✅ / ✅ point-in-time / ✅ / ✅ intervals / ✅ SHAP / ⚠️ FastAPI + Next.js, not Streamlit / ✅ | High (too big to defend) | Low |
| [dk3yyyy/football_predictor](https://github.com/dk3yyyy/football_predictor) | Match outcome | Premier League seasons 2019–2025 | 7★ / 2026-08-01 | MIT | ✅ | ✅ / ✅ / ⚠️ / ✅ rolling-origin / ✅ / ✅ calibration / ⚠️ / ✅ dashboard / ✅ | High (DB, migrations, API) | Low |

Notes on the rejected ones:
- **Aarivg** displays values that blend 65% model prediction with 35% *actual* market value (stated in its README). That puts the target into the displayed "prediction", which is hard to defend in a viva. It also uses a paid Claude API feature and fragile scraping.
- **Vanshcloud** and **dk3yyyy** are excellent *references* for good practice (point-in-time panels, calibrated intervals). They are too large for a team to own every line in 3–4 weeks.

**Recommendation – Project B: `Anubhav1989/football-player-market-value-prediction`.**
It is a clean, student-sized base: 8 numbered notebooks, an MIT license, a CC0 dataset, and a clear regression target (log market value).
It already does the hard methodological pieces correctly: a `ColumnTransformer` fitted on train only, the leaking `highest_market_value_in_eur` column dropped on purpose, a baseline, 6 models, and a with- vs without-performance-features comparison.
What is missing is exactly what B7–B9 demand: SHAP, a Streamlit app (the promised Flask app is absent), honest uncertainty, and a single final test evaluation. These are things we can clearly build and claim as our own work.
**Runner-up:** `bk1210/Football-Match-Outcome-Prediction-`. Check its license with the author first.

**ملخص عربي:** نوصي بمستودع (Anubhav1989/football-player-market-value-prediction) لأنه بحجم مناسب للطلاب، ويطبّق خط معالجة (pipeline) صحيحاً دون تسرّب بيانات (leakage) واضح، ويقارن ستة نماذج. أما الناقص، أي التفسير (SHAP) والتطبيق (Streamlit) وفترات التنبؤ (prediction intervals)، فهو بالضبط ما سنبنيه بأنفسنا.

---

# PHASE 3 – REVERSE-ENGINEER

## 3A. Project A – `Senaye2003/soccer-spark-analysis`

### 3A.1 File map (verified on commit `6851aa6`, 2026-06-19)

| Path | Size | What it does |
|---|---|---|
| `src/ingestion.py` | 253 lines | Downloads La Liga 2020/21 matches and events with `statsbombpy` (pandas). Keeps 18 columns, coerces types, builds a Spark DataFrame with an explicit schema, prints basic EDA, and writes **Parquet** `output/events` plus a `output/matches` dimension. |
| `src/transformations.py` | 181 lines | Analytical queries as pure `DataFrame → DataFrame` functions: shot efficiency vs xG (player and team), team comparison, passing completion, 15-minute event buckets, and a **join** of goals with match metadata. |
| `src/ml_pipeline.py` | 161 lines | MLlib `Pipeline`: `StringIndexer → OneHotEncoder → VectorAssembler → LogisticRegression`, predicting shot → goal. Evaluates AUC, accuracy and F1. |
| `src/streaming.py` | 119 lines | Simulated Structured Streaming. It writes events as 12 JSON files, reads them back with `maxFilesPerTrigger=1` and `availableNow`, and keeps a running per-team aggregate. |
| `src/utils.py` | 1 line | Empty placeholder. |
| `tests/test_sql.py`, `test_ml.py`, `test_ingestion.py` | 86 / 38 / 32 lines | pytest with a `local[1]` SparkSession and tiny in-memory DataFrames. `test_streaming.py` is empty. |
| `01_data_ingestion.ipynb` | 26 KB | The original Databricks notebook, later refactored into `src/`. |
| `notebooks/*.ipynb` | 2 bytes each | **Empty placeholders.** |
| `docs/` | — | `dataset_overview.md`, `methodology.md`, `results.md`, `limitations.md`, `reproduction_guide.md`, three PNG charts, `slides/presentation.pptx`. |
| `run.sh`, `Makefile` | — | Runs ingestion → transformations → streaming → ML. |
| `requirements.txt` | — | `pyspark pandas matplotlib pytest statsbombpy` (unpinned). |

### 3A.2 Data flow – original vs ours

```mermaid
flowchart LR
  subgraph ORIGINAL
    A1[statsbombpy HTTP<br/>35 matches, pandas] --> A2[pd.concat on driver]
    A2 --> A3[spark.createDataFrame<br/>explicit schema]
    A3 --> A4[(Parquet events + matches)]
    A4 --> A5[transformations.py<br/>groupBy / join]
    A4 --> A6[ml_pipeline.py<br/>LogReg with xG feature]
    A4 --> A7[streaming.py<br/>simulated]
    A5 --> A8[console .show]
  end
  subgraph OURS
    B1[download_statsbomb.py<br/>PL 2015/16: 380 matches<br/>+ lineups + La Liga 20/21] --> B2[spark.read.json multiLine<br/>input_file_name -> match_id]
    B2 --> B3[clean.py<br/>dedupe, nulls, ranges, flatten structs]
    B3 --> B4[(bronze/silver Parquet<br/>partitioned by competition, season)]
    B4 --> B5[Spark SQL views<br/>joins: events x matches x lineups<br/>window functions: rolling form]
    B5 --> B6[(gold tables)]
    B4 --> B7[MLlib xG: LR vs RF vs GBT<br/>CrossValidator, match-grouped split]
    B7 --> B6
    B4 --> B8[KMeans player roles<br/>silhouette]
    B8 --> B6
    B6 --> B9[Streamlit dashboard<br/>KPIs, filters, charts, findings, model results]
  end
```

### 3A.3 Key code walkthrough

**`ingestion.py`**
- `load_matches()` / `load_events()` call `statsbombpy.sb.events(match_id)` once per match. Each call is an HTTP download into pandas. The frames are then joined with `pd.concat`.
  - *Why:* convenient, because statsbombpy flattens the nested JSON for you.
  - *Alternative (ours):* let Spark read the raw JSON files directly. That is a real Spark use, it avoids collecting everything on the driver, and it scales to every file in the open-data repo.
- `_event_schema()` builds an explicit `StructType`.
  - *Why:* deterministic types and no schema-inference pass.
  - *Alternative:* inference (`samplingRatio`), which is slower on many files and can type columns differently from file to file.
- `_coerce()` uses `reindex` to add missing columns and casts numbers. **Note:** `fillna(0)` on `minute`/`second`/`index` silently invents zeros (see weak points).
- `to_spark_df()` → `spark.createDataFrame(pandas_df, schema)`. Every row goes through the driver, so this is a pandas→Spark bridge, not distributed ingestion.
- `persist()` → `df.write.format("parquet").mode("overwrite").save(path)`. **Parquet** is columnar and compressed, so a later query that only needs `type` and `team` reads only those columns (*column pruning*).

**`transformations.py`** – every function is made of **transformations**, which are lazy. Only `.show()` in `run_all` triggers an **action**.
- `shot_efficiency_by_player`: `filter(type=='Shot') → groupBy(player, team).agg(count, sum(when(Goal)), sum(xg)) → withColumn(conversion_pct, xg_diff) → filter(shots>=10) → orderBy`. `groupBy` forces a **shuffle** (a wide transformation): rows with the same key must move to the same partition.
- `passing_analysis`: uses the StatsBomb rule that **a completed pass has a null `pass_outcome`**. This is correct and worth quoting in the viva.
- `event_trends_by_interval`: `floor(minute/15)*15` builds time buckets.
- `goals_by_match`: a `left` join of matches with aggregated goals, then `fillna(0)`. *Alternative:* a broadcast join, since `matches` is tiny (`F.broadcast(matches)`). That avoids shuffling the big side.

**`ml_pipeline.py`**
- `add_label_and_distance`: label = 1 if `shot_outcome == "Goal"`. It parses `"[x, y]"` with a regex and computes Euclidean distance to (120, 40). That is the goal centre on StatsBomb's 120×80 pitch.
- `build_pipeline`: `StringIndexer(handleInvalid="keep")` maps categories to indices and keeps unseen ones. `OneHotEncoder` turns indices into sparse vectors. `VectorAssembler` concatenates the features. `LogisticRegression(maxIter=20)`.
- `train_and_evaluate`: `randomSplit([0.8, 0.2])` at **shot level**, then AUC, accuracy and F1.
- **Main issue:** `shot_statsbomb_xg` is used as a feature. That is StatsBomb's own goal-probability model, so the classifier mostly copies it. The repo's own `limitations.md` admits this.

**`streaming.py`** – `readStream.schema(...).option("maxFilesPerTrigger", 1).json(landing)` → `groupBy("team").agg(...)` → `writeStream.outputMode("complete").trigger(availableNow=True)`. It shows micro-batches and stateful aggregation. Keep it as a NICE extra only.

### 3A.4 Running it on a laptop from zero (Windows first, Mac notes)

1. **Java 17** (Temurin, free): install it, then set `JAVA_HOME` and add `%JAVA_HOME%\bin` to `PATH`.
   ```powershell
   [Environment]::SetEnvironmentVariable("JAVA_HOME","C:\Program Files\Eclipse Adoptium\jdk-17.0.13.11-hotspot","User")
   ```
   (Use the folder your installer actually created. On Mac: `brew install openjdk@17` and `export JAVA_HOME=$(/usr/libexec/java_home -v 17)`.)
2. **Python 3.11** and a virtual environment:
   ```powershell
   py -3.11 -m venv .venv
   ```
   ```powershell
   .\.venv\Scripts\Activate.ps1
   ```
3. **`requirements.txt` (ours, pinned):**
   ```text
   pyspark==3.5.3
   pandas==2.2.3
   pyarrow==17.0.0
   matplotlib==3.9.2
   plotly==5.24.1
   streamlit==1.40.0
   statsbombpy
   requests
   pytest==8.3.3
   ```
   Why PySpark 3.5.x: it runs on Java 8, 11 or 17 and Python 3.8–3.11, and it is the most widely used local setup. The original README targets PySpark 4 with Java 17 or 21. That is also fine; just keep everyone on **one** version.
   ```powershell
   pip install -r requirements.txt
   ```
4. **Windows-only: winutils.** Spark's Hadoop layer needs `winutils.exe` and `hadoop.dll` to write files on Windows.
   - Get the build that matches Hadoop 3.3 from a trusted mirror (e.g. the `cdarlint/winutils` GitHub repo).
   - Put both files in `C:\hadoop\bin`, set `HADOOP_HOME=C:\hadoop`, and add `C:\hadoop\bin` to `PATH`.
   - **Download only from a source your instructor or team agrees on, and scan the files.**
5. **Point Spark at the venv's Python.** This avoids "Python worker failed to connect":
   ```powershell
   $env:PYSPARK_PYTHON = (Get-Command python).Source; $env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
   ```
6. **Run the original, unchanged (Week 1):**
   ```powershell
   python src/ingestion.py --output-path ./output/events
   ```
   ```powershell
   python src/transformations.py --events-path ./output/events --matches-path ./output/matches
   ```
   ```powershell
   python src/ml_pipeline.py --events-path ./output/events
   ```
   ```powershell
   python -m pytest tests/
   ```
   (`run.sh` is bash. On Windows, run the four commands one at a time or use Git Bash.)

**Common errors and fixes**

| Symptom | Cause | Fix |
|---|---|---|
| `JAVA_HOME is not set` / `Java gateway process exited` | No Java, or wrong Java version | Install JDK 17, set `JAVA_HOME`, reopen the terminal |
| `UnsupportedClassVersionError` / `getSubject is supported only…` | Java 22+ with Spark 3.5 | Use JDK 17 |
| `HADOOP_HOME and hadoop.home.dir are unset` / `UnsatisfiedLinkError … NativeIO$Windows` | Missing winutils / hadoop.dll | Step 4 |
| `Python worker failed to connect back` | Spark picked a different Python | Step 5 |
| `java.lang.OutOfMemoryError: Java heap space` | Default driver memory is 1 GB | `.config("spark.driver.memory","4g")` on 8 GB laptops, `"6g"` on 16 GB. Set it **before** the session starts |
| Slow `groupBy` on a laptop | 200 default shuffle partitions | `.config("spark.sql.shuffle.partitions","8")` (about 2× your cores) |
| Spaces in the Windows user path (e.g. `C:\Users\ahmed hesham`) break Spark temp dirs | Hadoop path handling | Put the project in `C:\work\…` and set `.config("spark.local.dir","C:/sparktmp")` |

A standard session builder for every script:
```python
from pyspark.sql import SparkSession
def get_spark(app="football-bigdata"):
    return (SparkSession.builder.appName(app)
            .master("local[*]")
            .config("spark.driver.memory", "4g")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())
```

### 3A.5 Weak points found in the code

1. **Data too small for Spark:** 35 matches and 139k rows. Pandas would handle this in seconds, so an examiner will ask "why Spark?". → Scale up (MUST-1).
2. **Ingestion is not distributed:** a per-match HTTP loop into pandas, then `pd.concat` on the driver (`ingestion.py:95-109`). → Use Spark's JSON reader.
3. **Fabricated values:** `_coerce` turns missing `minute`/`second`/`index` into `0` (`ingestion.py:125`). That hides data-quality problems. → Keep them null and count them.
4. **`location` stored as a string** and parsed with a regex later (`ml_pipeline.py:35`). This is fragile. → Keep it as `array<double>` from the raw JSON and use `location[0]`, `location[1]`.
5. **xG leakage in the ML model** (`ml_pipeline.py:80`), plus a shot-level random split, so shots from the same match land in both train and test.
6. **Imbalance:** about 13% goals. Accuracy is reported, there is no class weighting, and there is no calibration check (critical for xG).
7. **`possession_by_team`** counts *events* where a team had possession, not possession %. That is a misleading name.
8. **No dashboard (A6 ❌).** `notebooks/` are empty placeholders, and `test_streaming.py` is empty.
9. **Barcelona-only bias** (documented by the authors). Team comparisons are 1 game per opponent.
10. **Unpinned requirements.** There is no `master`/memory config in `get_spark()`, which leads to OOM on default settings.

**ملخص عربي (3A):** يحتوي المستودع على وحدات منفصلة للاستيعاب (ingestion) والتحويلات (transformations) والتعلّم الآلي (MLlib) والبثّ المُحاكى (streaming). نقاط ضعفه الرئيسية: البيانات صغيرة جداً (35 مباراة)، والاستيعاب يمرّ عبر pandas على الـ(driver)، ونموذج الأهداف يستخدم (xG) الجاهز من StatsBomb كميزة، وهذا تسرّب (leakage). كذلك لا توجد لوحة تحكم (dashboard). للتشغيل نحتاج (Java 17) و(winutils) على ويندوز، وضبط (spark.driver.memory).

---

## 3B. Project B – `Anubhav1989/football-player-market-value-prediction`

### 3B.1 File map (verified on commit `2d600bb`, 2026-11-13)

| Path | What it does |
|---|---|
| `notebooks/01_data_loading.ipynb` | Loads `players.csv` (19.6 MB) and inspects it |
| `notebooks/02_cleaning.ipynb` | Keeps players with `last_season == 2025` and a market value. Engineers `age` and `contract_months_left` against a reference date of **2026-06-12**. Imputes height by position median. Adds missing-flags (`caps_missing`, `no_league`, `has_contract_info`). **Drops `highest_market_value_in_eur` (target leakage)** and IDs/URLs. Writes `players_clean.csv` (18,404 × 16) |
| `notebooks/03_eda.ipynb` | Plots: target distribution, value by age/league/position, correlation heatmap |
| `notebooks/04_modeling.ipynb` | Models on profile features only |
| `notebooks/05_feature_engineering.ipynb` | Reads `appearances.csv` (≈198 MB, not in the repo). Keeps the 12 months before the reference date (2025-06-12 → 2026-06-12). Aggregates games, minutes, goals, assists, cards, goals/90 and assists/90 (zeroed under 270 minutes). Left-joins onto players and adds `has_recent_games` |
| `notebooks/06_modeling_with_performance.ipynb` | `y = log1p(value)`. 80/20 random split. `ColumnTransformer` (StandardScaler / OneHotEncoder `min_frequency=30, handle_unknown="ignore"` / passthrough). Baseline (median), Linear, Ridge, Lasso, RandomForest(200), GradientBoosting(300) |
| `notebooks/07_tuning.ipynb` | 5-fold CV of GB. `GridSearchCV` (8 combos, cv=3), then `RandomizedSearchCV` (10 iterations, cv=3). Best: 500 trees, depth 6, learning rate 0.05, subsample 0.8 (CV R² 0.730). Saves `models/best_model.joblib` |
| `notebooks/08_evaluation.ipynb` | Test metrics (R² 0.736, MAE €1.42M). Predicted-vs-actual and residual plots. Error by value quintile. Writes `models/feature_schema.json` (min/max/median per numeric feature, options per categorical) |
| `data/` | `players.csv` (raw), `players_clean.csv`, `players_features.csv`, `data_dictionary.md` |
| `models/` | `best_model.joblib` (3.6 MB, full sklearn Pipeline), `feature_schema.json` |
| `templates/index.html`, `static/style.css` | Flask front-end assets |
| `app.py`, `reports/` | **Mentioned in the README but missing from the repo** |
| `requirements.txt` | A full `pip freeze` of about 100 packages (Jupyter etc.), scikit-learn 1.9.1, pandas 3.0.6, numpy 2.5.3. **No flask, no shap** |

### 3B.2 Data flow – original vs ours

```mermaid
flowchart LR
  subgraph ORIGINAL
    O1[players.csv] --> O2[02 cleaning<br/>flags, age, contract]
    O3[appearances.csv] --> O4[05 last-12-month aggregates]
    O2 --> O5[players_features.csv]
    O4 --> O5
    O5 --> O6[06 six models<br/>random 80/20]
    O6 --> O7[07 GB tuning]
    O7 --> O8[best_model.joblib + feature_schema.json]
    O8 --> O9[08 test eval, plots]
    O8 -.-> O10[Flask app MISSING]
  end
  subgraph OURS
    N1[players + appearances + player_valuations + clubs + games] --> N2[src/data.py<br/>audit: dupes, invalid, outliers IQR/Z]
    N2 --> N3[src/features.py<br/>perf aggregates, prior value, minutes share,<br/>club strength leave-one-out]
    N3 --> N4[split ONCE: train / test<br/>+ temporal holdout snapshot]
    N4 --> N5[src/train.py<br/>Ridge vs RF vs HistGB<br/>default -> CV -> tuned, runtimes]
    N5 --> N6[quantile models P10/P90<br/>coverage check]
    N5 --> N7[SHAP TreeExplainer<br/>global + local]
    N5 --> N8[src/evaluate.py<br/>test set used once]
    N5 --> N9[(model.joblib + schema.json + intervals)]
    N9 --> N10[Streamlit app<br/>validation, prediction range, SHAP waterfall]
    N10 --> N11[Streamlit Community Cloud]
  end
```

### 3B.3 Key code walkthrough

- **Target transform `y = np.log1p(value)`.** Market values are heavily right-skewed (€10k to €200M). On a log scale, errors become *relative* (being off by 2× costs the same for a cheap and an expensive player), and linear models fit much better. `expm1` converts predictions back to euros.
- **`ColumnTransformer` inside a `Pipeline`.** The scaler and encoder are fitted **only on `X_train`** when `pipeline.fit(X_train)` runs, so no test statistics leak in. `OneHotEncoder(min_frequency=30)` groups rare nationalities and leagues into an "infrequent" bucket. `handle_unknown="ignore"` keeps the model from crashing on a new category at inference time.
- **Missing-indicator flags** (`caps_missing`, `no_league`, `has_contract_info`, `has_recent_games`). Missingness carries information here ("no league data" means a lower-tier club), so the model is allowed to learn from it rather than having it hidden.
- **Leakage removal:** `highest_market_value_in_eur` is dropped. A player's all-time peak value is almost always ≥ the current value and is often equal to it.
- **Model ladder:** Dummy (median) → linear family → bagging (RF) → boosting (GB). This shows step by step what non-linearity and interactions add.
- **Feature-set comparison:** R² of 0.719 vs 0.623 for GB with vs without performance features. That directly satisfies B4's "with vs without new features".
- **Tuning:** a grid search, then a randomized search over `n_estimators`, `max_depth`, `learning_rate` and `subsample`, scored by R² with cv=3.
- **Error by value band:** median % error is 81% for cheap players (€10k–200k) vs about 36–47% for the others. That is good error analysis to keep.

### 3B.4 Running it from zero (Windows/Mac)

No Java is needed. Use Python 3.11.

```text
# requirements.txt (ours, clean, replaces the pip freeze)
pandas==2.2.3
numpy==1.26.4
scikit-learn==1.5.2
shap==0.46.0
matplotlib==3.9.2
seaborn==0.13.2
plotly==5.24.1
streamlit==1.40.0
joblib==1.4.2
statsmodels==0.14.4   # VIF
lime==0.2.0.1         # NICE only
```
```powershell
py -3.11 -m venv .venv
```
```powershell
.\.venv\Scripts\Activate.ps1
```
```powershell
pip install -r requirements.txt
```

**Data:** sign in to Kaggle and download `davidcariboo/player-scores` (CC0). Put `players.csv`, `appearances.csv`, `player_valuations.csv`, `clubs.csv` and `games.csv` in `data/raw/`. Optionally, with the free Kaggle API token:
```powershell
kaggle datasets download -d davidcariboo/player-scores -p data/raw --unzip
```

**Important:** the shipped `best_model.joblib` was pickled with scikit-learn 1.9.1. Loading it with another version can fail or warn. **We retrain and re-save with our pinned versions.** The Streamlit app must use exactly the same versions (pin them in `requirements.txt` for Streamlit Cloud too).

Common errors:

| Symptom | Fix |
|---|---|
| `InconsistentVersionWarning` / `AttributeError` on `joblib.load` | Retrain with the pinned scikit-learn; never mix versions |
| `shap` import error with numpy 2.x | Use numpy 1.26.4 with shap 0.46, or upgrade both together |
| `FileNotFoundError: ../data/...` | Notebooks use relative `../data`. Our `src/` uses `pathlib.Path(__file__).parents[1] / "data"` |
| MemoryError reading `appearances.csv` | `usecols=[...]` and `dtype={'player_id':'int32',...}` (the repo already uses `usecols`) |

### 3B.5 Weak points

1. **`app.py` and `reports/` are missing** although the README tells you to run `python app.py`. B8 is not met at all.
2. **The test set is reused** in notebooks 04, 06, 07 and 08, and the model ranking is read off test scores. That is optimistic. → Select on CV only and touch the test set once.
3. **Height imputation uses medians from the full dataset** (`groupby("position").transform("median")` before the split). The leakage is small but real. → Move it into the pipeline (a custom transformer fitted on train).
4. **`requirements.txt` is a pip freeze** of about 100 packages, without flask or shap. It is not reproducible for an app.
5. **No SHAP/LIME, no uncertainty.** The README says "the app shows a range", but no range is computed anywhere.
6. **Missing-not-at-random performance data:** about 55% of players have no appearances in the window (README), because coverage depends on the league. The model partly learns "is this league covered", which is a proxy for league tier.
7. **Hard-coded relative paths and a hard-coded reference date** (`2026-06-12`) are repeated in several notebooks.
8. **Outlier treatment and duplicate checks are not documented** in the cleaning notebook (we did not find explicit IQR/Z-score code in notebook 02). → B2 gap.
9. **R² is reported on the log scale only.** Add euro-scale metrics and per-band metrics. MAE in euros is dominated by superstars.

**ملخص عربي (3B):** المستودع يحوّل الهدف بالدالة (log1p) ويستخدم (ColumnTransformer) داخل (Pipeline) حتى لا تتسرّب إحصاءات الاختبار، ويقارن ستة نماذج مع ضبط المعاملات (hyperparameter tuning). لكن ملف التطبيق (app.py) مفقود، ومجموعة الاختبار استُخدمت أكثر من مرة، ولا يوجد تفسير (SHAP) ولا فترات تنبؤ (prediction intervals)، وملف المتطلبات (requirements) غير نظيف.

---

# PHASE 4 – GAP ANALYSIS AND MODIFICATION PLAN

## 4A. Project A – requirement map

| Req | Status in original | Evidence | Action |
|---|---|---|---|
| A1 Data collection | ✅ | `docs/dataset_overview.md` cites StatsBomb | Needs improvement: scale to PL 2015/16 + La Liga 20/21. Add `data/README.md` with attribution and the StatsBomb user-agreement note |
| A2 Preprocessing | ⚠️ | `_coerce` only; zeros invented | **Build** `src/clean.py`: null report, dedupe on event `id`, range checks, before/after table |
| A3 Spark meaningfully | ✅ basic | groupBy/agg/join in `transformations.py` | Improve: native JSON read, Spark SQL views, 3-table joins, window functions, partitioning, `explain()` |
| A4 EDA | ⚠️ | Counts and 3 PNGs in `docs/charts` | Build a richer EDA (league-wide, home advantage, shot maps, time of goals) |
| A5 Analysis / ML | ⚠️ | LogReg with xG leakage, random split | **Rebuild** own xG model (3 MLlib algorithms, CrossValidator, match-grouped split, calibration) + KMeans roles |
| A6 Dashboard | ❌ | none | **Build** a Streamlit dashboard |
| A7 Deliverables | ⚠️ | README, docs, pptx | Build our README (credits + changes), report, demo video, pinned requirements |

## 4B. Project A – modifications

### MUST

**A-M1. Scale the data and read it natively in Spark** (12 h, Spark engineer + Data lead)
- Files: new `scripts/download_statsbomb.py`, rewrite of `src/ingestion.py`.
- Data: **Premier League 2015/16 (comp 2, season 27, 380 matches – verified)**, plus the original La Liga 2020/21 (comp 11, season 90), plus the lineups files for the same matches.
- Size: about 380 × 3,900 ≈ **1.5 M events (est.)**, based on the original's 139,030 events / 35 matches ≈ 3,970 per match. Verify with `events.count()`.
- Disk size: one PL 2015/16 event file we checked is **3.08 MB**, so the season's raw event JSON is roughly **1.1–1.2 GB (est.)**. That sits inside the 0.3–5 GB sizing rule. Record the real size with `du -sh data/raw`.
- Optional scale-up (verified as full seasons): **La Liga 2015/16 = 380 matches (`11/27`)** and **Ligue 1 2015/16 = 377 matches (`7/27`)**. Adding one of them doubles the data to about 2.3 GB / 3 M events (est.) and enables cross-league comparisons. That is still fine in local mode with `spark.driver.memory=4g`.
- Why this matters for grading: the data is now hundreds of nested JSON files with three tables to join, which is where Spark is genuinely the right tool.

```python
# scripts/download_statsbomb.py  – polite, resumable downloader (raw GitHub)
import json, pathlib, time, requests
BASE = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"
SEASONS = [(2, 27), (11, 90)]          # PL 2015/16, La Liga 2020/21
out = pathlib.Path("data/raw"); (out/"events").mkdir(parents=True, exist_ok=True); (out/"lineups").mkdir(exist_ok=True); (out/"matches").mkdir(exist_ok=True)
for comp, season in SEASONS:
    matches = requests.get(f"{BASE}/matches/{comp}/{season}.json", timeout=60).json()
    (out/"matches"/f"{comp}_{season}.json").write_text(json.dumps(matches))
    for m in matches:
        for kind in ("events", "lineups"):
            f = out/kind/f"{m['match_id']}.json"
            if f.exists(): continue
            r = requests.get(f"{BASE}/{kind}/{m['match_id']}.json", timeout=60); r.raise_for_status()
            f.write_bytes(r.content); time.sleep(0.2)
```

```python
# src/ingestion.py (core) – distributed read of nested JSON
from pyspark.sql import functions as F
ev = (spark.read.option("multiLine", True).json("data/raw/events/*.json")
        .withColumn("match_id", F.regexp_extract(F.input_file_name(), r"(\d+)\.json$", 1).cast("long")))
flat = ev.select(
    "id", "match_id", "index", "period", "minute", "second",
    F.col("type.name").alias("type"), F.col("team.name").alias("team"),
    F.col("player.name").alias("player"), F.col("position.name").alias("position"),
    F.col("play_pattern.name").alias("play_pattern"),
    F.col("location")[0].alias("x"), F.col("location")[1].alias("y"),
    F.col("shot.statsbomb_xg").alias("sb_xg"), F.col("shot.outcome.name").alias("shot_outcome"),
    F.col("shot.body_part.name").alias("shot_body_part"), F.col("shot.type.name").alias("shot_type"),
    F.col("under_pressure"), F.col("pass.outcome.name").alias("pass_outcome"),
    F.col("pass.length").alias("pass_length"))
matches = (spark.read.option("multiLine", True).json("data/raw/matches/*.json")
           .select("match_id", "match_date", F.col("competition.competition_name").alias("competition"),
                   F.col("season.season_name").alias("season"),
                   F.col("home_team.home_team_name").alias("home_team"),
                   F.col("away_team.away_team_name").alias("away_team"), "home_score", "away_score"))
flat.join(F.broadcast(matches.select("match_id","competition","season")), "match_id") \
    .write.mode("overwrite").partitionBy("competition", "season").parquet("data/silver/events")
```

> Tip: run schema inference once, save `ev.schema.json()` to `schemas/events.json`, and load it with `StructType.fromJson` afterwards. Every later run then skips the inference pass, which is a good viva talking point.

**A-M2. Cleaning module with evidence** (8 h, Data lead)
- New file `src/clean.py`.
- Null-count report per column (before/after), saved as CSV for the report.
- `dropDuplicates(["id"])` (the event UUID). Report how many were removed; expect ≈0, and say so.
- Range checks: `0 ≤ x ≤ 120`, `0 ≤ y ≤ 80`, `0 ≤ minute ≤ 130`, `period ∈ {1..5}`. Rows failing them are counted and flagged, not silently fixed.
- Missing values by meaning: `pass_outcome` null means a *completed pass* (domain rule, keep as is). `player` null means team or system events (Half Start etc.), which are excluded from player stats. `sb_xg` null on non-shots is expected.

```python
def null_report(df):
    return df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns])
```

**A-M3. Spark SQL + joins + window functions** (14 h, Spark engineer)
- New file `src/sql_analysis.py`. Register the views: `events`, `matches`, `lineups`.
- Queries (each one feeds the dashboard):
  1. **League table** built from `matches` with Spark SQL (points, GD) and checked against the real 2015/16 table. Leicester should be champions with 81 points, a great sanity check to show the examiner.
  2. **Team xG for/against per match** (events ⋈ matches), plus **home vs away** xG and goals. This measures home advantage.
  3. **Rolling 5-match form** with a window: `AVG(xg_for) OVER (PARTITION BY team ORDER BY match_date ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING)`. Note the `1 PRECEDING`: it excludes the current match, which also matters for leakage.
  4. **Player per-90 metrics** using minutes from **lineups** (a third table, joined on match_id + player).
  5. **Goal timing** by 15-minute bucket, per league.

```sql
-- league table
WITH res AS (
  SELECT home_team AS team, home_score AS gf, away_score AS ga FROM matches WHERE competition='Premier League'
  UNION ALL
  SELECT away_team, away_score, home_score FROM matches WHERE competition='Premier League')
SELECT team, COUNT(*) AS played,
       SUM(CASE WHEN gf>ga THEN 3 WHEN gf=ga THEN 1 ELSE 0 END) AS pts,
       SUM(gf) - SUM(ga) AS gd
FROM res GROUP BY team ORDER BY pts DESC, gd DESC;
```

- Show `df.explain(mode="formatted")` for one join in the report. Point out `BroadcastHashJoin` vs `SortMergeJoin`.

**A-M4. Our own xG model in MLlib (fixes the leakage)** (16 h, Modeling)
- Rewrite `src/ml_pipeline.py`.
- **Remove `sb_xg` from the features.** Features: distance, **angle to goal**, body part, shot type, play pattern, under_pressure, first_time (optional).
- **Split by match** (group-aware): `train = shots.join(train_match_ids)`. Better still, split by time: first 30 PL match-weeks for train, the last 8 for test.
- Three MLlib algorithms: `LogisticRegression` (interpretable baseline), `RandomForestClassifier`, `GBTClassifier`. `CrossValidator` (3 folds) over a small `ParamGridBuilder`.
- Metrics: ROC-AUC, PR-AUC, **log loss**, **Brier score**, a calibration table (predicted xG decile vs actual goal rate), and **our xG vs StatsBomb xG** (correlation, plus the sum per team vs actual goals). StatsBomb's xG becomes the *benchmark* instead of a feature.

```python
import math
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.ml.evaluation import BinaryClassificationEvaluator
shots = shots.withColumn("distance", F.sqrt((120-F.col("x"))**2 + (40-F.col("y"))**2)) \
             .withColumn("angle", F.abs(F.atan2(F.lit(7.32)*(120-F.col("x")),
                         (120-F.col("x"))**2 + (40-F.col("y"))**2 - F.lit(3.66**2))))
gbt = GBTClassifier(labelCol="label", featuresCol="features", seed=42)
grid = ParamGridBuilder().addGrid(gbt.maxDepth, [3, 5]).addGrid(gbt.maxIter, [50, 100]).build()
cv = CrossValidator(estimator=Pipeline(stages=prep_stages + [gbt]), estimatorParamMaps=grid,
                    evaluator=BinaryClassificationEvaluator(metricName="areaUnderROC"), numFolds=3, parallelism=2)
model = cv.fit(train)
```

**A-M5. Streamlit dashboard** (18 h, Dashboard dev)
- New file `dashboard/app.py`. It reads **small gold Parquet/CSV tables**, so the dashboard does not start Spark and stays fast and deployable.
- Title + description.
- **KPIs:** matches, events, shots, goals, avg xG/shot, home-win %.
- **Filters:** competition, team, player, minute range, home/away.
- **Charts:** league table (with xG points), goals vs xG scatter (player), shot map (pitch plot with Plotly shapes), goal-timing bars, rolling-form line, cluster scatter.
- **Model panel:** AUC/Brier for the 3 models, calibration curve, our-xG vs StatsBomb-xG.
- **Key findings** box with 4–5 sentences.

```python
import streamlit as st, pandas as pd, plotly.express as px
st.set_page_config(page_title="Premier League 2015/16 – Event Analytics", layout="wide")
st.title("⚽ Premier League 2015/16 & La Liga 2020/21 – Spark Event Analytics")
st.caption("Data: StatsBomb Open Data. Processed with PySpark (local mode).")
team = pd.read_parquet("gold/team_match.parquet"); players = pd.read_parquet("gold/player_season.parquet")
comp = st.sidebar.selectbox("Competition", sorted(team.competition.unique()))
t = team[team.competition == comp]
sel = st.sidebar.multiselect("Teams", sorted(t.team.unique()))
if sel: t = t[t.team.isin(sel)]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Matches", t.match_id.nunique()); c2.metric("Goals", int(t.goals_for.sum()))
c3.metric("xG", f"{t.xg_for.sum():.1f}"); c4.metric("Home win %", f"{100*t.query('is_home & result==\"W\"').shape[0]/max(t.query('is_home').shape[0],1):.0f}%")
st.plotly_chart(px.scatter(players[players.competition==comp], x="xg", y="goals", hover_name="player", trendline="ols"), use_container_width=True)
```

**A-M6. Deliverables** (12 h, Report lead)
- Our README with an **"Original work and what we changed"** section, credits (repo + author + MIT text), the StatsBomb attribution, and run steps.
- The report (problem → dataset → method → Spark usage → results → dashboard → conclusion).
- A pinned `requirements.txt` and a 3-minute demo video.

### SHOULD

- **A-S1. KMeans player roles** (the original "planned" this but never built it). 8 h, Modeling.
  - Per-90 features (passes, progressive carries, shots, pressures, tackles) → `StandardScaler` → `KMeans(k=4..8)` → silhouette per k → label the clusters (e.g. "ball-playing CB", "pressing forward").
- **A-S2. Performance evidence.** 6 h, Spark engineer.
  - Time three versions: pandas vs Spark for one aggregation, `cache()` vs no cache, broadcast vs sort-merge join.
  - Screenshot the Spark UI (`http://localhost:4040`) showing stages and the shuffle.
  - Report `df.rdd.getNumPartitions()` before and after `repartition`.
- **A-S3. Tests.** 4 h, QA.
  - Extend `tests/` to `clean.py`, the league-table SQL (assert Leicester = 81 points) and the angle feature.

### NICE

- **A-N1.** Keep `streaming.py` as a demo of micro-batches over our new data (2 h).
- **A-N2.** Add Euro 2020 / World Cup 2022 **360 freeze-frame** data (defender counts in the shot cone) as an xG feature (10 h).
- **A-N3.** Deploy the dashboard on **Streamlit Community Cloud** with only the gold tables, which are a few MB (3 h).

**ملخص عربي (4A):** التعديلات الإلزامية هي: توسيع البيانات إلى موسم الدوري الإنجليزي 2015/16 كاملاً (380 مباراة) مع قراءة (JSON) مباشرة في (Spark)، ووحدة تنظيف بأدلة قبل/بعد، واستعلامات (Spark SQL) مع ربط ثلاثة جداول ودوال النوافذ (window functions)، ونموذج (xG) خاص بنا بثلاث خوارزميات من (MLlib) دون تسرّب، ولوحة (Streamlit) كاملة.

---

## 4C. Project B – requirement map

| Req | Status | Evidence | Action |
|---|---|---|---|
| B1 Problem & data | ✅/⚠️ | README problem, CC0 license, `data_dictionary.md` | Add users and success criteria (e.g. median abs % error < 40%, interval coverage 80±3%). Add a PII note (names are kept only for display) and a leakage table |
| B2 Cleaning | ⚠️ | Notebook 02 | Add a duplicate check on `player_id`, invalid values (height < 150 or > 210, negative contract), IQR/Z outliers on log value and minutes, and before/after tables |
| B3 EDA | ⚠️ | Notebook 03 plots | Add VIF, a rare-category table, feature-vs-target plots, groupBy summaries, and ≥3 written insights |
| B4 Preprocessing | ✅ | Pipelines and the with/without comparison | Move the height imputation into the pipeline. Add new features + a temporal holdout |
| B5 Modeling | ✅ | 6 models + tuning | Choose **3 meaningfully different** families (Ridge / RandomForest / HistGradientBoosting). Default → CV → tuned for **each**, with a runtime table |
| B6 Evaluation | ⚠️ | Test metrics, residuals, by-band errors | Test set **once**. Add a quantile-interval coverage check (the reliability check for regression) and a calibration plot (binned predicted vs actual) |
| B7 XAI | ❌ | — | **Build** SHAP global + local, plus a domain comparison and bias by league/nationality |
| B8 App | ❌ | `app.py` missing | **Build** the Streamlit app and deploy it |
| B9 Submission | ⚠️ | Notebooks, model, schema | Add `src/` modules, a clean requirements file, a model card and a demo |

## 4D. Project B – modifications

### MUST

**B-M1. Reproducible `src/` pipeline + single test evaluation** (10 h, Modeling)
- Files: `src/config.py` (paths, `REF_DATE`, seed), `src/data.py`, `src/features.py`, `src/train.py`, `src/evaluate.py`.
- `train.py` does model selection on **5-fold CV of train only**. `evaluate.py` is the only file that loads the test split, and it runs once at the end. Write that into the report.

**B-M2. Cleaning evidence** (6 h, Data lead)
```python
def audit(df):
    return pd.DataFrame({"dtype": df.dtypes, "missing": df.isna().sum(),
                         "missing_%": (100*df.isna().mean()).round(2), "unique": df.nunique()})
dupes = df.duplicated("player_id").sum()                     # expect 0 → report it
bad_height = df.query("height_in_cm < 150 or height_in_cm > 210")
q1, q3 = np.log1p(df.market_value_in_eur).quantile([.25, .75]); iqr = q3 - q1
outliers = df[(np.log1p(df.market_value_in_eur) < q1-1.5*iqr) | (np.log1p(df.market_value_in_eur) > q3+1.5*iqr)]
```
- **Treatment decision:** keep the value outliers. Superstars are genuine and they are exactly the players users care about. The log transform already limits their influence. Write this justification down.

**B-M3. Three algorithms, default → CV → tuned** (10 h, Modeling)
- **Ridge:** linear, fast, interpretable coefficients. **RandomForest:** bagging, robust, few hyperparameters. **HistGradientBoostingRegressor:** boosting, fast on 18k rows, handles NaN natively.
- Record `fit_time` from `cross_validate`. Use `RandomizedSearchCV` (n_iter 20–30, cv=5).
- Results table: default CV, tuned CV, fit time and number of parameters/trees, for each model.

```python
from sklearn.model_selection import cross_validate, RandomizedSearchCV, KFold
cv = KFold(5, shuffle=True, random_state=42)
for name, est in {"ridge": Ridge(), "rf": RandomForestRegressor(n_jobs=-1, random_state=42),
                  "hgb": HistGradientBoostingRegressor(random_state=42)}.items():
    pipe = Pipeline([("prep", preprocessor), ("model", est)])
    r = cross_validate(pipe, X_train, y_train, cv=cv, scoring=["r2", "neg_mean_absolute_error"], return_train_score=True)
    log(name, "default", r)
```

**B-M4. Reliability: prediction intervals with a coverage check** (6 h, Modeling)
- Train `HistGradientBoostingRegressor(loss="quantile", quantile=0.1)` and `quantile=0.9` with the same pipeline.
- On test, report the **coverage** (share of actual values inside [P10, P90]; the target is ≈80%) and the average interval width in euros.
- Add a binned "calibration" plot: deciles of the predicted value vs the mean actual value.
- This turns the README's "the app shows a range" into a measured claim.

**B-M5. SHAP** (10 h, XAI)
```python
import shap
prep = best.named_steps["prep"]; model = best.named_steps["model"]
Xt = prep.transform(X_test); names = prep.get_feature_names_out()
explainer = shap.TreeExplainer(model)
sv = explainer(pd.DataFrame(Xt, columns=names))
shap.plots.bar(sv, max_display=15)          # global importance
shap.plots.beeswarm(sv, max_display=15)     # global direction
shap.plots.waterfall(sv[i])                 # local: one player
shap.plots.scatter(sv[:, "num__age"], color=sv[:, "num__contract_months_left"])  # dependence
```
- **Plain-language reading:** SHAP values are in **log-euros**. A +0.69 contribution means "this feature multiplies the estimate by about 2". Say this in the app and the report.
- **Domain check:** we expect age to have an inverted U (peak around 24–27), the league (Premier League premium), international caps, minutes, and contract months left (an expiring contract means a lower fee) to matter. Note where SHAP agrees and where it does not.
- **Bias:** a table of median abs % error by league and by nationality group. Flag the groups that are systematically under- or over-predicted.

**B-M6. Streamlit app** (16 h, App dev)
- New file `app/streamlit_app.py`.
- Loads `model.joblib`, `model_p10.joblib`, `model_p90.joblib`, `feature_schema.json` **once** with `@st.cache_resource`.
- Two modes: (1) **pick an existing player** (search by name, which prefills the form); (2) **manual what-if input**.
- **Validation:** numeric min/max from the schema, required fields, categories outside the schema rejected with a friendly message (or mapped to "Other" with a warning), and impossible combinations (e.g. goals > 0 with minutes = 0).
- Output: the point estimate, a **P10–P90 range** labelled as "model estimate, not a real transfer fee; 80% of test players fell inside this range", a SHAP waterfall, and the player's real Transfermarkt value if one exists.

```python
@st.cache_resource
def load():
    return (joblib.load("models/model.joblib"), joblib.load("models/model_p10.joblib"),
            joblib.load("models/model_p90.joblib"), json.load(open("models/feature_schema.json")))
model, p10, p90, schema = load()
errors, row = [], {}
for col, spec in schema.items():
    if spec["type"] == "numeric":
        row[col] = st.number_input(col, value=spec["default"])
        if not spec["min"] <= row[col] <= spec["max"]:
            errors.append(f"{col} must be between {spec['min']:.0f} and {spec['max']:.0f}")
    else:
        row[col] = st.selectbox(col, spec["options"])
if row.get("minutes", 0) == 0 and row.get("goals", 0) > 0:
    errors.append("Goals cannot be > 0 when minutes played is 0.")
if errors:
    for e in errors: st.error(e)
    st.stop()
X = pd.DataFrame([row])[list(schema)]            # SAME column order as training
est, lo, hi = (np.expm1(m.predict(X))[0] for m in (model, p10, p90))
st.metric("Estimated market value", f"€{est:,.0f}", help="Model estimate, not a transfer fee")
st.write(f"80% range: €{lo:,.0f} – €{hi:,.0f}")
```

- **Deploy:** push to GitHub → share.streamlit.io → New app → `app/streamlit_app.py`. Keep `models/` and a slimmed `players_features.csv` (it is already under 4 MB).

**B-M7. Clean requirements, README, model card** (5 h, Report lead).

### SHOULD

- **B-S1. New leakage-safe features + with/without comparison** (10 h, Data + Modeling):
  - `minutes_share` = minutes / (club games × 90). This needs `games.csv` and `club_games.csv` within the same window.
  - `age²` (for linear models).
  - `contract_expiring_12m` flag.
  - `value_1y_ago`: the last `player_valuations` entry **≤ REF_DATE − 365 days**. Show two models, a "scouting" model without the prior value and an "update" model with it, as in the Vanshcloud reference.
  - `club_strength` = the median value of the *other* players in the squad (**leave-one-out**, so the target never leaks in).
- **B-S2. Temporal holdout** (6 h): rebuild the whole feature table at `REF_DATE = 2025-06-12`, train on it, and test on players' values at 2026-06-12. Then answer: does the model trained on last year generalise to this year? This is the time-aware split that B4 asks for.
- **B-S3. Error analysis notebook:** the 20 worst over- and under-predictions with their SHAP plots and an explanation (injuries, loans, young prospects).

### NICE

- **B-N1.** A LIME vs SHAP comparison for 3 players (4 h).
- **B-N2.** A fairness slice dashboard tab (3 h).
- **B-N3.** A Docker-free `make`-style `run_all.py` (2 h).

**ملخص عربي (4D):** التعديلات الإلزامية هي: تحويل الدفاتر إلى وحدات (src) مع استخدام مجموعة الاختبار مرة واحدة فقط، وتوثيق التنظيف والقيم المتطرفة (outliers)، وثلاث خوارزميات مختلفة (Ridge, RandomForest, HistGradientBoosting) مع مقارنة الافتراضي بالمضبوط، وفترات تنبؤ بالانحدار الكمّي (quantile regression) مع فحص التغطية (coverage)، وتفسير (SHAP) عام ومحلي، وتطبيق (Streamlit) يتحقق من المدخلات ويُنشر مجاناً.

---

## 4.3 Team plan (6 people) and schedule

**Roles.** Each person *owns* one area across both projects and *reviews* another. Everyone must still pass the self-check list in Phase 5.

| Role | Project A ownership | Project B ownership | Reviews |
|---|---|---|---|
| R1 Data & cleaning | A-M1 download, A-M2 | B-M2, B-S1 data part | R3 |
| R2 Spark engineer | A-M1 ingestion, A-M3, A-S2 | — (helps B-S1 joins) | R4 |
| R3 EDA & viz | A EDA charts | B3 EDA, VIF, insights | R1 |
| R4 Modeling | A-M4, A-S1 | B-M1, B-M3, B-M4 | R5 |
| R5 XAI & app | A-M5 dashboard | B-M5 SHAP, B-M6 app, deploy | R2 |
| R6 Report, QA & presentation | A-M6, A-S3 tests | B-M7, model card, demos | everyone |

- **5 people:** merge R3 into R1 (data + EDA).
- **7 people:** split R5 into "A dashboard" and "B app + SHAP".

### 10-day schedule (maximum)

**Status at day 0 (2 Dec 2026):**
- Both repos are cloned, set up and pushed to the private team repos.
- winutils is installed and the Transfermarkt tables are downloaded.
- Python packages are **not installed yet**; installing them needs a good network.

**Scope for 10 days.** Every MUST item stays. Some SHOULD items become a "lite" version, and all NICE items are dropped.

| Item | Decision for 10 days |
|---|---|
| All MUST (A-M1…M6, B-M1…M7) | **Keep** |
| A-M1 data | **Premier League 2015/16 only** (380 matches). No second league. |
| A-S1 KMeans roles | **Lite:** one k chosen by silhouette, one chart. Drop it first if day 6 slips. |
| A-S2 performance evidence | **Lite:** one Spark UI screenshot, one `explain()`, one pandas-vs-Spark timing. Needed to answer "why not pandas?" |
| A-S3 tests | **Lite:** 2 new tests (league table = Leicester 81 pts, angle feature) |
| B-S1 new features | **Lite:** contract-expiring flag + minutes share only. The original's with/without-performance comparison already covers B4. |
| B-S2 temporal holdout | **Dropped.** Mention it as future work. |
| B-S3 error analysis | Folded into B-M4/B-M5 (10 worst predictions with SHAP) |
| All NICE (A-N1…N3, B-N1…N3) | **Dropped.** Exception: A-N3 dashboard deploy, if day 9 has time. |

**Rules for a 10-day sprint:**
- Work on A and B **in parallel** every day. Each role owns the same area in both projects (table above).
- **A 15-minute stand-up every morning.** Each person says what was done, what is next and what blocks them.
- **Commit + push every evening**, with a row in `WHAT_WE_CHANGED.md` for each change.
- **Hard cut-off rule:** whatever is not working by the end of day 8 is cut. Days 9–10 are only for finishing, writing and practising.

| Day | Project A (Big Data) | Project B (ML) | End-of-day check |
|---|---|---|---|
| **1** | Every laptop: install packages, run `pytest`, run the original pipeline (35 matches / 139,030 events). Start the PL 2015/16 + lineups download (~1.2 GB) | Every laptop: install packages, run `smoke_test.py`, run original notebooks 02–08. Pin package versions | Both originals run on **every** laptop. Every member has read the code of both |
| **2** | Native Spark JSON ingestion → silver Parquet. `clean.py` with before/after table | Data audit (duplicates, missing, invalid values, IQR outliers). Write problem statement + success criteria. Start notebooks → `src/` refactor | Silver events table exists with a row count. Cleaning tables for both are filled in the report |
| **3** | Spark SQL: league table (check 81 pts), home advantage, rolling form (window), per-90 via the lineups join. Write gold tables | EDA: univariate, bivariate, VIF, 3 written insights. Finish the `src/` pipeline with the test set locked | Gold tables done. B EDA section written |
| **4** | EDA charts + 4 written findings. xG features (distance, angle, …) **without** StatsBomb xG. LogReg baseline, match-grouped split | 3 models (Ridge / RF / HistGB): default + 5-fold CV + fit times. With/without new-feature comparison | Baseline score tables for both projects |
| **5** | RF + GBT with CrossValidator. Calibration curve, Brier, comparison with StatsBomb xG | Tuning (RandomizedSearchCV) with a default-vs-tuned table. P10/P90 quantile models + coverage on CV | Final model chosen for both (on CV only) |
| **6** | **Dashboard build** (KPIs, filters, charts, model panel, findings). KMeans lite | SHAP global + local + dependence plots + bias by league. **App build** started | Dashboard shows real gold tables. SHAP plots saved |
| **7** | Dashboard polish. Performance evidence lite (UI screenshot, explain, timing). 2 new tests | **Final test evaluation – once.** Error analysis (10 worst + SHAP). App: validation, range, SHAP waterfall. Deploy to Streamlit Cloud | Dashboard + app both run on a **second laptop**. B test numbers frozen |
| **8** | README (setup, run, credits, what we changed). Fill report sections 1–6 with real numbers | README + model card. Fill report sections 1–10 with real numbers | **Feature freeze.** Anything unfinished is cut. Both reports have no placeholders left |
| **9** | Slides (~10): problem, data, Spark pipeline, results, dashboard demo, what we changed, limitations. Record a 3-min demo video | Slides (~10): problem, data, cleaning/EDA, models, evaluation, SHAP, app demo, what we changed, limitations. 3-min demo video | Both decks + both videos done. Every member runs the self-check list (5D) |
| **10** | Mock viva #1 (morning) and mock viva #2 (afternoon), using 5A + 5C questions | Same with 5B + 5C questions | Every member answers any question about any file. Final push + submit |

**If you fall behind:**
- Behind by day 4: drop A-S1 KMeans and B-S1 new features.
- Behind by day 6: deploy only Project B's app and run A's dashboard locally.
- **Never cut:** B's single test evaluation, A's leakage fix, the dashboard/app, the "What we changed" table, the mock vivas.

**ملخص عربي (4.3):** خطة مكثفة لعشرة أيام كحد أقصى: نعمل على المشروعين بالتوازي يومياً، مع اجتماع قصير كل صباح ورفع (push) للكود كل مساء. الأيام 1–3 للتشغيل والبيانات والتنظيف و(Spark SQL)، والأيام 4–7 للنماذج والتفسير (SHAP) ولوحة التحكم والتطبيق، واليوم 8 لتجميد الميزات (feature freeze)، والأيام 9–10 للشرائح والفيديو والمناقشات التجريبية. احتفظنا بكل بنود (MUST)، وخففنا بعض بنود (SHOULD)، وحذفنا بنود (NICE).

---

# PHASE 5 – DISCUSSION PREPARATION

## 5A. Project A – 28 examiner questions

**1. What problem does your project solve?**
We turn raw, nested football event logs (≈1.5 M events (est.) from 380+ matches) into team and player insights: finishing vs expected goals, home advantage, form and playing roles. We serve them in an interactive dashboard. We also build our own expected-goals model.
*ملخص:* نحوّل سجلات أحداث المباريات الخام إلى مؤشرات عن الفرق واللاعبين، ونعرضها في لوحة تفاعلية، ونبني نموذج أهداف متوقعة (xG) خاصاً بنا.

**2. Why StatsBomb Open Data?**
It is free, documented and widely used in research. It is event-level, with location, outcome and xG per event, and it comes as nested JSON across hundreds of files. That is realistic "big, semi-structured" data. Attribution is required by its user agreement, and we include it.
*ملخص:* لأنها مجانية وموثّقة وعلى مستوى الحدث، وبصيغة (JSON) متداخلة موزعة على مئات الملفات، وهذا يشبه البيانات الضخمة الحقيقية.

**3. Why PL 2015/16 and not the original La Liga data?**
The original La Liga set contains only Barcelona's 35 matches, so team comparisons are biased. PL 2015/16 is a **complete** 380-match season, so the league table and home-advantage analysis are valid.
*ملخص:* لأن بيانات الدوري الإسباني الأصلية تخص برشلونة فقط، بينما الدوري الإنجليزي 2015/16 موسم كامل من 380 مباراة.

**4. Why Spark and not pandas?**
Honestly, 1.5 M rows would fit in pandas. Spark is justified by (a) reading hundreds of nested JSON files in parallel with one line, (b) the same code scaling unchanged to the whole 7.6 GB repo or to a cluster, (c) Spark SQL and window functions across three tables, and (d) MLlib pipelines that run on the same engine. We also measured pandas vs Spark (A-S2) and report the numbers.
*ملخص:* نعترف أن البيانات تتسع في pandas، لكن (Spark) يقرأ مئات ملفات (JSON) بالتوازي، ويتوسع دون تغيير الكود، ويوفر (Spark SQL) و(MLlib) على المحرك نفسه.

**5. What is lazy evaluation?**
Transformations (filter, select, groupBy) only build a logical plan. Nothing runs until an action (count, show, write). That lets the Catalyst optimiser reorder and prune the whole plan, for example by pushing filters down into the Parquet scan.
*ملخص:* التحويلات تبني خطة فقط ولا تُنفَّذ إلا عند إجراء (action)، مما يسمح للمُحسِّن (Catalyst) بتحسين الخطة كاملة.

**6. Transformations vs actions – give examples from your code.**
`filter(type=='Shot')`, `groupBy().agg()`, `join` and `withColumn` are transformations. `.show()`, `.count()`, `.write.parquet()` and `.collect()` are actions. Narrow transformations (filter) need no data movement. Wide ones (groupBy, join) need a **shuffle**.
*ملخص:* التحويلات مثل (filter, groupBy, join)، والإجراءات مثل (show, count, write). التحويلات الواسعة تحتاج إعادة توزيع البيانات (shuffle).

**7. What are partitions and how many do you use?**
A partition is the chunk of data one task processes. In local mode each core runs a task. We set `spark.sql.shuffle.partitions=8` instead of the default 200, because 200 tiny tasks waste time on a laptop. We write Parquet `partitionBy(competition, season)` so filtered queries skip whole folders (*partition pruning*).
*ملخص:* القسم (partition) هو جزء البيانات الذي تعالجه مهمة واحدة. خفّضنا أقسام الـ(shuffle) إلى 8، وقسّمنا ملفات (Parquet) حسب البطولة والموسم لتخطي المجلدات غير المطلوبة.

**8. DataFrame vs RDD – why DataFrames?**
DataFrames have a schema, so Catalyst can optimise them and Tungsten can store them in a compact binary format. RDDs are opaque Python objects with no optimisation. We use RDDs nowhere except `getNumPartitions()`.
*ملخص:* إطار البيانات (DataFrame) له مخطط (schema) يُحسَّن تلقائياً، بينما (RDD) كائنات بلا تحسين، ولذلك استخدمنا (DataFrames).

**9. Why is Spark useful even in local mode?**
Local mode still runs tasks in parallel on all cores, spills to disk when memory is short, and uses the same API as a cluster. Moving to a cluster only changes `.master(...)`.
*ملخص:* الوضع المحلي يستخدم كل الأنوية بالتوازي ويكتب على القرص عند امتلاء الذاكرة، والكود نفسه يعمل على عنقود (cluster).

**10. How did you read the nested JSON?**
`spark.read.option("multiLine", True).json(...)`, because each file is one JSON array. We extract `match_id` from `input_file_name()` and flatten structs with dot paths (`shot.outcome.name`). We saved the inferred schema and reuse it, so inference does not rerun every time.
*ملخص:* استخدمنا (multiLine) لأن كل ملف مصفوفة (JSON) واحدة، واستخرجنا رقم المباراة من اسم الملف، وسطّحنا الحقول المتداخلة.

**11. What cleaning did you do and why?**
- Null report before/after.
- Dedupe on the event UUID (≈0 duplicates, reported).
- Range checks on coordinates and minutes.
- Meaning-based handling of nulls: a null `pass_outcome` = completed pass, so we keep it. A null `player` = system events, excluded from player stats.
- We **removed** the original's practice of filling missing minutes with 0.
*ملخص:* تقرير القيم المفقودة، وإزالة التكرار، وفحص النطاقات، ومعالجة القيم الفارغة حسب معناها، وإلغاء تعبئة الدقائق المفقودة بصفر.

**12. Which joins do you use? Why broadcast?**
events ⋈ matches (competition, date, home/away) and events ⋈ lineups (minutes, positions). Matches and lineups are small, so `broadcast()` sends a copy to every task and avoids shuffling the big events table. `explain()` shows `BroadcastHashJoin`.
*ملخص:* نربط الأحداث بالمباريات وبالتشكيلات، ونستخدم البثّ (broadcast) لأن الجداول الصغيرة تُنسخ لكل مهمة بدل إعادة توزيع الجدول الكبير.

**13. Explain your window function.**
Rolling form = the average xG over each team's previous 5 matches: `PARTITION BY team ORDER BY match_date ROWS BETWEEN 5 PRECEDING AND 1 PRECEDING`. It excludes the current match, so the value is known *before* kick-off.
*ملخص:* متوسط (xG) لآخر خمس مباريات سابقة لكل فريق، مع استبعاد المباراة الحالية حتى تكون القيمة معروفة قبل انطلاقها.

**14. Give three EDA insights.**
(Fill in your measured numbers.)
1. Home teams create more xG and win more often (home advantage).
2. Goals cluster late in each half (the 30–45' and 75–90' buckets).
3. Finishing above xG is rare and noisy; only a few players exceed it by more than 3 goals over a season.
*ملخص:* أفضلية الأرض، وتركّز الأهداف في نهاية الشوطين، وندرة اللاعبين الذين يتفوقون باستمرار على الأهداف المتوقعة.

**15. What was wrong with the original ML model?**
It used StatsBomb's xG, which is already a goal-probability model, as an input. So it learned to copy that model (leakage). It also split shots randomly, so shots from the same match were in both train and test, and it reported accuracy on imbalanced data.
*ملخص:* كان يستخدم (xG) الجاهز كميزة، أي تسرّب، ويقسم اللقطات عشوائياً، ويعتمد على الدقة (accuracy) رغم عدم توازن الفئات.

**16. Your xG features?**
Distance, angle to goal (the goal mouth's visible angle), body part, shot type, play pattern and under-pressure. All are known at the moment of the shot.
*ملخص:* المسافة، والزاوية، وجزء الجسم، ونوع التسديدة، ونمط اللعب، والضغط. وكلها معروفة لحظة التسديد.

**17. How did you prevent leakage?**
- No StatsBomb xG as a feature (it is only a benchmark).
- A match-grouped or time-based split.
- Rolling features use only previous matches.
- Indexers and encoders are fitted inside the Pipeline on train only.
*ملخص:* استبعدنا (xG) الجاهز، وقسمنا حسب المباراة أو الزمن، واستخدمنا مباريات سابقة فقط، ودرّبنا المحوّلات على بيانات التدريب فقط.

**18. Why LR, Random Forest and GBT?**
LR is a linear, interpretable baseline that is well calibrated by design. RF uses bagged trees and captures non-linear interactions. GBT uses boosted trees and is usually the most accurate on tabular data. These are three different inductive biases.
*ملخص:* الانحدار اللوجستي خط أساس قابل للتفسير، والغابة العشوائية تلتقط التفاعلات، والتعزيز التدريجي (GBT) غالباً الأدق.

**19. How did you tune?**
`CrossValidator` with 3 folds and a `ParamGridBuilder` (depth, iterations / regularisation), with `parallelism=2` to respect laptop RAM. The test matches were never seen during tuning.
*ملخص:* استخدمنا التحقق المتقاطع (CrossValidator) بثلاث طيات وشبكة معاملات، دون لمس مباريات الاختبار.

**20. Which metrics and why?**
ROC-AUC (ranking), PR-AUC (only ~10–13% of shots are goals), and **log loss and Brier score**, because xG must be a good *probability*, not just a good ranking. Accuracy is misleading: always predicting "no goal" scores about 87%.
*ملخص:* (ROC-AUC) للترتيب، و(PR-AUC) بسبب عدم التوازن، و(log loss/Brier) لأن (xG) احتمال. الدقة مضللة.

**21. How did you check calibration?**
We bin predicted xG into deciles and compare the mean prediction with the actual goal rate in each bin (a reliability curve). We also compare each team's sum of our xG with its actual goals and with StatsBomb's xG.
*ملخص:* قسّمنا التنبؤات إلى عُشيرات وقارنّا الاحتمال المتوقع بنسبة الأهداف الفعلية، كما قارنّا بمجموع (xG) من StatsBomb.

**22. Error analysis?**
The largest errors are penalties and very close-range rebounds, and long-range screamers that our features cannot see (no goalkeeper position without 360 data). This is listed as a limitation and a NICE extension.
*ملخص:* أكبر الأخطاء في ركلات الجزاء والارتدادات القريبة والتسديدات البعيدة، لغياب موقع الحارس.

**23. What does the clustering show?**
KMeans on per-90 stats groups players into roles. We picked k by silhouette score and named the clusters by their centroids (e.g. high pressures + shots = pressing forwards).
*ملخص:* جمّعنا اللاعبين في أدوار باستخدام (KMeans) واخترنا عدد المجموعات بمعامل (silhouette).

**24. Why does the dashboard not run Spark?**
Spark startup takes seconds and needs Java, so it cannot run on free hosting. Spark produces small gold tables offline, and the dashboard only filters them. This is the standard batch-serving split.
*ملخص:* (Spark) يُنتج جداول ملخّصة مسبقاً، واللوحة تقرأها فقط، فتكون سريعة وقابلة للنشر مجاناً.

**25. Walk us through the dashboard.**
Title and description → KPI row → filters (competition, team, player, minutes, home/away) → league table with xG points → goals vs xG scatter → shot map → goal timing → rolling form → model panel (AUC, Brier, calibration) → key findings.
*ملخص:* عنوان ووصف، ثم المؤشرات، ثم المرشحات، ثم الرسوم، ثم نتائج النموذج، ثم أهم الاستنتاجات.

**26. How do you know your pipeline is correct?**
pytest unit tests on tiny DataFrames for each function, and a real-world sanity check: our Spark SQL league table reproduces Leicester's 81 points in 2015/16.
*ملخص:* اختبارات وحدات (pytest)، والتحقق من أن جدول الترتيب يعطي ليستر 81 نقطة كما في الواقع.

**27. Limitations?**
- One full league-season plus a Barcelona-only season.
- Event data has no off-ball positions (except 360 data).
- xG ignores the goalkeeper and defenders.
- Local mode only.
- Results describe 2015/16 and may not generalise.
*ملخص:* موسم كامل واحد، ولا مواقع للاعبين بدون كرة، و(xG) يتجاهل الحارس والمدافعين، والتشغيل محلي فقط.

**28. Future work?**
Add 360 freeze frames, more seasons/leagues, a Delta Lake format, scheduled ingestion, and xT/possession-value models.
*ملخص:* إضافة بيانات (360)، ومواسم أكثر، وصيغة (Delta Lake)، ونماذج قيمة الاستحواذ (xT).

### 2-minute pitch – Project A
> "Football clubs collect thousands of events per match: every pass, shot and pressure, with coordinates. We took StatsBomb's free event data for the **entire 2015/16 Premier League**, 380 matches and about 1.5 million events, stored as hundreds of nested JSON files. A local PySpark pipeline reads them in parallel, cleans them with documented rules, and joins events, matches and line-ups with Spark SQL. It computes the league table, home advantage, rolling team form and player per-90 metrics. We started from an open-source project that used only 35 Barcelona games and leaked StatsBomb's own xG into its model. We replaced that model with our own expected-goals model in MLlib, compared three algorithms with cross-validation, and checked that its probabilities are calibrated. Everything feeds a Streamlit dashboard where you filter by team, player and minute and see KPIs, shot maps and model results. The key finding: …[your strongest number]…"

> **عربي:** "تجمع الأندية آلاف الأحداث في كل مباراة. أخذنا بيانات StatsBomb المجانية لموسم الدوري الإنجليزي 2015/16 كاملاً (380 مباراة، نحو 1.5 مليون حدث) بصيغة (JSON) متداخلة، وعالجناها بـ(PySpark) محلياً: قراءة متوازية، وتنظيف موثّق، وربط ثلاثة جداول بـ(Spark SQL)، وحساب جدول الترتيب وأفضلية الأرض والمستوى المتحرك. انطلقنا من مشروع مفتوح المصدر كان يستخدم 35 مباراة لبرشلونة فقط ويُسرّب (xG) إلى نموذجه، فاستبدلناه بنموذج أهداف متوقعة خاص بنا في (MLlib)، وقارنّا ثلاث خوارزميات وتحقّقنا من معايرة الاحتمالات. وتُعرض النتائج في لوحة (Streamlit) تفاعلية."

---

## 5B. Project B – 28 examiner questions

**1. What is the problem and who are the users?**
Club scouts, analysts and agents need a quick, explainable estimate of a player's market value, to spot over- and under-priced players. ML helps because value depends non-linearly on age, league, minutes and contract, which is hard to weigh by hand.
*ملخص:* المستخدمون هم الكشّافون والمحللون. نحتاج تقديراً سريعاً وقابلاً للتفسير للقيمة السوقية، والعلاقات غير خطية فيفيد التعلّم الآلي.

**2. Task type, target, success criteria?**
Regression. The target is `log1p(market_value_in_eur)`. Success criteria:
- R² (log) ≥ 0.70.
- Median absolute % error ≤ 40%.
- 80% prediction-interval coverage between 77% and 83% on the test set.
*ملخص:* مهمة انحدار (regression)، والهدف لوغاريتم القيمة السوقية، مع معايير نجاح محددة رقمياً.

**3. Dataset source and license?**
Kaggle "Football Data from Transfermarkt" by David Cariboo, CC0 public domain, built by scraping Transfermarkt. Limitations: the values are crowd-sourced *estimates*, not fees; the snapshot is from mid-2026; and appearance coverage is limited to some leagues.
*ملخص:* بيانات Kaggle بترخيص (CC0) مأخوذة من Transfermarkt. القيم تقديرات وليست أسعار انتقال، واللقطة من منتصف 2026.

**4. IDs, PII and leakage?**
`player_id` and `name` are identifiers, used only for display and never as features. The names are public footballers, but we still don't expose extra personal data. `highest_market_value_in_eur` was dropped because it leaks the target.
*ملخص:* المعرّفات والأسماء للعرض فقط، وحذفنا "أعلى قيمة سوقية" لأنها تسرّب الهدف.

**5. Why log-transform the target?**
Values span 4 orders of magnitude and are right-skewed. In log space, errors are relative, residuals are closer to normal, and stars don't dominate the loss.
*ملخص:* القيم ملتوية بشدة، واللوغاريتم يجعل الخطأ نسبياً ويمنع النجوم من السيطرة على دالة الخسارة.

**6. How did you handle missing values?**
- Caps → 0 + a `caps_missing` flag (missing means no international career is recorded).
- Height → median by position, **fitted on train inside the pipeline**.
- Foot / sub-position → "unknown".
- League → "UNKNOWN" + a `no_league` flag.
Each choice is justified by checking the target median per missing group.
*ملخص:* عوّضنا القيم المفقودة مع إضافة أعلام (flags) تدل على الفقد، لأن الفقد نفسه يحمل معلومة، وكل ذلك داخل خط المعالجة.

**7. Duplicates and invalid values?**
0 duplicate `player_id`s (reported). Heights outside 150–210 cm are flagged. Expired contracts become 0 months, with the `has_contract_info` flag separating them from "unknown".
*ملخص:* لا توجد تكرارات، وراجعنا القيم غير المنطقية مثل الطول والعقود المنتهية.

**8. Outliers – did you remove them?**
We detected them with IQR on log value and on minutes, but **kept** them. They are real superstars, the users care about them, and the log transform limits their influence. The before/after statistics are in the report.
*ملخص:* اكتشفنا القيم المتطرفة بطريقة (IQR) لكننا أبقيناها لأنها حقيقية، والتحويل اللوغاريتمي يحدّ من أثرها.

**9. Three EDA insights?**
(Use your numbers.)
1. Value peaks around ages 24–27 and falls after 30.
2. Premier League players are worth a multiple of same-age players elsewhere.
3. Recent minutes and international caps correlate strongly with value; goals matter mainly for attackers.
*ملخص:* ذروة القيمة بين 24 و27 عاماً، وعلاوة الدوري الإنجليزي، وأهمية الدقائق والمباريات الدولية.

**10. Multicollinearity?**
VIF showed high overlap between goals and goals_per90, and between minutes and games. That matters for Ridge's coefficients, not for tree models. We kept both for trees and discussed it.
*ملخص:* معامل (VIF) أظهر ارتباطاً بين الأهداف ومعدلها، وهذا يؤثر على النماذج الخطية فقط.

**11. How did you split, and why not by time?**
Main split: a random 80/20 by player. Each row is a different player, so there are no groups to leak across. In addition, we built a **temporal holdout** (train on the 2025 snapshot, test on 2026) to check generalisation over time.
*ملخص:* قسمة عشوائية لأن كل صف لاعب مختلف، ثم اختبار زمني إضافي بالتدريب على 2025 والاختبار على 2026.

**12. How do you avoid leakage in preprocessing?**
All imputers, scalers and encoders live in one sklearn `Pipeline`, fitted on training folds only. Performance features use only appearances **before** the reference date. "Club strength" is computed leave-one-out.
*ملخص:* كل المعالجات داخل (Pipeline) تُدرَّب على بيانات التدريب فقط، والميزات من فترة سابقة لتاريخ المرجع.

**13. Which features did you engineer and did they help?**
Last-12-month performance aggregates (from the original), plus minutes share, age², an expiring-contract flag and prior value. We report CV R² with and without each group.
*ملخص:* ميزات الأداء خلال 12 شهراً وحصة الدقائق ومربع العمر وانتهاء العقد، وقارنّا النتائج بوجودها وبدونها.

**14. Why Ridge, Random Forest and HistGradientBoosting?**
Three different families. A regularised linear model (fast and interpretable, the baseline). Bagging of deep trees (low variance, few knobs). Gradient boosting (sequential error correction, usually best on tabular data, handles NaN).
*ملخص:* ثلاث عائلات مختلفة: خطي منتظم، وتجميع أشجار (bagging)، وتعزيز تدريجي (boosting).

**15. Describe your tuning process.**
Default model → 5-fold CV score → `RandomizedSearchCV` over documented ranges → tuned CV score. We record the fit time for each. Selection uses CV only.
*ملخص:* النموذج الافتراضي ثم التحقق المتقاطع ثم البحث العشوائي عن المعاملات، والاختيار بالتحقق المتقاطع فقط.

**16. How many times did you use the test set?**
Once, in `evaluate.py`, after the final model was frozen. The original repo looked at test scores in several notebooks; we fixed that.
*ملخص:* مرة واحدة فقط في النهاية، بعكس المستودع الأصلي.

**17. Why these metrics?**
MAE and RMSE in log space (relative error; RMSE punishes large misses), R² (variance explained), MAE in euros (business meaning), and median % error per value band (fairness across cheap and expensive players).
*ملخص:* (MAE, RMSE, R²) على المقياس اللوغاريتمي، والخطأ باليورو، والخطأ النسبي حسب فئة القيمة.

**18. What do the residual and actual-vs-predicted plots show?**
The model shrinks extremes. It over-predicts the cheapest players and under-predicts superstars. Residual spread is widest at low values, where tiny euro amounts give huge % errors.
*ملخص:* النموذج يميل للوسط، فيبالغ في تقدير الأرخص ويقلل تقدير النجوم، والتشتت أكبر عند القيم المنخفضة.

**19. What is your "calibration" check for a regression model?**
Quantile models give P10 and P90. On test we measure coverage (≈80% expected) and the mean width. We also plot predicted deciles against actual means.
*ملخص:* نماذج كمّية تعطي نطاقاً بين المئين العاشر والتسعين، ونقيس نسبة التغطية الفعلية في الاختبار.

**20. Error analysis – biggest misses?**
Young prospects valued on potential, injured stars, loanees, and players whose league has no appearance coverage. The features don't capture potential or injury history.
*ملخص:* أكبر الأخطاء في المواهب الشابة والمصابين والمعارين، لأن الميزات لا تقيس الإمكانات أو الإصابات.

**21. What is SHAP?**
It splits a single prediction into additive contributions per feature, based on Shapley values from game theory. Baseline (average prediction) + the sum of contributions = this player's prediction.
*ملخص:* يقسم التنبؤ إلى مساهمات لكل ميزة اعتماداً على قيم شابلي (Shapley values).

**22. What does global SHAP show?**
(Use your plot.) Age, league, minutes, international caps and contract months dominate, matching football intuition. Height and foot barely matter.
*ملخص:* العمر والدوري والدقائق والمباريات الدولية ومدة العقد هي الأهم، وهذا يتوافق مع منطق كرة القدم.

**23. Explain one local SHAP plot in plain language.**
"For player X, the Premier League adds about ×2 (+0.7 log), age 31 removes about ×0.6, and 3,000 minutes adds about ×1.5. Starting from the average of €1.2M, we end at €3.4M."
*ملخص:* نشرح لكل لاعب كيف ترفع أو تخفض كل ميزة القيمة مقارنة بالمتوسط.

**24. Any bias?**
Errors are larger for leagues with little appearance data and for some nationality groups. The model may also inherit Transfermarkt's own biases (big-league premium). We report this; we do not hide it.
*ملخص:* الأخطاء أكبر في الدوريات قليلة البيانات وبعض الجنسيات، وقد يرث النموذج تحيّزات Transfermarkt.

**25. How does the app avoid training/serving skew?**
It loads the **same pickled pipeline** (preprocessing + model) and builds the input row in the exact column order from `feature_schema.json`, which was generated from `X_train`.
*ملخص:* التطبيق يحمّل خط المعالجة نفسه ويستخدم المخطط ذاته المستخرج من بيانات التدريب.

**26. How does the app validate input?**
Numeric ranges come from the training min/max. Required fields are checked. Unknown categories are rejected or mapped to "Other" with a warning. Impossible combinations (goals without minutes) are blocked. Errors are shown as friendly messages, never as stack traces.
*ملخص:* نتحقق من النطاقات والحقول المطلوبة والفئات غير المعروفة والتركيبات المستحيلة، مع رسائل واضحة.

**27. How do you label scores honestly?**
We show an estimate **with an 80% range** and the note "model estimate, not a transfer fee; based on mid-2026 data". We also show the measured coverage.
*ملخص:* نعرض التقدير مع نطاق 80% وتنبيه بأنه ليس سعر انتقال، مع نسبة التغطية المقاسة.

**28. Limitations and future work?**
Limitations: no injuries, potential or club-finance features; a single snapshot; crowd-sourced labels. Future work: a time-series panel of valuations, injury data, and conformal prediction intervals.
*ملخص:* لا توجد بيانات إصابات أو إمكانات، ولقطة زمنية واحدة. مستقبلاً: بيانات زمنية وفترات تنبؤ مطابِقة (conformal).

### 2-minute pitch – Project B
> "Transfer spending runs into billions, and clubs want to know whether a price is fair. We built a model that estimates a footballer's market value from his profile and his last 12 months on the pitch, using the public-domain Transfermarkt dataset: over 18,000 active players and 1.9 million appearances. We started from an open-source student project and kept its solid ideas: a leak-free preprocessing pipeline and a log-transformed target. We then rebuilt it into a reproducible pipeline that touches the test set only once. We compared three model families with cross-validation and tuning, and added prediction intervals whose 80% coverage we actually measured. SHAP explains every single prediction. A Streamlit app, deployed for free, lets a scout pick or describe a player, validates the input, and returns a value range with an explanation. Our tuned model explains about …% of the variance in log value, and SHAP confirms what football people expect: age, league, minutes and contract length drive value."

> **عربي:** "تُنفق الأندية مليارات على الانتقالات وتحتاج إلى معرفة ما إذا كان السعر عادلاً. بنينا نموذجاً يقدّر القيمة السوقية للاعب من ملفه الشخصي وأدائه خلال آخر 12 شهراً، باستخدام بيانات Transfermarkt العامة (أكثر من 18 ألف لاعب و1.9 مليون مشاركة). انطلقنا من مشروع طلابي مفتوح المصدر، ثم أعدنا بناءه كخط معالجة قابل للتكرار يستخدم مجموعة الاختبار مرة واحدة، وقارنّا ثلاث عائلات نماذج، وأضفنا فترات تنبؤ بتغطية مقاسة، وتفسيراً بـ(SHAP) لكل تنبؤ، وتطبيق (Streamlit) منشوراً مجاناً يتحقق من المدخلات ويعرض نطاق القيمة مع شرحه."

---

## 5C. The 5 riskiest questions (both projects)

1. **"What did YOU change from the original repo?"**
   Show the **"What we changed"** table in the README, with the commit history as evidence.
   - **A:** 35 → 380+ matches; pandas loop → native Spark JSON; a new cleaning module; Spark SQL + 3-table joins + windows; leak-free xG with 3 MLlib models + calibration; KMeans; a Streamlit dashboard.
   - **B:** notebooks → `src/` pipeline; test set used once; outlier/duplicate audit; 3 families with default-vs-tuned tables; quantile intervals + coverage; SHAP; the Streamlit app (the original app was missing); new features + a temporal holdout.
   *ملخص:* نعرض جدول التغييرات في (README) وسجل الالتزامات (commits) كدليل.

2. **"Why not just use pandas?" (A)**
   Agree that the data fits in memory, then give the four reasons from Q4. Show the measured benchmark: at this size pandas may even be faster for one aggregation. Spark wins on multi-file nested JSON ingestion, SQL across tables, and scaling without rewrites. Honesty scores points here.
   *ملخص:* نعترف بالحجم ونذكر الأسباب الأربعة مع نتائج القياس الفعلية. الصدق هنا يرفع الدرجة.

3. **"Isn't your model just memorising leakage?"**
   - **A:** StatsBomb xG was removed from the features and is used only as a benchmark; the split is by match/time.
   - **B:** the peak-value column was dropped, all transforms are fitted inside the pipeline, the features come strictly before the reference date, club strength is leave-one-out, and there is a temporal holdout.
   *ملخص:* نشرح بالتفصيل كل خطوة لمنع التسرّب في المشروعين.

4. **"Your R²/AUC is only X – is that good?"**
   Compare it with the baselines: the median Dummy (R² ≈ 0) for B, and StatsBomb's professional xG for A. Then explain the irreducible noise: market values include potential and hype, and goals are rare, random events.
   *ملخص:* نقارن بخط الأساس وبنموذج StatsBomb الاحترافي، ونشرح الضوضاء غير القابلة للتقليل.

5. **"Can you explain this line?" (any line)**
   Each member must be able to open any file and explain it, which is the point of the self-check list below. Practise "explain this line" on random lines in mock vivas.
   *ملخص:* كل عضو يجب أن يشرح أي سطر. نتدرّب بفتح أسطر عشوائية في المناقشات التجريبية.

## 5D. Self-check list (every member, both projects)

**Project A – I can…**
- [ ] install Java 17 and winutils and explain why Spark needs them
- [ ] explain lazy evaluation, and transformations vs actions, with one example from **our** code
- [ ] point to a shuffle in our Spark UI screenshot and say what caused it
- [ ] explain `partitionBy`, `shuffle.partitions` and `broadcast`
- [ ] read our `explain()` output for one join
- [ ] write the league-table SQL from memory and explain `UNION ALL`
- [ ] explain why the rolling window ends at `1 PRECEDING`
- [ ] explain each xG feature, especially the angle formula
- [ ] explain why StatsBomb xG was leakage and how we split the data
- [ ] read our calibration curve and our Brier score
- [ ] explain one KMeans cluster and the silhouette score
- [ ] demo the dashboard and say where each number comes from (which gold table)

**Project B – I can…**
- [ ] state the problem, the users, the target and the success criteria in 30 seconds
- [ ] justify every missing-value choice and the outlier decision
- [ ] give our 3 EDA insights with numbers
- [ ] explain why the preprocessing sits inside the Pipeline
- [ ] explain why the test set was used once, and where
- [ ] explain why Ridge/RF/HGB and read the default-vs-tuned table
- [ ] explain what P10/P90 coverage means and our measured value
- [ ] explain a SHAP waterfall in plain language (log units → multipliers)
- [ ] name two biases or limitations
- [ ] demo the app, including one invalid input and its error message
- [ ] say which licenses apply (MIT code, CC0 data) and how we credit the original authors

---

## Credits & license compliance (copy into both READMEs)

- **Project A** is based on [Senaye2003/soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis) (MIT License). Keep the original `LICENSE` file and copyright line. Data: [StatsBomb Open Data](https://github.com/statsbomb/open-data). Follow the user agreement in that repo, which includes attribution to StatsBomb.
- **Project B** is based on [Anubhav1989/football-player-market-value-prediction](https://github.com/Anubhav1989/football-player-market-value-prediction) (MIT License). Keep the original `LICENSE`. Data: [Kaggle – Football Data from Transfermarkt (davidcariboo/player-scores)](https://www.kaggle.com/datasets/davidcariboo/player-scores), CC0, source pipeline [dcaribou/transfermarkt-datasets](https://github.com/dcaribou/transfermarkt-datasets). Underlying values © Transfermarkt; they are used for education only.
- Reference designs we studied but did not copy: [Vanshcloud/Transfer-Value-Predictor](https://github.com/Vanshcloud/Transfer-Value-Predictor) and [dk3yyyy/football_predictor](https://github.com/dk3yyyy/football_predictor) (both MIT).
- Each README needs a **"What we changed"** section that lists the MUST/SHOULD items you actually delivered.

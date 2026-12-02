# Football Event Analytics at Scale with PySpark
### Big Data course project – Final report

| | |
|---|---|
| Team | _Name 1, Name 2, Name 3, Name 4, Name 5, Name 6_ |
| Course / instructor | _…_ |
| Date | _…_ |
| Repository | _link to our team repo_ |
| Dashboard | _link to the deployed dashboard, or "run locally, see README"_ |

> How to use this skeleton: replace every _italic placeholder_. Delete the `> Write:` guide notes before submitting.
> Target length: 6–10 pages plus appendix. Every number must come from our own run, with the script or notebook that produced it named in a caption.

---

## 1. Problem
> Write: 1–2 paragraphs, owner R6.
> - The question: what can large-scale event data tell us about team performance, home advantage, finishing vs expected goals (xG) and player roles?
> - Who cares: analysts, coaches, scouts, fans.
> - Why it is a big-data problem: hundreds of nested JSON files, millions of events, several tables to join.
> - The objectives as a bullet list (3–5 items), each one checkable at the end.

_…_

## 2. Dataset
> Write: owner R1.

| Item | Value |
|---|---|
| Source | StatsBomb Open Data – https://github.com/statsbomb/open-data |
| License / terms | StatsBomb open data user agreement (attribution required) |
| Competitions used | Premier League 2015/16 (comp 2, season 27, 380 matches) _+ any added season_ |
| Tables | events (one JSON file per match), matches, lineups |
| Raw size on disk | _… GB (from `du -sh data/raw`)_ |
| Rows after ingestion | _… events (from `events.count()`)_ |
| Matches / shots / passes | _… / … / …_ |
| Date downloaded | _…_ |

- Schema summary: the columns we keep and their meaning. Put the full list in Appendix B.
- Known limitations of the data: event data only, no off-ball positions, one season, data-provider definitions.

## 3. Methodology
> Write: owners R1 + R2 + R4. Put the pipeline diagram first, then one subsection per stage.

_Figure 1 – Pipeline: raw JSON → bronze → silver (clean) → gold tables → MLlib models → Streamlit dashboard._

### 3.1 Ingestion
- Native read with `spark.read.option("multiLine", True).json(...)`, with `match_id` taken from the file name.
- Schema handling (inferred once, saved, reused).
- Output: Parquet, partitioned by competition and season.

### 3.2 Cleaning and preprocessing
| Check | Rows before | Rows after / flagged | Decision and reason |
|---|---|---|---|
| Duplicate event `id` | _…_ | _…_ | _…_ |
| Coordinates outside 120×80 pitch | _…_ | _…_ | _…_ |
| Minute outside 0–130 | _…_ | _…_ | _…_ |
| Null `player` (system events) | _…_ | _…_ | excluded from player stats |
| Null `pass_outcome` | _…_ | — | means a completed pass (StatsBomb rule), kept |

### 3.3 Analysis questions
> List each question with the table or query that answers it, e.g. Q1 league table, Q2 home advantage, Q3 rolling form, Q4 per-90 player metrics, Q5 goal timing.

### 3.4 Modelling
- **Expected goals (xG) model.**
  - Features: distance, angle, body part, shot type, play pattern, under pressure.
  - Target: goal yes/no.
  - Split: by match/time, with the reason.
  - Algorithms: Logistic Regression, Random Forest, GBT (MLlib), tuned with `CrossValidator`.
  - Metrics: ROC-AUC, PR-AUC, log loss, Brier, calibration.
  - **StatsBomb xG is used only as a benchmark, never as a feature (leakage).**
- **Player role clustering** (if done): features, scaling, KMeans, choice of k by silhouette.

## 4. Spark usage
> Write: owner R2. Examiners read this section closely, so be concrete and show evidence.

| Spark feature | Where in our code | Why we used it |
|---|---|---|
| DataFrame API: filter, groupBy, agg | `src/…` | _…_ |
| Spark SQL views + queries | `src/sql_analysis.py` | _…_ |
| Joins (events × matches × lineups), broadcast | _…_ | _…_ |
| Window functions (rolling form) | _…_ | _…_ |
| Partitioning (`partitionBy`, shuffle partitions) | _…_ | _…_ |
| Caching | _…_ | _…_ |
| MLlib Pipeline + CrossValidator | `src/ml_pipeline.py` | _…_ |

- Lazy evaluation: one example showing transformations vs the action that triggers them.
- Execution plan: paste a short `explain()` excerpt and point out the join strategy.
- Spark UI screenshot (stages, shuffle read/write).
- Performance experiment (pandas vs Spark, cache vs no cache, broadcast vs sort-merge):

| Experiment | Time (s) | Notes |
|---|---|---|
| _…_ | _…_ | _…_ |

- Environment: laptop specs, `local[*]`, driver memory, Spark/Java/Python versions.

## 5. Results
> Write: owners R3 + R4. Each finding = a chart + 2–3 sentences: what we see, the number, why it matters.

### 5.1 Exploratory findings
1. _Finding 1 (e.g. home advantage: home xG … vs away …)_
2. _Finding 2_
3. _Finding 3_
4. _Finding 4_

### 5.2 League table check
_Our Spark SQL table vs the official 2015/16 table (sanity check: Leicester 81 pts)._

### 5.3 xG model results
| Model | ROC-AUC | PR-AUC | Log loss | Brier | Train time |
|---|---|---|---|---|---|
| Logistic Regression | | | | | |
| Random Forest | | | | | |
| GBT | | | | | |
| StatsBomb xG (benchmark) | | | | | — |

- Calibration curve and interpretation.
- Error analysis: which shots the model gets most wrong, and why.

### 5.4 Clustering results (if done)
_Silhouette vs k, cluster profiles, example players per cluster._

## 6. Dashboard
> Write: owner R5. Screenshots with short captions.
- Purpose and intended user.
- Layout: title/description → KPIs → filters → charts → model results → key findings.
- KPIs shown and how each one is computed (which gold table).
- Filters and interactions.
- How to run it, or the deployment link.

## 7. Conclusion
- Answers to the objectives in section 1, one line each.
- Limitations: one full season, no off-ball data, local mode only, …
- Future work: 360 data, more seasons, Delta Lake, scheduling, …

## 8. Original work and what we changed
> Required. Keep it honest and specific.

This project builds on **[soccer-spark-analysis](https://github.com/Senaye2003/soccer-spark-analysis)** by Senaye2003 (MIT License). We kept its module structure and its query style.

| Area | Original | Our version |
|---|---|---|
| Data | La Liga 2020/21, 35 matches (Barcelona only) | _…_ |
| Ingestion | statsbombpy + pandas on the driver | _…_ |
| Cleaning | type coercion, missing minutes set to 0 | _…_ |
| Spark SQL / joins | one join (goals × matches) | _…_ |
| ML | LogReg using StatsBomb xG as a feature | _…_ |
| Dashboard | none | _…_ |
| Tests | 3 test files | _…_ |

## 9. Team contributions
| Member | Role | Main contributions |
|---|---|---|
| _…_ | Data & cleaning | _…_ |
| _…_ | Spark engineering | _…_ |
| _…_ | EDA & visualisation | _…_ |
| _…_ | Modelling | _…_ |
| _…_ | Dashboard | _…_ |
| _…_ | Report, QA, presentation | _…_ |

## References
1. StatsBomb Open Data. https://github.com/statsbomb/open-data
2. Senaye2003, *soccer-spark-analysis* (MIT). https://github.com/Senaye2003/soccer-spark-analysis
3. Apache Spark documentation. https://spark.apache.org/docs/latest/
4. _Any paper or article on xG used for the feature design._

## Appendix
- A. How to run (copy from README).
- B. Full schema of the silver events table.
- C. Extra charts and query outputs.

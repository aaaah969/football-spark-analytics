# Contributing

How our team works on this repository. Short rules, applied every day.

## Workflow
1. **Pick an issue** from the current milestone and assign yourself.
2. **Create a branch** from `main`: `<type>/<short-name>`, e.g. `feat/spark-ingestion`, `fix/null-minutes`, `docs/report-eda`.
3. **Commit small and often** using [Conventional Commits](https://www.conventionalcommits.org/):
   - `feat:` new functionality · `fix:` bug fix · `docs:` documentation · `test:` tests · `refactor:` no behaviour change · `chore:` tooling
   - Example: `feat(sql): add rolling 5-match form with window function`
4. **Add a row to [WHAT_WE_CHANGED.md](WHAT_WE_CHANGED.md)** in the *same commit* as the change.
5. **Open a pull request** and fill in the template. Another member reviews it before merging.
6. **CI must be green** before merging.
7. **Push at least once a day.** Nothing stays only on a laptop overnight.

## Project rules
- **Never commit raw data** (`data/raw/`, `output/`). Only small gold tables needed by the dashboard may be committed.
- **Leakage rule:** StatsBomb's own xG is a *benchmark only*, never a model feature.
- Paths are relative to the repo root (`pathlib`), never `C:\Users\...`.
- Credentials (API tokens, Streamlit secrets, keys) are never committed.

## Daily rhythm (10-day sprint)
- **Morning stand-up (15 min):** done yesterday · doing today · blocked by.
- **Evening:** push, update the issue, tick checkboxes.
- **Day 8 = feature freeze.** After that, only fixes, docs, slides and rehearsal.

See [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md), section 4.3, for the day-by-day plan.

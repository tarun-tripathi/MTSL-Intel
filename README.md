# MTSL Intel — Investment Intelligence Prototype

A Streamlit application and chatbot prototype for exploring a five-year capital investment planning dataset. It demonstrates data ingestion, cleaning, validation, PostgreSQL storage, dashboards and natural-language SQL queries.

**Live demo:** https://mtsl-intel.streamlit.app/

**Dashboard**

![Dashboard](docs/dashboard.png)

**Chatbot**

![Chatbot](docs/chatbot.png)

## What it does

- **Data pipeline:** upload an Excel workbook in the Pipeline page, clean and validate it, then load it into PostgreSQL. Replace mode requires an explicit confirmation.
- **Dashboard:** budget by company, region and fiscal year, investment categories, funding sources and top plants.
- **Data Explorer:** filter investments by company, region, category and plant, and download as CSV.
- **Validation Report:** pass rate for every validation rule, plus the rows that were quarantined.
- **Chatbot:** answers questions in English, Hindi, Hinglish and German. Category-versus-funding questions use a deterministic SQL cross-tab over all loaded records, with counts and within-category / within-funding percentages; they do not require a fiscal-year choice. Results can be downloaded as CSV, Excel or PDF, and the generated SQL is always shown.

## Demo data notice

This project uses demonstration/sample data, not Motherson's actual investment or operational records. Figures, record counts, company or plant examples, regional breakdowns, screenshots and chatbot outputs are illustrative only and must not be interpreted or quoted as verified Motherson business information. The source workbook used for the demonstration is not included in this public repository.

## Data and validation

| Component | Implementation |
|---|---|
| Ingestion | Excel workbook, configured header row, column standardisation |
| Cleaning | 8 documented cleaning rules with a sampled audit log; high-volume rules record capped examples rather than every changed cell. Only exact duplicate rows are removed, so distinct line items sharing an investment ID are preserved |
| Validation | 11 checks with HARD and SOFT severity |
| Quarantine | Rows failing HARD checks are separated with failure reasons |
| Database | PostgreSQL with linked investment, budget and monthly cashflow tables |

Validation pass rate is calculated across validation checks; it should not be interpreted as the percentage of unique records that passed every rule.

## How it works

```
Excel file
   |
   v
1. Ingestion   -> reads the raw sheet, standardises column names
2. Cleaning    -> 8 rules (nulls, placeholders, value fixes, normalisation, duplicates); the audit log stores examples, not every changed cell
3. Validation  -> 11 checks (HARD / SOFT); rows failing HARD checks go to quarantine
4. Database    -> PostgreSQL tables: investments, investment_budget,
                  investment_monthly_cashflow, investment_quarantine
   |
   v
Streamlit app (Dashboard, Data Explorer, Validation Report, Chatbot, Pipeline with workbook upload)
```

**Chatbot flow:** a rule-based intent parser first detects the company, region, plant, category and fiscal year in the question and builds the SQL. Structural questions (including category × funding-source analysis) use all applicable loaded records without asking for a fiscal year. If the rule-based builder cannot handle a question, Google Gemini 2.5 Flash is used as a fallback to generate SQL. The query is then run on PostgreSQL and the result is shown as a table; charts are shown when a single-dimensional chart is appropriate.

## Tech stack

Python, Pandas, PostgreSQL (SQLAlchemy, psycopg2), Streamlit, Plotly, Google Gemini 2.5 Flash, ReportLab and OpenPyXL for exports.

## Run it locally

1. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```
2. Create a `.env` file in the project root:
   ```
   DB_HOST=localhost
   DB_PORT=5432
   DB_NAME=motherson_intel
   DB_USER=postgres
   DB_PASSWORD=your_password
   GEMINI_API_KEY=your_gemini_key
   ```
3. Place the source Excel file in `data/raw/`, then load the database:
   ```bash
   python src/pipeline.py --reload
   ```
4. Start the app:
   ```bash
   streamlit run app.py
   ```

## Project structure

```
app.py              Streamlit app (5 pages)
src/ingestion.py    Layer 1: read Excel
src/cleaning.py     Layer 2: cleaning rules + audit log
src/validation.py   Layer 3: validation rules + quarantine
src/database.py     Layer 4: PostgreSQL schema and load
src/pipeline.py     Runs layers 1-4 in order
src/chatbot.py      Intent parser, SQL builder, Gemini fallback
data/logs/          Cleaning log, validation report, quarantine
```

## Security notes

- Chatbot queries run in a PostgreSQL read-only transaction and have a 15-second statement timeout.
- The Python SQL check is a basic guard, not a complete SQL parser or security boundary. Do not expose this prototype to untrusted users or treat it as production-hardened.
- For any shared deployment, configure a dedicated least-privilege database account for chatbot reads, separate from the account used by the ingestion pipeline. Restrict that account to the required tables and avoid using a PostgreSQL superuser such as `postgres` for the public app.

## Tests

Run the regression test suite with:

```bash
python -m unittest discover -s tests -v
```

The suite covers chatbot query routing and relationship analysis, Gemini schema values, per-row quarantine payloads, numeric and null boolean-like cleaning, and accurate duplicate-removal audit entries. The same discovery command is run by GitHub Actions on pushes and pull requests to `main`.

## Limitations

- The chatbot's rule-based parser covers common question types; unusual questions rely on Gemini and may need rephrasing.
- Built as an internship prototype, not a hardened production system.
- The original development workbook is not included in this repository; the public project should be evaluated as a prototype using demonstration data.

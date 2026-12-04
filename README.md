# Why do employees leave? HR attrition analytics on Databricks

MADSC102 – Unlocking the Power of Big Data · Final Exam · Aytan Mammadova · MADSC102-MUC07897 · December 2026

## Business problem

A company of about 4,000 employees loses around 15% of its staff every year. Each leaver delays projects and has to be replaced and trained. This project finds **where** attrition is highest, **why** people leave, and **which current employees are at risk**, so HR can target its retention budget.

## Data (Option B: Kaggle CSV)

**HR Analytics Case Study** by vjchoudhary7 – https://www.kaggle.com/datasets/vjchoudhary7/hr-analytics-case-study

|File|Rows|Content|
|-|-|-|
|general\_data.csv|4,410|Employee master data incl. Attrition (Yes/No)|
|employee\_survey\_data.csv|4,410|Environment / job satisfaction, work-life balance|
|manager\_survey\_data.csv|4,410|Job involvement, performance rating|
|in\_time.csv / out\_time.csv|4,410 × 261 days|Daily clock-in / clock-out times for 2015|

The raw CSVs are not included in this repository (see `data/README.md`).

## Platform and architecture

Databricks Free Edition (serverless), Unity Catalog, Delta tables, PySpark, SQL, AI/BI dashboard.

```
5 Kaggle CSVs ──> Unity Catalog volume (raw\_files)
              ──> BRONZE  Delta tables, raw text, snake\_case column names (5 tables)
              ──> SILVER  silver\_employees (4,410 rows) + silver\_attendance (1,151,010 rows)
                          + quarantine tables for rows that break business rules
              ──> GOLD    gold\_attrition\_by\_role, gold\_monthly\_attendance, gold\_flight\_risk
              ──> SQL queries · PySpark analysis notebook · AI/BI dashboard
```

## Notebooks

|Notebook|What it does|
|-|-|
|`00\_setup`|Creates schema `workspace.hr\_analytics` and volume `raw\_files`; checks the upload|
|`01\_ingest\_bronze`|Reads the 5 CSVs (all columns as text), renames columns to snake\_case, adds lineage columns, saves 5 bronze Delta tables|
|`02\_clean\_silver`|Cleans, joins and types the employee data; unpivots the attendance files from wide to long; detects holidays; builds the silver tables|
|`03\_gold\_tables`|Builds 3 aggregated gold tables for SQL and the dashboard|
|`04\_eda\_analysis`|Explores the silver tables with PySpark and records the key findings|

## Data cleaning

* Missing values stored as the text "NA" converted to real NULLs
* 111 missing values in 5 columns filled: median imputation; total working years taken from years at company
* 3 constant columns (EmployeeCount, Over18, StandardHours) detected automatically and dropped; StandardHours = 8 kept as the overtime threshold
* All columns cast safely to the right types (`try\_cast`)
* Survey codes (1–4) decoded to labels; Attrition Yes/No converted to a numeric target `is\_attrited`
* Duplicate check: 4,410 rows = 4,410 unique employees
* Attendance unpivoted from 261 date columns to **1,151,010 rows**; **12 public holidays** detected (days nobody clocked in) and separated from personal leave
* 9 business-rule checks (e.g. company tenure ≤ whole career, check-out after check-in): **0 rows quarantined**, all checks passed

## SQL analysis

7 saved queries in `sql/analysis\_queries.sql` (aggregation, joins, CTEs, PIVOT, NTILE, LAG, RANK with QUALIFY).

## Key findings

Overall attrition: **16.1%** (711 of 4,410). Average working day: **7.7 hours**.

1. **Long working days are the strongest driver.** Employees averaging more than 8 hours a day leave at 28–29%, almost 3× the rate of those under 8 hours (\~10.5%). Leavers worked about 45 minutes more per day (8.3 h vs 7.6 h).
2. **The first year is the riskiest.** 34.9% of employees in their first two years (0–1 y tenure) left, vs 10.4% after 10+ years.
3. **Frequent business travel triples attrition:** 24.9% vs 8.0% for non-travellers.
4. **Satisfaction matters:** low job satisfaction combined with bad work-life balance leads to 47% attrition, 3× the company average.
5. **Human Resources has the highest department attrition** (30.2%, about twice R\&D and Sales). Research Directors are the job role with the highest attrition (23.8%).
6. **85 current employees** are flagged as high risk (3+ of 5 risk factors).

**Data-quality note:** job roles do not match departments in this dataset (e.g. Laboratory Technicians in HR), and monthly hours and weekday leave are almost constant, which suggests the data is synthetic. Department and job role are therefore analysed separately, and conclusions focus on differences between groups rather than trends over time.

## Dashboard

AI/BI dashboard *HR Attrition Dashboard*: 3 KPI counters, 4 charts (attrition by department, by working hours, satisfaction heatmap, business travel), a high-risk employee table, and filters.

!\[Dashboard](screenshots/dashboard.png)

## Bonus

* Databricks Job `hr\_attrition\_pipeline` (ingest → clean → gold), serverless, scheduled daily at 06:00 <!-- delete this line if you did not build the Job -->

## How to run

1. Download the 5 CSV files from Kaggle (link above).
2. Run `00\_setup`, then upload the CSVs to the volume `workspace.hr\_analytics.raw\_files`.
3. Run notebooks `01` → `04` in order (or run the Job), then the SQL queries and the dashboard.


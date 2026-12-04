# Databricks notebook source
# MAGIC %sql
# MAGIC USE workspace.hr_analytics;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_attrition_by_role AS
# MAGIC SELECT department,
# MAGIC        job_role,
# MAGIC        COUNT(*)                         AS employees,
# MAGIC        SUM(is_attrited)                 AS leavers,
# MAGIC        ROUND(100 * AVG(is_attrited), 1) AS attrition_pct,
# MAGIC        ROUND(AVG(avg_daily_hours), 2)   AS avg_daily_hours,
# MAGIC        ROUND(AVG(job_satisfaction), 2)  AS avg_job_satisfaction,
# MAGIC        ROUND(AVG(monthly_income))       AS avg_monthly_income
# MAGIC FROM silver_employees
# MAGIC GROUP BY department, job_role;
# MAGIC
# MAGIC SELECT * FROM gold_attrition_by_role ORDER BY attrition_pct DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_monthly_attendance AS
# MAGIC SELECT CAST(date_trunc('MONTH', a.work_date) AS DATE) AS month,
# MAGIC        e.department,
# MAGIC        e.employment_status,
# MAGIC        ROUND(AVG(CASE WHEN a.day_status = 'Present' THEN a.hours_worked END), 2) AS avg_hours_per_day,
# MAGIC        ROUND(100 * AVG(CASE WHEN a.day_status = 'Leave' THEN 1
# MAGIC                             WHEN a.day_status = 'Present' THEN 0 END), 1) AS leave_rate_pct,
# MAGIC        COUNT(*) AS employee_days
# MAGIC FROM silver_attendance a
# MAGIC JOIN silver_employees e USING (employee_id)
# MAGIC WHERE a.dq_reason IS NULL AND a.day_status <> 'Holiday'
# MAGIC GROUP BY ALL;
# MAGIC
# MAGIC SELECT month, employment_status, ROUND(AVG(avg_hours_per_day), 2) AS avg_hours
# MAGIC FROM gold_monthly_attendance
# MAGIC GROUP BY ALL
# MAGIC ORDER BY month, employment_status;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE gold_flight_risk AS
# MAGIC SELECT *,
# MAGIC        CASE WHEN risk_flags >= 3 THEN 'High'
# MAGIC             WHEN risk_flags = 2  THEN 'Medium'
# MAGIC             ELSE 'Low' END AS risk_level
# MAGIC FROM (
# MAGIC   SELECT employee_id, department, job_role, job_level, business_travel,
# MAGIC          avg_daily_hours, job_satisfaction_label, environment_satisfaction_label,
# MAGIC          work_life_balance_label, years_since_last_promotion,
# MAGIC          ( CASE WHEN avg_daily_hours > 8                   THEN 1 ELSE 0 END
# MAGIC          + CASE WHEN job_satisfaction = 1                  THEN 1 ELSE 0 END
# MAGIC          + CASE WHEN environment_satisfaction = 1          THEN 1 ELSE 0 END
# MAGIC          + CASE WHEN work_life_balance = 1                 THEN 1 ELSE 0 END
# MAGIC          + CASE WHEN business_travel = 'Travel Frequently' THEN 1 ELSE 0 END ) AS risk_flags
# MAGIC   FROM silver_employees
# MAGIC   WHERE is_attrited = 0
# MAGIC );
# MAGIC
# MAGIC SELECT risk_level, COUNT(*) AS employees FROM gold_flight_risk GROUP BY risk_level;
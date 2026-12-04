-- HR attrition analytics: SQL analysis queries
-- Catalog: workspace · Schema: hr_analytics · Run in Databricks SQL Editor

-- Q1 q1_attrition_by_department: which department loses the most people?
SELECT department,
       SUM(employees) AS employees,
       SUM(leavers)   AS leavers,
       ROUND(100 * SUM(leavers) / SUM(employees), 1) AS attrition_pct
FROM gold_attrition_by_role
GROUP BY department
ORDER BY attrition_pct DESC;

-- Q2 q2_hours_vs_attrition: do people who work longer days leave more?
SELECT work_hours_band,
       COUNT(*)                         AS employees,
       ROUND(AVG(avg_daily_hours), 2)   AS avg_hours,
       ROUND(100 * AVG(is_attrited), 1) AS attrition_pct
FROM silver_employees
GROUP BY work_hours_band
ORDER BY work_hours_band;

-- Q3 q3_satisfaction_matrix: job satisfaction x work-life balance (% who left)
SELECT * FROM (
  SELECT job_satisfaction_label, work_life_balance_label, is_attrited * 100.0 AS left_pct
  FROM silver_employees
)
PIVOT (AVG(left_pct) FOR work_life_balance_label IN ('Bad', 'Good', 'Better', 'Best'))
ORDER BY CASE job_satisfaction_label
           WHEN 'Low' THEN 1 WHEN 'Medium' THEN 2 WHEN 'High' THEN 3 ELSE 4 END;

-- Q4 q4_income_quartiles: does pay make a difference?
WITH q AS (
  SELECT is_attrited, monthly_income,
         NTILE(4) OVER (ORDER BY monthly_income) AS income_quartile
  FROM silver_employees
)
SELECT income_quartile,
       MIN(monthly_income) AS from_income,
       MAX(monthly_income) AS to_income,
       COUNT(*)            AS employees,
       ROUND(100 * AVG(is_attrited), 1) AS attrition_pct
FROM q
GROUP BY income_quartile
ORDER BY income_quartile;

-- Q5 q5_monthly_hours_trend: leavers vs stayers, month by month (joins 1.15M attendance rows)
WITH m AS (
  SELECT CAST(date_trunc('MONTH', a.work_date) AS DATE) AS month,
         e.employment_status,
         AVG(a.hours_worked) AS avg_hours
  FROM silver_attendance a
  JOIN silver_employees e USING (employee_id)
  WHERE a.day_status = 'Present' AND a.dq_reason IS NULL
  GROUP BY ALL
)
SELECT month,
       employment_status,
       ROUND(avg_hours, 2) AS avg_hours,
       ROUND(avg_hours - LAG(avg_hours) OVER (PARTITION BY employment_status ORDER BY month), 2)
         AS change_vs_prev_month
FROM m
ORDER BY month, employment_status;

-- Q6 q6_riskiest_roles: the 3 job roles with the highest attrition
WITH roles AS (
  SELECT job_role,
         COUNT(*)                         AS employees,
         ROUND(100 * AVG(is_attrited), 1) AS attrition_pct
  FROM silver_employees
  GROUP BY job_role
)
SELECT *,
       RANK() OVER (ORDER BY attrition_pct DESC) AS rnk
FROM roles
QUALIFY RANK() OVER (ORDER BY attrition_pct DESC) <= 3
ORDER BY rnk;

-- Q7 q7_dq_role_vs_department: data-quality check, job roles vs departments
SELECT department, job_role, COUNT(*) AS employees
FROM silver_employees
GROUP BY ALL
ORDER BY department, employees DESC;

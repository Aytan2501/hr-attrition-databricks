# Databricks notebook source
from pyspark.sql import functions as F

spark.sql("USE workspace.hr_analytics")
META = ["_source_file", "_ingested_at"]

def clean_text(df):
    """trim spaces; 'NA' and empty text become real NULLs"""
    return df.select([
        F.when(F.trim(F.col(c)).isin("", "NA"), None).otherwise(F.trim(F.col(c))).alias(c)
        for c in df.columns])

gen   = clean_text(spark.table("bronze_general").drop(*META))
emp_s = clean_text(spark.table("bronze_employee_survey").drop(*META))
mgr_s = clean_text(spark.table("bronze_manager_survey").drop(*META))

# COMMAND ----------

for name, df in [("general", gen), ("employee_survey", emp_s), ("manager_survey", mgr_s)]:
    print(name)
    display(df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]))

# COMMAND ----------

for name, df in [("general", gen), ("employee_survey", emp_s), ("manager_survey", mgr_s)]:
    print(f"{name}: {df.count():,} rows, {df.select('employee_id').distinct().count():,} unique employee_id")
gen, emp_s, mgr_s = gen.dropDuplicates(), emp_s.dropDuplicates(), mgr_s.dropDuplicates()

# COMMAND ----------

n_distinct = gen.agg(*[F.countDistinct(c).alias(c) for c in gen.columns]).first().asDict()
const_cols = [c for c, n in n_distinct.items() if n <= 1]
print("Constant columns:", const_cols)
STD_HOURS = int(gen.select("standard_hours").first()[0])
print("Standard working hours:", STD_HOURS)
gen = gen.drop(*const_cols)

# COMMAND ----------

emp = gen.join(emp_s, "employee_id", "left").join(mgr_s, "employee_id", "left")
text_cols = ["attrition", "business_travel", "department", "education_field",
             "gender", "job_role", "marital_status"]
for c in emp.columns:
    if c not in text_cols:
        emp = emp.withColumn(c, F.expr(f"try_cast(try_cast({c} AS DOUBLE) AS INT)"))
print(emp.count(), "employees,", len(emp.columns), "columns")

# COMMAND ----------

emp = emp.withColumn("total_working_years",
                     F.coalesce(F.col("total_working_years"), F.col("years_at_company")))
fill_cols = ["num_companies_worked", "environment_satisfaction", "job_satisfaction", "work_life_balance"]
medians = emp.agg(*[F.percentile_approx(c, 0.5).alias(c) for c in fill_cols]).first().asDict()
print("Medians used:", medians)
emp = emp.fillna(medians)

# COMMAND ----------

def label(col_name, names):
    """code 1 -> names[0], code 2 -> names[1], ..."""
    expr = F.lit(None).cast("string")
    for code, name in enumerate(names, start=1):
        expr = F.when(F.col(col_name) == code, name).otherwise(expr)
    return expr

LEVEL4 = ["Low", "Medium", "High", "Very High"]
emp = (emp
    .withColumn("is_attrited", F.when(F.col("attrition") == "Yes", 1).otherwise(0))
    .withColumn("education_level", label("education", ["Below College", "College", "Bachelor", "Master", "Doctor"]))
    .withColumn("environment_satisfaction_label", label("environment_satisfaction", LEVEL4))
    .withColumn("job_satisfaction_label", label("job_satisfaction", LEVEL4))
    .withColumn("job_involvement_label", label("job_involvement", LEVEL4))
    .withColumn("work_life_balance_label", label("work_life_balance", ["Bad", "Good", "Better", "Best"]))
    .withColumn("performance_rating_label", label("performance_rating", ["Low", "Good", "Excellent", "Outstanding"]))
    .withColumn("business_travel", F.regexp_replace("business_travel", "[_-]", " ")))

display(emp.select("attrition", "is_attrited", "job_satisfaction", "job_satisfaction_label",
                   "work_life_balance_label", "business_travel").limit(5))

# COMMAND ----------

emp = emp.withColumn("dq_reason",
    F.when(F.col("employee_id").isNull(), "missing employee_id")
     .when(~F.col("age").between(18, 65), "age out of range")
     .when(F.col("monthly_income") <= 0, "invalid income")
     .when(F.col("years_at_company") > F.col("total_working_years"), "company tenure > whole career")
     .when(F.col("years_since_last_promotion") > F.col("years_at_company"), "promotion before joining")
     .when(F.col("years_with_curr_manager") > F.col("years_at_company"), "manager tenure > company tenure"))

emp_quarantine = emp.filter(F.col("dq_reason").isNotNull())
emp_clean = emp.filter(F.col("dq_reason").isNull()).drop("dq_reason")
emp_quarantine.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("quarantine_employees")
print(f"Employees clean: {emp_clean.count():,} | quarantined: {emp_quarantine.count():,}")
display(emp_quarantine.groupBy("dq_reason").count())

# COMMAND ----------

def to_long(table, value_name):
    wide = spark.table(table).drop(*META)
    date_cols = [c for c in wide.columns if c != "employee_id"]
    return wide.unpivot(ids=["employee_id"], values=date_cols,
                        variableColumnName="work_date", valueColumnName=value_name)

att = (to_long("bronze_in_time", "in_raw")
       .join(to_long("bronze_out_time", "out_raw"), ["employee_id", "work_date"])
       .withColumn("employee_id", F.expr("try_cast(employee_id AS INT)"))
       .withColumn("work_date", F.to_date("work_date"))
       .withColumn("in_ts", F.expr("try_to_timestamp(nullif(trim(in_raw), 'NA'))"))
       .withColumn("out_ts", F.expr("try_to_timestamp(nullif(trim(out_raw), 'NA'))"))
       .drop("in_raw", "out_raw"))

print(f"{att.count():,} attendance rows")
display(att.orderBy("employee_id", "work_date").limit(5))

# COMMAND ----------

holidays = (att.groupBy("work_date").agg(F.count("in_ts").alias("n_present"))
               .filter("n_present = 0").select("work_date"))
print("Public holidays found:", holidays.count())
display(holidays.orderBy("work_date"))

# COMMAND ----------

att = (att
    .join(holidays.withColumn("is_holiday", F.lit(True)), "work_date", "left")
    .withColumn("hours_worked",
        F.round((F.unix_timestamp("out_ts") - F.unix_timestamp("in_ts")) / 3600, 2))
    .withColumn("day_status",
        F.when(F.col("is_holiday"), "Holiday")
         .when(F.col("in_ts").isNull(), "Leave")
         .otherwise("Present"))
    .drop("is_holiday")
    .withColumn("dq_reason",
        F.when((F.col("day_status") == "Present") & F.col("out_ts").isNull(), "missing check-out")
         .when(F.col("hours_worked") <= 0, "check-out before check-in")
         .when(F.col("hours_worked") > 16, "shift longer than 16 h")))

att.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_attendance")
(spark.table("silver_attendance").filter("dq_reason IS NOT NULL")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("quarantine_attendance"))
display(spark.table("silver_attendance").groupBy("day_status").count())

# COMMAND ----------

good_days = spark.table("silver_attendance").filter("dq_reason IS NULL")
att_kpis = good_days.groupBy("employee_id").agg(
    F.round(F.avg(F.when(F.col("day_status") == "Present", F.col("hours_worked"))), 2).alias("avg_daily_hours"),
    F.sum(F.when(F.col("day_status") == "Leave", 1).otherwise(0)).alias("leave_days"),
    F.sum(F.when(F.col("hours_worked") > STD_HOURS, 1).otherwise(0)).alias("overtime_days"))

silver = (emp_clean.join(att_kpis, "employee_id", "left")
    .withColumn("employment_status", F.when(F.col("is_attrited") == 1, "Left").otherwise("Stayed"))
    .withColumn("work_hours_band",
        F.when(F.col("avg_daily_hours") < 7, "1: < 7 h").when(F.col("avg_daily_hours") < 8, "2: 7-8 h")
         .when(F.col("avg_daily_hours") < 9, "3: 8-9 h").when(F.col("avg_daily_hours").isNotNull(), "4: 9+ h")
         .otherwise("Unknown"))
    .withColumn("age_band",
        F.when(F.col("age") < 25, "<25").when(F.col("age") < 35, "25-34")
         .when(F.col("age") < 45, "35-44").otherwise("45+"))
    .withColumn("tenure_band",
        F.when(F.col("years_at_company") < 2, "0-1 y").when(F.col("years_at_company") < 5, "2-4 y")
         .when(F.col("years_at_company") < 10, "5-9 y").otherwise("10+ y"))
    .withColumn("_processed_at", F.current_timestamp()))

silver.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("silver_employees")

# COMMAND ----------

s = spark.table("silver_employees")
print(f"silver_employees: {s.count():,} rows | quarantine_employees: {spark.table('quarantine_employees').count():,}")
print(f"silver_attendance: {spark.table('silver_attendance').count():,} rows | quarantine_attendance: {spark.table('quarantine_attendance').count():,}")
display(s.agg(F.round(100 * F.avg("is_attrited"), 1).alias("attrition_pct"),
              F.round(F.avg("avg_daily_hours"), 2).alias("avg_daily_hours")))
display(s.groupBy("work_hours_band").count().orderBy("work_hours_band"))
# Databricks notebook source
import re
from pyspark.sql import functions as F

VOL = "/Volumes/workspace/hr_analytics/raw_files"
spark.sql("USE workspace.hr_analytics")

# COMMAND ----------

def snake(name):
    # EmployeeID -> employee_id
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name).lower()

def ingest(file_name, table_name):
    df = (spark.read
          .option("header", True)
          .option("inferSchema", False)
          .csv(f"{VOL}/{file_name}"))
    df = df.toDF(*[snake(c) for c in df.columns])
    if "_c0" in df.columns:
        df = df.withColumnRenamed("_c0", "employee_id")
    df = (df.withColumn("_source_file", F.lit(file_name))
            .withColumn("_ingested_at", F.current_timestamp()))
    df.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name)
    print(f"{table_name}: {df.count():,} rows, {len(df.columns) - 2} data columns")

# COMMAND ----------

files = [("general_data.csv", "bronze_general"),
         ("employee_survey_data.csv", "bronze_employee_survey"),
         ("manager_survey_data.csv", "bronze_manager_survey"),
         ("in_time.csv", "bronze_in_time"),
         ("out_time.csv", "bronze_out_time")]

for file_name, table_name in files:
    ingest(file_name, table_name)

# COMMAND ----------

display(spark.table("bronze_general").limit(5))
display(spark.table("bronze_in_time").select("employee_id", "2015-01-01", "2015-01-02", "2015-01-05").limit(5))
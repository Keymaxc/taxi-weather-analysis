# Databricks notebook source
# MAGIC %pip install kagglehub
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import kagglehub
import os, glob, re
import pandas as pd

TAXI_SLUG = "neilclack/nyc-taxi-trip-data-google-public-data"
RAW_TAXI  = "workspace.data.raw_taxi"

def clean_col(c: str) -> str:
    c = re.sub(r"[ ,;{}()\n\t=]+", "_", c.strip())
    c = re.sub(r"__+", "_", c)
    return c.lower().strip("_")

# COMMAND ----------

taxi_path = kagglehub.dataset_download(TAXI_SLUG)
print("taxi_path:", taxi_path)

# COMMAND ----------

import os, glob

all_csvs = glob.glob(os.path.join(taxi_path, "**/*.csv"), recursive=True)
taxi_2018 = [f for f in all_csvs if os.path.basename(f) == "original_cleaned_nyc_taxi_data_2018.csv"]

print("All CSV:", all_csvs)
print("Selected 2018:", taxi_2018)

f = taxi_2018[0]
print("Using:", f, "size(MB)=", round(os.path.getsize(f)/1024/1024, 2))

# COMMAND ----------

spark.sql("DROP TABLE IF EXISTS workspace.data.raw_taxi")

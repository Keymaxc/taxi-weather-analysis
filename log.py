# Databricks notebook source
from pyspark.sql import functions as F

LANDING_TBL = "workspace.data.log_landing"
STREAM_TBL  = "workspace.data.stream_logs"  

spark.sql(f"CREATE TABLE IF NOT EXISTS {LANDING_TBL} (event_ts TIMESTAMP, log_line STRING) USING DELTA")
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {STREAM_TBL} (
  event_ts TIMESTAMP,
  user_id STRING,
  action STRING,
  amount INT,
  log_line STRING
) USING DELTA
""")

print("Monitoring:", LANDING_TBL, "and", STREAM_TBL)


# COMMAND ----------

from datetime import datetime
import time

LANDING_TBL = "workspace.data.log_landing"
STREAM_TBL  = "workspace.data.stream_logs"

def get_stats(tbl, ts_col="event_ts"):
    df = spark.table(tbl)
    r = df.agg(
        F.count("*").alias("rows"),
        F.max(ts_col).alias("latest_ts")
    ).collect()[0]
    return int(r["rows"]), r["latest_ts"]

prev_landing = None
prev_stream  = None
prev_time    = None

print(f"{'time':19} | {'landing':>10} {'+':>6} {'rate/s':>7} | {'stream':>10} {'+':>6} {'rate/s':>7} | latest_landing_ts")
print("-"*110)

for _ in range(120):  
    now = datetime.now()
    landing_rows, landing_latest = get_stats(LANDING_TBL)
    stream_rows,  stream_latest  = get_stats(STREAM_TBL)

    if prev_time is None:
        d_l = 0
        d_s = 0
        rate_l = 0.0
        rate_s = 0.0
    else:
        dt = (now - prev_time).total_seconds()
        d_l = landing_rows - prev_landing
        d_s = stream_rows  - prev_stream
        rate_l = (d_l / dt) if dt > 0 else 0.0
        rate_s = (d_s / dt) if dt > 0 else 0.0

    print(f"{now.strftime('%Y-%m-%d %H:%M:%S')} | "
          f"{landing_rows:10d} {d_l:6d} {rate_l:7.2f} | "
          f"{stream_rows:10d} {d_s:6d} {rate_s:7.2f} | "
          f"{landing_latest}")

    prev_landing = landing_rows
    prev_stream  = stream_rows
    prev_time    = now

    time.sleep(3)


# COMMAND ----------

display(
    spark.table(LANDING_TBL)
      .orderBy(F.col("event_ts").desc())
      .select("event_ts","log_line")
      .limit(200)
)

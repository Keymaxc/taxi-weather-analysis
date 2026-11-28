# Databricks notebook source
from pyspark.sql import functions as F, types as T
import time, random

LANDING_TBL = "workspace.data.log_landing"   
STREAM_TBL  = "workspace.data.stream_logs"  

spark.sql(f"DROP TABLE IF EXISTS {LANDING_TBL}")
spark.sql(f"DROP TABLE IF EXISTS {STREAM_TBL}")

schema = T.StructType([
    T.StructField("event_ts", T.TimestampType(), True),
    T.StructField("log_line", T.StringType(), True),
])

spark.createDataFrame([], schema).write.format("delta").mode("overwrite").saveAsTable(LANDING_TBL)
spark.createDataFrame([], T.StructType([
    T.StructField("event_ts", T.TimestampType(), True),
    T.StructField("user_id", T.StringType(), True),
    T.StructField("action", T.StringType(), True),
    T.StructField("amount", T.IntegerType(), True),
    T.StructField("log_line", T.StringType(), True),
])).write.format("delta").mode("overwrite").saveAsTable(STREAM_TBL)

print("OK created:", LANDING_TBL, "and", STREAM_TBL)


# COMMAND ----------

loc = spark.sql(f"DESCRIBE DETAIL {STREAM_TBL}").select("location").first()["location"]
CHK = loc.rstrip("/") + "/_checkpoints_velocity"

print("Stream table location:", loc)
print("Checkpoint:", CHK)


# COMMAND ----------

from pyspark.sql import functions as F
import time, random

actions = ["SEARCH","CLICK","BOOK","CANCEL","PAY"]
users   = [f"u{i:05d}" for i in range(1, 2001)]

def write_log_batch(n_lines: int):
    now = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())
    lines = []
    for _ in range(n_lines):
        u = random.choice(users)
        a = random.choice(actions)
        amt = random.randint(1, 200)
        lines.append(f"{now} user={u} action={a} amount={amt}")

    df_lines = spark.createDataFrame(lines, "string").toDF("log_line")

    df_out = df_lines.withColumn(
        "event_ts",
        F.to_timestamp(F.regexp_extract("log_line", r"^([^ ]+)", 1))
    ).select("event_ts", "log_line")

    (df_out.write.format("delta")
     .mode("append")
     .saveAsTable(LANDING_TBL))

for i in range(50):          
    write_log_batch(300)     
    print(f"[APPEND] batch {i+1}/50 -> +300 lines")
    time.sleep(5)

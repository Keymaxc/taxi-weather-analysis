# Databricks notebook source
# MAGIC %pip install requests

# COMMAND ----------

import json
import requests
import pandas as pd
from pyspark.sql import functions as F

LAT = 40.7128
LON = -74.0060
TZ  = "America/New_York"

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"

RANGES = [("2020-03-01", "2020-03-31")]


# COMMAND ----------

def fetch_archive(start_date: str, end_date: str):
    params = {
        "latitude": LAT,
        "longitude": LON,
        "start_date": start_date,
        "end_date": end_date,
        "hourly": "temperature_2m,precipitation,wind_speed_10m",
        "timezone": TZ
    }
    r = requests.get(ARCHIVE_URL, params=params, timeout=90)
    r.raise_for_status()
    return r.json()


# COMMAND ----------

RAW_API_JSON = 'raw_api_json_table'
wrote_first = False


for (s, e) in RANGES:
    payload = fetch_archive(s, e)
    payload_str = json.dumps(payload)

    raw_row = spark.createDataFrame(
        [(s, e, ARCHIVE_URL, payload_str)],
        ["start_date", "end_date", "source_url", "payload_json"]
    )

    mode = "overwrite" if not wrote_first else "append"
    (raw_row.write.format("delta")
        .mode(mode)
        .option("overwriteSchema", "true" if not wrote_first else "false")
        .saveAsTable(RAW_API_JSON))

    wrote_first = True
    print("[OK RAW]", s, "to", e)

print("OK ->", RAW_API_JSON)


# COMMAND ----------

import json, base64


rows = (spark.table(RAW_API_JSON)
        .select("start_date", "end_date", "source_url", "payload_json")
        .collect())

data = []
for r in rows:
    data.append({
        "start_date": r["start_date"],
        "end_date": r["end_date"],
        "source_url": r["source_url"],
        "payload": json.loads(r["payload_json"])  
    })

out_path = "/tmp/raw_api_json.json"
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False, indent=2)

# Bikin link download
with open(out_path, "rb") as f:
    b64 = base64.b64encode(f.read()).decode("utf-8")

displayHTML(f'''
<a download="raw_api_json.json" href="data:application/json;base64,{b64}">
  Download raw_api_json.json
</a>
''')


# COMMAND ----------

wrote_first = False

for (s, e) in RANGES:
    payload = fetch_archive(s, e)

    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    if not times:
        raise ValueError(f"No hourly data returned for {s} to {e}")

    n = len(times)

    def col(name):
        arr = hourly.get(name, None)
        if arr is None:
            return [None] * n

        if len(arr) < n:
            return arr + [None] * (n - len(arr))
        return arr[:n]

    pdf = pd.DataFrame({
        "weather_ts": pd.to_datetime(times),
        "temperature_2m": col("temperature_2m"),
        "precipitation": col("precipitation"),
        "wind_speed_10m": col("wind_speed_10m"),
        "latitude": payload.get("latitude"),
        "longitude": payload.get("longitude"),
    })

    sdf = spark.createDataFrame(pdf)

    mode = "overwrite" if not wrote_first else "append"
    (sdf.write.format("delta")
        .mode(mode)
        .option("overwriteSchema", "true" if not wrote_first else "false")
        .saveAsTable(CLEAN_API_WEATHER))

    wrote_first = True
    print("[OK CLEAN]", s, "to", e)

print("OK ->", CLEAN_API_WEATHER)


# COMMAND ----------

w = spark.table(CLEAN_API_WEATHER)

w2 = (w
    .withColumn("weather_ts", F.col("weather_ts").cast("timestamp"))
    .withColumn("year", F.year("weather_ts"))
    .withColumn("month", F.month("weather_ts"))
    .withColumn("day", F.dayofmonth("weather_ts"))
    .withColumn("hour", F.hour("weather_ts"))
    .dropDuplicates(["weather_ts"])
)

(w2.write.format("delta")
 .mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable(CLEAN_API_WEATHER))

print("Finalized ->", CLEAN_API_WEATHER)


# COMMAND ----------

spark.table(RAW_API_JSON).printSchema()
spark.table(CLEAN_API_WEATHER).printSchema()

print("RAW rows  :", spark.table(RAW_API_JSON).count())
print("CLEAN rows:", spark.table(CLEAN_API_WEATHER).count())

spark.sql(f"""
SELECT
  MIN(weather_ts) AS min_ts,
  MAX(weather_ts) AS max_ts
FROM {CLEAN_API_WEATHER}
""").show(truncate=False)

display(spark.table(CLEAN_API_WEATHER).orderBy(F.col("weather_ts").desc()).limit(10))

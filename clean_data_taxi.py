# Databricks notebook source
# MAGIC %sql
# MAGIC DESCRIBE workspace.data.raw_taxi;
# MAGIC

# COMMAND ----------

renamed = (df
    .withColumnRenamed("VendorID", "vendor_id")
    .withColumnRenamed("RatecodeID", "ratecode_id")
    .withColumnRenamed("PULocationID", "pu_location_id")
    .withColumnRenamed("DOLocationID", "do_location_id")
)

# kolom utama 
keep = [
    "vendor_id",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "ratecode_id",
    "store_and_fwd_flag",
    "pu_location_id",
    "do_location_id",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge"
]

taxi = renamed.select(*[c for c in keep if c in renamed.columns])


# COMMAND ----------

taxi2 = (taxi
    .withColumn("pickup_ts", F.col("tpep_pickup_datetime"))
    .withColumn("dropoff_ts", F.col("tpep_dropoff_datetime"))
    .drop("tpep_pickup_datetime", "tpep_dropoff_datetime")
    .withColumn("pickup_hour_ts", F.date_trunc("hour", F.col("pickup_ts")))
    .withColumn("year",  F.year("pickup_ts"))
    .withColumn("month", F.month("pickup_ts"))
    .withColumn("day",   F.dayofmonth("pickup_ts"))
    .withColumn("hour",  F.hour("pickup_ts"))
    .withColumn("trip_duration_min",
                (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts"))/60.0)
)

# filter
taxi3 = (taxi2
    .filter((F.col("pickup_ts") >= F.lit("2020-03-01").cast("timestamp")) &
            (F.col("pickup_ts") <  F.lit("2020-04-01").cast("timestamp")))
    .filter(F.col("pickup_ts").isNotNull())
    .filter(F.col("dropoff_ts").isNotNull())
    .filter((F.col("trip_duration_min") >= 0) & (F.col("trip_duration_min") <= 6*60))  # max 6 jam
    .filter((F.col("trip_distance").isNull()) | (F.col("trip_distance") >= 0))
    .filter((F.col("fare_amount").isNull()) | (F.col("fare_amount") >= 0))
    .filter((F.col("total_amount").isNull()) | (F.col("total_amount") >= 0))
)

print("clean candidate rows:", taxi3.count())


# COMMAND ----------

(taxi3.write.format("delta")
 .mode("overwrite")
 .option("overwriteSchema", "true")
 .saveAsTable(CLEAN_TAXI))

print("OK ->", CLEAN_TAXI, "rows:", spark.table(CLEAN_TAXI).count())

# COMMAND ----------

spark.sql(f"""
SELECT
  MIN(pickup_ts) AS min_pickup,
  MAX(pickup_ts) AS max_pickup,
  COUNT(*) AS rows
FROM {CLEAN_TAXI}
""").show(truncate=False)

display(spark.table(CLEAN_TAXI).orderBy(F.col("pickup_ts").desc()).limit(10))
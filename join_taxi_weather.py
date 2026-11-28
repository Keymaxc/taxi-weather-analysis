# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.data.summary_taxi_weather_hourly AS
# MAGIC SELECT
# MAGIC   date_trunc('hour', t.pickup_ts) AS hour_ts,
# MAGIC   COUNT(*) AS trips,
# MAGIC   AVG(t.trip_distance) AS avg_distance,
# MAGIC   AVG(t.total_amount) AS avg_total_amount,
# MAGIC   SUM(t.total_amount) AS total_revenue,
# MAGIC   MAX(w.temperature_2m) AS temperature_2m,
# MAGIC   MAX(w.precipitation) AS precipitation,
# MAGIC   MAX(w.wind_speed_10m) AS wind_speed_10m
# MAGIC FROM workspace.data.clean_taxi t
# MAGIC LEFT JOIN workspace.data.clean_api_weather w
# MAGIC   ON date_trunc('hour', t.pickup_ts) = date_trunc('hour', w.weather_ts)
# MAGIC GROUP BY 1
# MAGIC ORDER BY 1;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM workspace.data.summary_taxi_weather_hourly
# MAGIC ORDER BY hour_ts DESC
# MAGIC LIMIT 20;
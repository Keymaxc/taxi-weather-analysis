# Databricks notebook source
from pyspark.sql import functions as F

TAXI_TBL   = "workspace.data.clean_taxi"
WEATHER_TBL= "workspace.data.clean_api_weather"
SUMMARY_TBL= "workspace.data.summary_taxi_weather_hourly"

LANDING_TBL= "workspace.data.log_landing"
STREAM_TBL = "workspace.data.stream_logs"
STREAM_SUM = "workspace.data.summary_stream_minute"


# COMMAND ----------

print("clean_taxi rows:", spark.table(TAXI_TBL).count())
print("clean_weather rows:", spark.table(WEATHER_TBL).count())
print("summary_taxi_weather_hourly rows:", spark.table(SUMMARY_TBL).count())

# COMMAND ----------

top_busy = (spark.table(SUMMARY_TBL)
            .orderBy(F.col("trips").desc())
            .select("hour_ts","trips","temperature_2m","precipitation")
            .limit(10))

display(top_busy)

# COMMAND ----------

rain_compare = (spark.table(SUMMARY_TBL)
    .withColumn("rain_flag", F.when(F.col("precipitation") > 0, F.lit("rain")).otherwise(F.lit("no_rain")))
    .groupBy("rain_flag")
    .agg(
        F.avg("trips").alias("avg_trips_per_hour"),
        F.avg("avg_total_amount").alias("avg_total_amount"),
        F.avg("avg_distance").alias("avg_distance"),
        F.sum("total_revenue").alias("total_revenue_sum")
    )
)

display(rain_compare)

# COMMAND ----------

corrs = spark.table(SUMMARY_TBL).select(
    F.corr("trips", "temperature_2m").alias("corr_trips_temp"),
    F.corr("trips", "precipitation").alias("corr_trips_rain"),
    F.corr("total_revenue", "precipitation").alias("corr_revenue_rain"),
)
display(corrs)

# COMMAND ----------

# MAGIC %pip install plotly
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

from pyspark.sql import functions as F

SUMMARY_TBL = "workspace.data.summary_taxi_weather_hourly"

df = (spark.table(SUMMARY_TBL)
      .select("hour_ts","trips","total_revenue","avg_total_amount","temperature_2m","precipitation")
      .orderBy("hour_ts"))

pdf = df.toPandas()
pdf.head()

# COMMAND ----------

import plotly.express as px

fig = px.line(
    pdf,
    x="hour_ts",
    y="trips",
    title="Jumlah Trip per Jam (Maret 2020)",
)
fig.update_layout(xaxis_title="Waktu", yaxis_title="Trips", hovermode="x unified")
fig.show()

# COMMAND ----------

import plotly.express as px

fig = px.line(
    pdf,
    x="hour_ts",
    y="total_revenue",
    title="Total Revenue per Jam (Maret 2020)",
)
fig.update_layout(xaxis_title="Waktu", yaxis_title="Total Revenue", hovermode="x unified")
fig.show()

# COMMAND ----------

import pandas as pd
import plotly.express as px

pdf2 = pdf.dropna(subset=["precipitation","avg_total_amount"]).copy()

pdf2["rain_bin"] = pd.cut(
    pdf2["precipitation"],
    bins=[-0.001, 0, 1, 5, 100],
    labels=["0", "(0,1]", "(1,5]", "5+"]
)

agg = (pdf2.groupby("rain_bin", observed=True)
       .agg(avg_total_amount=("avg_total_amount","mean"),
            avg_trips=("trips","mean"))
       .reset_index())

fig = px.bar(
    agg,
    x="rain_bin",
    y="avg_total_amount",
    title="Rata-rata Total Amount vs Intensitas Hujan (per jam)"
)
fig.update_layout(xaxis_title="Intensitas Hujan", yaxis_title="Avg Total Amount")
fig.show()


# COMMAND ----------

import plotly.express as px

pdf3 = pdf.dropna(subset=["temperature_2m","trips"]).copy()

fig = px.scatter(
    pdf3,
    x="temperature_2m",
    y="trips",
    title="Trips vs Temperature (per jam)",
    hover_data=["hour_ts","precipitation","total_revenue"]
)
fig.update_layout(xaxis_title="Temperature (°C)", yaxis_title="Trips")
fig.show()

# COMMAND ----------

import plotly.graph_objects as go
from plotly.subplots import make_subplots

p = pdf.dropna(subset=["trips","precipitation"]).copy()

fig = make_subplots(
    rows=2, cols=1,
    shared_xaxes=True,
    vertical_spacing=0.08,
    subplot_titles=("Trips per Jam", "Curah Hujan (mm) per Jam")
)

# Trips (line)
fig.add_trace(
    go.Scatter(x=p["hour_ts"], y=p["trips"], mode="lines", name="Trips"),
    row=1, col=1
)

# Precipitation (bar)
fig.add_trace(
    go.Bar(x=p["hour_ts"], y=p["precipitation"], name="Precipitation (mm)", opacity=0.6),
    row=2, col=1
)

fig.update_layout(
    title="Aktivitas Taxi dan Curah Hujan (Maret 2020)",
    hovermode="x unified",
    height=650
)

fig.update_yaxes(title_text="Trips", row=1, col=1)
fig.update_yaxes(title_text="mm", row=2, col=1)
fig.update_xaxes(title_text="Waktu", row=2, col=1)

fig.show()


# COMMAND ----------

import pandas as pd
import plotly.express as px

p = pdf.dropna(subset=["trips","precipitation"]).copy()
p["rain_flag"] = (p["precipitation"] > 0).map({True:"rain", False:"no_rain"})

agg = p.groupby("rain_flag", observed=True).agg(
    avg_trips=("trips","mean"),
    avg_revenue=("total_revenue","mean")
).reset_index()

fig = px.bar(agg, x="rain_flag", y="avg_trips",
             title="Rata-rata Trips per Jam: Hujan vs Tidak Hujan")
fig.update_layout(xaxis_title="", yaxis_title="Avg Trips per Hour")
fig.show()


# COMMAND ----------

import pandas as pd
import plotly.express as px
from pyspark.sql import functions as F

dfh = (spark.table("workspace.data.clean_taxi")
       .select(F.to_date("pickup_ts").alias("d"), F.hour("pickup_ts").alias("h"))
       .groupBy("d","h").count()
       .orderBy("d","h"))

pdfh = dfh.toPandas()
pivot = pdfh.pivot(index="d", columns="h", values="count").fillna(0)

fig = px.imshow(
    pivot,
    aspect="auto",
    title="Heatmap Jumlah Trip: Hari vs Jam (Maret 2020)",
    labels=dict(x="Jam", y="Tanggal", color="Trips")
)
fig.show()

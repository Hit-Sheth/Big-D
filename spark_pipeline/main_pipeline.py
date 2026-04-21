"""
============================================================
DELHI URBAN INTELLIGENCE — PySpark ETL & Analytics Pipeline
============================================================
BDA Project: Multi-Source Environmental & Traffic Analytics

This pipeline demonstrates:
  1. ETL (Extract, Transform, Load) using PySpark
  2. Multi-source data fusion (CSV + JSON)
  3. Spark SQL for analytical queries
  4. Statistical analysis (Pearson correlation)
  5. Machine Learning (AQI prediction using LinearRegression & RandomForest)
  6. Data quality profiling
  7. 3 V's of Big Data (Volume, Variety, Velocity)

Datasets:
  - delhi_air_quality_rkpuram.csv    (~4,372 daily records, 2014-2026)
  - delhi_historical_weather_hourly.csv (~100,991 hourly records, 1996-2026)
  - data/delhi_traffic_analytics.json   (100+ road segments, 13MB)

Output:
  - processed_data/dashboard_data.js  (JSON data for web dashboard)
============================================================
"""

import os
import sys
import json
import math
from datetime import datetime

# Force UTF-8 encoding for stdout to prevent UnicodeEncodeError on Windows
if sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout.reconfigure(encoding='utf-8')

# ============================================================
# STEP 0: INITIALIZE SPARK SESSION
# ============================================================
print("=" * 60)
print("  DELHI URBAN INTELLIGENCE — PySpark Pipeline")
print("  BDA Project | Multi-Source Analytics")
print("=" * 60)
print()

# Set base directory
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_DIR = os.path.join(BASE_DIR, "processed_data")
os.makedirs(OUTPUT_DIR, exist_ok=True)

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, DoubleType, ArrayType
)
from pyspark.sql.window import Window

print("[INFO] Initializing Spark Session...")

spark = SparkSession.builder \
    .appName("Delhi_Urban_Intelligence_BDA") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .config("spark.ui.showConsoleProgress", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")
print("[✓] Spark session initialized successfully")
print(f"    Spark version: {spark.version}")
print(f"    Master: local[*]")
print()

# ============================================================
# STEP 1: EXTRACT — Load Raw Data from Multiple Sources
# ============================================================
print("─" * 60)
print("STEP 1: EXTRACT — Loading Raw Data")
print("─" * 60)

# ── 1a. Load Air Quality CSV ──
print("\n[INFO] Loading Air Quality data (CSV)...")
aqi_path = os.path.join(BASE_DIR, "delhi_air_quality_rkpuram.csv")
aqi_raw = spark.read.csv(aqi_path, header=True, inferSchema=True)

# Trim column names (they have leading spaces in the CSV)
for col_name in aqi_raw.columns:
    aqi_raw = aqi_raw.withColumnRenamed(col_name, col_name.strip())

aqi_count = aqi_raw.count()
print(f"[✓] Air Quality: {aqi_count} rows, {len(aqi_raw.columns)} columns")
print(f"    Columns: {aqi_raw.columns}")

# ── 1b. Load Weather CSV (100K+ hourly records) ──
print("\n[INFO] Loading Weather data (CSV, ~100K records)...")
weather_path = os.path.join(BASE_DIR, "delhi_historical_weather_hourly.csv")
weather_raw = spark.read.csv(weather_path, header=True, inferSchema=True)

# Trim column names and remove leading underscores
for col_name in weather_raw.columns:
    clean_name = col_name.strip().lstrip('_')
    if clean_name != col_name:
        weather_raw = weather_raw.withColumnRenamed(col_name, clean_name)

weather_count = weather_raw.count()
print(f"[✓] Weather: {weather_count} rows, {len(weather_raw.columns)} columns")
print(f"    Columns: {weather_raw.columns}")

# ── 1c. Load Traffic JSON (13MB nested structure) ──
print("\n[INFO] Loading Traffic data (JSON, 13MB)...")
traffic_json_path = os.path.join(BASE_DIR, "data", "delhi_traffic_analytics.json")

# Use Python's json module to parse deeply nested structure,
# then create Spark DataFrame — demonstrates multi-tool ETL approach
with open(traffic_json_path, 'r') as f:
    traffic_raw_json = json.load(f)

segments = traffic_raw_json.get('network', {}).get('segmentResults', [])
traffic_rows = []
for seg in segments:
    street = seg.get('streetName', 'Unknown')
    distance = seg.get('distance', 0)
    frc = seg.get('frc', 0)
    speed_limit = seg.get('speedLimit', 0)
    for tr in seg.get('segmentTimeResults', []):
        traffic_rows.append({
            'street_name': street,
            'distance_m': float(distance),
            'frc_class': int(frc),
            'speed_limit': int(speed_limit),
            'time_set': int(tr.get('timeSet', 0)),
            'avg_speed': float(tr.get('averageSpeed', 0)),
            'median_speed': float(tr.get('medianSpeed', 0)),
            'harmonic_speed': float(tr.get('harmonicAverageSpeed', 0)),
            'sample_size': int(tr.get('sampleSize', 0)),
            'avg_travel_time': float(tr.get('averageTravelTime', 0)),
            'travel_time_ratio': float(tr.get('travelTimeRatio', 0)),
            'std_dev_speed': float(tr.get('standardDeviationSpeed', 0) or 0),
        })

traffic_df = spark.createDataFrame(traffic_rows)
traffic_count = traffic_df.count()
print(f"[✓] Traffic: {traffic_count} segment-time records from {len(segments)} segments")

print(f"\n[SUMMARY] Total raw records loaded: {aqi_count + weather_count + traffic_count:,}")

# ============================================================
# STEP 2: TRANSFORM — Clean, Parse, Enrich Data
# ============================================================
print("\n" + "─" * 60)
print("STEP 2: TRANSFORM — Cleaning & Enriching Data")
print("─" * 60)

# ── 2a. Transform Air Quality Data ──
print("\n[INFO] Transforming Air Quality data...")

# Parse date column (format: YYYY/M/D)
aqi_df = aqi_raw.withColumn(
    "parsed_date",
    F.to_date(F.col("date"), "yyyy/M/d")
)

# Cast pollutant columns to double and handle nulls
pollutants = ['pm25', 'pm10', 'o3', 'no2', 'so2', 'co']
for pol in pollutants:
    aqi_df = aqi_df.withColumn(pol, F.col(pol).cast("double"))

# Add derived columns: year, month, season
aqi_df = aqi_df.withColumn("year", F.year("parsed_date")) \
    .withColumn("month", F.month("parsed_date")) \
    .withColumn("day", F.dayofmonth("parsed_date"))

# Add season classification (UDF logic via SQL CASE WHEN)
aqi_df = aqi_df.withColumn("season",
    F.when(F.col("month").isin(12, 1, 2), "Winter")
     .when(F.col("month").isin(3, 4, 5), "Summer")
     .when(F.col("month").isin(6, 7, 8, 9), "Monsoon")
     .otherwise("Autumn")
)

# Add AQI category based on PM2.5 (India NAQI standards)
aqi_df = aqi_df.withColumn("aqi_category",
    F.when(F.col("pm25") <= 30, "Good")
     .when(F.col("pm25") <= 60, "Satisfactory")
     .when(F.col("pm25") <= 90, "Moderate")
     .when(F.col("pm25") <= 120, "Poor")
     .when(F.col("pm25") <= 250, "Very Poor")
     .when(F.col("pm25") > 250, "Severe")
     .otherwise("Unknown")
)

# Drop rows where date parsing failed
aqi_df = aqi_df.filter(F.col("parsed_date").isNotNull())
aqi_clean_count = aqi_df.count()
print(f"[✓] AQI cleaned: {aqi_clean_count} rows (dropped {aqi_count - aqi_clean_count} invalid)")

# ── 2b. Transform Weather Data ──
print("\n[INFO] Transforming Weather data (100K+ rows)...")

# Rename datetime column
first_col = weather_raw.columns[0]
weather_df = weather_raw.withColumnRenamed(first_col, "datetime_str")

# Parse datetime (format: YYYYMMDD-HH:MM)
weather_df = weather_df.withColumn(
    "datetime_str", F.trim(F.col("datetime_str"))
)

# Extract date portion (first 8 chars) → parse as date
weather_df = weather_df.withColumn(
    "date_str", F.substring("datetime_str", 1, 8)
).withColumn(
    "parsed_date", F.to_date("date_str", "yyyyMMdd")
)

# Cast numeric columns and handle sentinel values (-9999 = null)
numeric_cols = {
    'tempm': 'temperature',
    'dewptm': 'dew_point',
    'hum': 'humidity',
    'pressurem': 'pressure',
    'vism': 'visibility',
    'wspdm': 'wind_speed',
    'wdird': 'wind_direction'
}

for src, dst in numeric_cols.items():
    if src in weather_df.columns:
        weather_df = weather_df.withColumn(
            dst,
            F.when(
                (F.col(src) == -9999) | (F.col(src) == "N/A"),
                F.lit(None)
            ).otherwise(F.col(src).cast("double"))
        )

# Extract weather condition
if 'conds' in weather_df.columns:
    weather_df = weather_df.withColumnRenamed('conds', 'condition')
elif '_conds' in weather_df.columns:
    weather_df = weather_df.withColumnRenamed('_conds', 'condition')

# Aggregate hourly → daily (this is a key BDA operation)
print("[INFO] Aggregating hourly weather → daily averages (groupBy + agg)...")

daily_weather = weather_df.groupBy("parsed_date").agg(
    F.round(F.avg("temperature"), 1).alias("avg_temp"),
    F.round(F.max("temperature"), 1).alias("max_temp"),
    F.round(F.min("temperature"), 1).alias("min_temp"),
    F.round(F.avg("humidity"), 1).alias("avg_humidity"),
    F.round(F.avg("visibility"), 1).alias("avg_visibility"),
    F.round(F.avg("wind_speed"), 1).alias("avg_wind_speed"),
    F.round(F.avg("pressure"), 1).alias("avg_pressure"),
    F.first("condition").alias("primary_condition"),
    F.count("*").alias("hourly_readings")
).filter(F.col("parsed_date").isNotNull())

daily_weather = daily_weather.withColumn("year", F.year("parsed_date")) \
    .withColumn("month", F.month("parsed_date"))

daily_weather_count = daily_weather.count()
print(f"[✓] Daily weather: {daily_weather_count} days aggregated from {weather_count} hourly records")

# ── 2c. Transform Traffic Data ──
print("\n[INFO] Transforming Traffic data...")

# Separate morning (timeSet=2) and evening (timeSet=3)
morning_traffic = traffic_df.filter(F.col("time_set") == 2) \
    .groupBy("street_name").agg(
        F.round(F.avg("avg_speed"), 1).alias("morning_speed"),
        F.round(F.avg("distance_m"), 1).alias("avg_distance"),
        F.sum("sample_size").alias("morning_samples"),
        F.first("frc_class").alias("frc_class"),
        F.first("speed_limit").alias("speed_limit")
    )

evening_traffic = traffic_df.filter(F.col("time_set") == 3) \
    .groupBy("street_name").agg(
        F.round(F.avg("avg_speed"), 1).alias("evening_speed"),
        F.sum("sample_size").alias("evening_samples")
    )

# Join morning + evening traffic
traffic_joined = morning_traffic.join(evening_traffic, "street_name", "outer")

# Calculate congestion ratio (evening/morning travel time ratio)
traffic_joined = traffic_joined.withColumn(
    "congestion_ratio",
    F.round(
        F.when(F.col("evening_speed") > 0,
               F.col("morning_speed") / F.col("evening_speed"))
         .otherwise(1.0), 2)
)

traffic_final_count = traffic_joined.count()
print(f"[✓] Traffic: {traffic_final_count} streets with morning/evening speeds")

# ============================================================
# STEP 3: DATA FUSION — Join AQI + Weather (Spark JOIN)
# ============================================================
print("\n" + "─" * 60)
print("STEP 3: DATA FUSION — Joining AQI + Weather (Spark JOIN)")
print("─" * 60)

# Inner join Air Quality and Daily Weather on date
joined_df = aqi_df.join(
    daily_weather,
    aqi_df["parsed_date"] == daily_weather["parsed_date"],
    "inner"
).select(
    aqi_df["parsed_date"].alias("date"),
    "pm25", "pm10", "o3", "no2", "so2", "co",
    "aqi_category", "season", "year", "month",
    "avg_temp", "max_temp", "min_temp",
    "avg_humidity", "avg_visibility", "avg_wind_speed",
    "avg_pressure", "primary_condition"
)

joined_count = joined_df.count()
print(f"[✓] Joined dataset: {joined_count} records (AQI ⋈ Weather on date)")

# Register as Spark SQL temp view for SQL queries
joined_df.createOrReplaceTempView("aqi_weather")
aqi_df.createOrReplaceTempView("air_quality")
daily_weather.createOrReplaceTempView("daily_weather")
traffic_joined.createOrReplaceTempView("traffic")

print("[✓] Registered Spark SQL temp views: aqi_weather, air_quality, daily_weather, traffic")

# ============================================================
# STEP 4: ANALYSIS — Statistics, Correlation, Spark SQL
# ============================================================
print("\n" + "─" * 60)
print("STEP 4: ANALYSIS — Statistics & Correlation")
print("─" * 60)

# ── 4a. KPI Summary ──
print("\n[INFO] Computing KPI summary statistics...")

kpi_data = {}

# AQI KPIs
aqi_kpis = aqi_df.agg(
    F.round(F.avg("pm25"), 1).alias("avg_pm25"),
    F.max("pm25").alias("max_pm25"),
    F.min("pm25").alias("min_pm25"),
    F.round(F.stddev("pm25"), 1).alias("std_pm25"),
    F.round(F.avg("pm10"), 1).alias("avg_pm10"),
    F.round(F.avg("o3"), 1).alias("avg_o3"),
    F.round(F.avg("no2"), 1).alias("avg_no2")
).collect()[0]

kpi_data['avg_pm25'] = float(aqi_kpis['avg_pm25'] or 0)
kpi_data['max_pm25'] = float(aqi_kpis['max_pm25'] or 0)
kpi_data['min_pm25'] = float(aqi_kpis['min_pm25'] or 0)
kpi_data['std_pm25'] = float(aqi_kpis['std_pm25'] or 0)
kpi_data['avg_pm10'] = float(aqi_kpis['avg_pm10'] or 0)
kpi_data['avg_o3'] = float(aqi_kpis['avg_o3'] or 0)
kpi_data['avg_no2'] = float(aqi_kpis['avg_no2'] or 0)
kpi_data['total_aqi_records'] = aqi_clean_count
kpi_data['total_weather_records'] = weather_count
kpi_data['total_traffic_segments'] = traffic_final_count
kpi_data['total_records_processed'] = aqi_count + weather_count + traffic_count

# Worst pollution day
worst_day = aqi_df.orderBy(F.desc("pm25")).select("date", "pm25").first()
if worst_day:
    kpi_data['worst_day'] = str(worst_day['date'])
    kpi_data['worst_day_pm25'] = float(worst_day['pm25'] or 0)

# Weather KPIs
weather_kpis = daily_weather.agg(
    F.round(F.avg("avg_temp"), 1).alias("avg_temp"),
    F.round(F.max("max_temp"), 1).alias("max_temp"),
    F.round(F.min("min_temp"), 1).alias("min_temp")
).collect()[0]

kpi_data['avg_temp'] = float(weather_kpis['avg_temp'] or 0)
kpi_data['max_temp'] = float(weather_kpis['max_temp'] or 0)
kpi_data['min_temp'] = float(weather_kpis['min_temp'] or 0)

# Traffic KPIs — Using Spark SQL
print("[INFO] Running Spark SQL query for traffic KPIs...")
most_congested = spark.sql("""
    SELECT street_name, morning_speed, evening_speed, congestion_ratio
    FROM traffic
    WHERE evening_speed > 0
    ORDER BY congestion_ratio DESC
    LIMIT 1
""").collect()

if most_congested:
    kpi_data['most_congested_road'] = most_congested[0]['street_name']
    kpi_data['most_congested_ratio'] = float(most_congested[0]['congestion_ratio'])

print(f"[✓] KPI summary computed")

# ── 4b. Monthly AQI Trends ──
print("\n[INFO] Computing monthly AQI trends (groupBy + agg)...")

monthly_trends = aqi_df.groupBy("year", "month").agg(
    F.round(F.avg("pm25"), 1).alias("avg_pm25"),
    F.round(F.avg("pm10"), 1).alias("avg_pm10"),
    F.round(F.avg("o3"), 1).alias("avg_o3"),
    F.round(F.avg("no2"), 1).alias("avg_no2"),
    F.round(F.avg("so2"), 1).alias("avg_so2"),
    F.round(F.avg("co"), 1).alias("avg_co"),
    F.count("*").alias("num_days")
).orderBy("year", "month")

monthly_trends_list = [row.asDict() for row in monthly_trends.collect()]
# Clean NaN values
for item in monthly_trends_list:
    for k, v in item.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            item[k] = 0
print(f"[✓] Monthly trends: {len(monthly_trends_list)} month records")

# ── 4c. Seasonal Comparison ──
print("\n[INFO] Computing seasonal statistics...")

seasonal_stats = aqi_df.groupBy("season").agg(
    F.round(F.avg("pm25"), 1).alias("avg_pm25"),
    F.round(F.avg("pm10"), 1).alias("avg_pm10"),
    F.round(F.avg("o3"), 1).alias("avg_o3"),
    F.round(F.avg("no2"), 1).alias("avg_no2"),
    F.round(F.max("pm25"), 1).alias("max_pm25"),
    F.count("*").alias("num_days")
).collect()

seasonal_data = {}
for row in seasonal_stats:
    d = row.asDict()
    season = d.pop('season')
    for k, v in d.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            d[k] = 0
    seasonal_data[season] = d
print(f"[✓] Seasonal stats computed for {len(seasonal_data)} seasons")

# ── 4d. AQI Category Distribution ──
print("\n[INFO] Computing AQI category distribution...")

aqi_categories = aqi_df.filter(F.col("aqi_category") != "Unknown") \
    .groupBy("aqi_category").agg(
        F.count("*").alias("count")
    ).collect()

total_cat = sum(row['count'] for row in aqi_categories)
aqi_cat_data = []
for row in aqi_categories:
    aqi_cat_data.append({
        'category': row['aqi_category'],
        'count': row['count'],
        'percentage': round(row['count'] / total_cat * 100, 1) if total_cat > 0 else 0
    })
aqi_cat_data.sort(key=lambda x: x['count'], reverse=True)
print(f"[✓] AQI categories: {len(aqi_cat_data)} categories")

# ── 4e. Weather Conditions Frequency ──
print("\n[INFO] Computing weather conditions frequency...")

weather_cond_freq = weather_df.filter(
    F.col("condition").isNotNull()
).groupBy("condition").agg(
    F.count("*").alias("count")
).orderBy(F.desc("count")).limit(15).collect()

weather_conditions = [{'condition': r['condition'], 'count': r['count']} for r in weather_cond_freq]
print(f"[✓] Weather conditions: {len(weather_conditions)} types")

# ── 4f. Monthly Weather Trends ──
print("\n[INFO] Computing monthly weather averages...")

monthly_weather = daily_weather.groupBy("year", "month").agg(
    F.round(F.avg("avg_temp"), 1).alias("avg_temp"),
    F.round(F.avg("avg_humidity"), 1).alias("avg_humidity"),
    F.round(F.avg("avg_visibility"), 1).alias("avg_visibility"),
    F.round(F.avg("avg_wind_speed"), 1).alias("avg_wind_speed")
).orderBy("year", "month")

monthly_weather_list = [row.asDict() for row in monthly_weather.collect()]
for item in monthly_weather_list:
    for k, v in item.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            item[k] = 0
print(f"[✓] Monthly weather: {len(monthly_weather_list)} records")

# ── 4g. Traffic Rankings ──
print("\n[INFO] Computing traffic congestion rankings (Spark SQL)...")

traffic_rankings_rows = spark.sql("""
    SELECT street_name, morning_speed, evening_speed,
           congestion_ratio, avg_distance, frc_class
    FROM traffic
    WHERE evening_speed > 0 AND morning_speed > 0
    ORDER BY congestion_ratio DESC
    LIMIT 30
""").collect()

traffic_rankings = []
for row in traffic_rankings_rows:
    d = row.asDict()
    for k, v in d.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            d[k] = 0
        elif isinstance(v, float):
            d[k] = round(v, 2)
    traffic_rankings.append(d)
print(f"[✓] Traffic rankings: top {len(traffic_rankings)} congested streets")

# ── 4h. Traffic Speed Distribution ──
traffic_speed_rows = spark.sql("""
    SELECT street_name, morning_speed, evening_speed
    FROM traffic
    WHERE evening_speed > 0 AND morning_speed > 0
    ORDER BY morning_speed DESC
""").collect()

traffic_scatter = []
for row in traffic_speed_rows:
    d = row.asDict()
    for k, v in d.items():
        if isinstance(v, float):
            d[k] = round(v, 2)
    traffic_scatter.append(d)

# ── 4i. Worst Pollution Days ──
print("\n[INFO] Finding worst pollution days...")

worst_days = aqi_df.filter(F.col("pm25").isNotNull()) \
    .orderBy(F.desc("pm25")).limit(20) \
    .select("date", "pm25", "pm10", "o3", "no2", "so2", "co", "season") \
    .collect()

worst_days_list = []
for row in worst_days:
    d = row.asDict()
    d['date'] = str(d['date'])
    for k, v in d.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            d[k] = 0
    worst_days_list.append(d)
print(f"[✓] Worst days: top {len(worst_days_list)}")

# ── 4j. Yearly Trends ──
print("\n[INFO] Computing yearly pollution trends...")

yearly_trends = aqi_df.groupBy("year").agg(
    F.round(F.avg("pm25"), 1).alias("avg_pm25"),
    F.round(F.max("pm25"), 0).alias("max_pm25"),
    F.round(F.min("pm25"), 0).alias("min_pm25"),
    F.round(F.avg("pm10"), 1).alias("avg_pm10"),
    F.count("*").alias("num_days")
).orderBy("year").collect()

yearly_data = []
for row in yearly_trends:
    d = row.asDict()
    for k, v in d.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            d[k] = 0
    yearly_data.append(d)

# ── 4k. Correlation Analysis ──
print("\n[INFO] Computing Pearson correlation matrix...")

# Using Spark SQL corr() function for pairwise correlations
corr_pairs = [
    ('pm25', 'avg_temp', 'PM2.5 vs Temperature'),
    ('pm25', 'avg_humidity', 'PM2.5 vs Humidity'),
    ('pm25', 'avg_wind_speed', 'PM2.5 vs Wind Speed'),
    ('pm25', 'avg_visibility', 'PM2.5 vs Visibility'),
    ('pm25', 'avg_pressure', 'PM2.5 vs Pressure'),
    ('pm10', 'avg_temp', 'PM10 vs Temperature'),
    ('pm10', 'avg_humidity', 'PM10 vs Humidity'),
    ('pm10', 'avg_visibility', 'PM10 vs Visibility'),
    ('o3', 'avg_temp', 'O3 vs Temperature'),
    ('no2', 'avg_temp', 'NO2 vs Temperature'),
    ('pm25', 'pm10', 'PM2.5 vs PM10'),
    ('pm25', 'no2', 'PM2.5 vs NO2'),
]

correlation_results = []
for col1, col2, label in corr_pairs:
    try:
        corr_val = joined_df.filter(
            F.col(col1).isNotNull() & F.col(col2).isNotNull()
        ).stat.corr(col1, col2)

        if corr_val is not None and not math.isnan(corr_val):
            correlation_results.append({
                'var1': col1,
                'var2': col2,
                'label': label,
                'correlation': round(corr_val, 4),
                'strength': (
                    'Strong' if abs(corr_val) > 0.7 else
                    'Moderate' if abs(corr_val) > 0.4 else
                    'Weak'
                ),
                'direction': 'Positive' if corr_val > 0 else 'Negative'
            })
    except Exception as e:
        print(f"    [WARN] Could not compute correlation for {label}: {e}")

correlation_results.sort(key=lambda x: abs(x['correlation']), reverse=True)
print(f"[✓] Correlation analysis: {len(correlation_results)} pairs computed")
for cr in correlation_results[:5]:
    print(f"    {cr['label']}: r = {cr['correlation']} ({cr['strength']} {cr['direction']})")

# ── 4l. Scatter Plot Data (PM2.5 vs Weather variables) ──
print("\n[INFO] Preparing scatter plot data...")

scatter_data = joined_df.filter(
    F.col("pm25").isNotNull() &
    F.col("avg_temp").isNotNull() &
    F.col("avg_humidity").isNotNull()
).select(
    "pm25", "pm10", "avg_temp", "avg_humidity",
    "avg_wind_speed", "avg_visibility", "season"
).collect()

scatter_list = []
for row in scatter_data:
    d = row.asDict()
    for k, v in d.items():
        if v is None or (isinstance(v, float) and math.isnan(v)):
            d[k] = 0
        elif isinstance(v, float):
            d[k] = round(v, 1)
    scatter_list.append(d)
print(f"[✓] Scatter data: {len(scatter_list)} data points")

# ============================================================
# STEP 5: MACHINE LEARNING — AQI Prediction Model
# ============================================================
print("\n" + "─" * 60)
print("STEP 5: MACHINE LEARNING — AQI Prediction (Spark MLlib)")
print("─" * 60)

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator

ml_results = {}

# Prepare ML dataset from joined AQI + Weather
ml_df = joined_df.filter(
    F.col("pm25").isNotNull() &
    F.col("avg_temp").isNotNull() &
    F.col("avg_humidity").isNotNull() &
    F.col("avg_wind_speed").isNotNull() &
    F.col("avg_visibility").isNotNull()
).select("pm25", "avg_temp", "avg_humidity", "avg_wind_speed", "avg_visibility")

ml_count = ml_df.count()
print(f"[INFO] ML dataset: {ml_count} samples")

if ml_count > 50:
    # Feature engineering using VectorAssembler
    feature_cols = ["avg_temp", "avg_humidity", "avg_wind_speed", "avg_visibility"]
    assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
    ml_assembled = assembler.transform(ml_df).select("features", F.col("pm25").alias("label"))

    # Split into train/test (80/20)
    train_data, test_data = ml_assembled.randomSplit([0.8, 0.2], seed=42)
    train_count = train_data.count()
    test_count = test_data.count()
    print(f"[INFO] Train: {train_count} samples, Test: {test_count} samples")

    evaluator_rmse = RegressionEvaluator(metricName="rmse")
    evaluator_r2 = RegressionEvaluator(metricName="r2")

    # ── Model 1: Linear Regression ──
    print("\n[INFO] Training Linear Regression model...")
    lr = LinearRegression(maxIter=100, regParam=0.3, elasticNetParam=0.8)
    lr_model = lr.fit(train_data)
    lr_predictions = lr_model.transform(test_data)

    lr_rmse = evaluator_rmse.evaluate(lr_predictions)
    lr_r2 = evaluator_r2.evaluate(lr_predictions)

    print(f"[✓] Linear Regression — RMSE: {lr_rmse:.2f}, R²: {lr_r2:.4f}")
    print(f"    Coefficients: {[round(float(c), 4) for c in lr_model.coefficients]}")
    print(f"    Intercept: {lr_model.intercept:.4f}")

    ml_results['linear_regression'] = {
        'rmse': round(lr_rmse, 2),
        'r2': round(lr_r2, 4),
        'coefficients': dict(zip(feature_cols, [round(float(c), 4) for c in lr_model.coefficients])),
        'intercept': round(float(lr_model.intercept), 4)
    }

    # ── Model 2: Random Forest Regressor ──
    print("\n[INFO] Training Random Forest model...")
    rf = RandomForestRegressor(numTrees=50, maxDepth=8, seed=42)
    rf_model = rf.fit(train_data)
    rf_predictions = rf_model.transform(test_data)

    rf_rmse = evaluator_rmse.evaluate(rf_predictions)
    rf_r2 = evaluator_r2.evaluate(rf_predictions)

    print(f"[✓] Random Forest — RMSE: {rf_rmse:.2f}, R²: {rf_r2:.4f}")

    # Feature importance
    feature_importance = dict(zip(
        feature_cols,
        [round(float(fi), 4) for fi in rf_model.featureImportances]
    ))
    print(f"    Feature Importance: {feature_importance}")

    ml_results['random_forest'] = {
        'rmse': round(rf_rmse, 2),
        'r2': round(rf_r2, 4),
        'num_trees': 50,
        'max_depth': 8,
        'feature_importance': feature_importance
    }

    # Get sample predictions for visualization
    pred_sample = rf_predictions.select("label", "prediction").limit(50).collect()
    ml_results['predictions'] = [
        {'actual': round(float(r['label']), 1), 'predicted': round(float(r['prediction']), 1)}
        for r in pred_sample
    ]
    ml_results['feature_columns'] = feature_cols
    ml_results['sample_count'] = ml_count
    ml_results['train_count'] = train_count
    ml_results['test_count'] = test_count

else:
    print("[WARN] Not enough data for ML model training")
    ml_results = {'error': 'Insufficient data for ML training'}

# ============================================================
# STEP 6: DATA QUALITY PROFILING
# ============================================================
print("\n" + "─" * 60)
print("STEP 6: DATA QUALITY — Profiling & Missing Value Analysis")
print("─" * 60)

data_quality = {
    'aqi': {
        'total_records': aqi_count,
        'clean_records': aqi_clean_count,
        'date_range': {
            'start': str(aqi_df.agg(F.min("parsed_date")).collect()[0][0]),
            'end': str(aqi_df.agg(F.max("parsed_date")).collect()[0][0])
        },
        'missing_values': {}
    },
    'weather': {
        'total_records': weather_count,
        'daily_aggregated': daily_weather_count,
        'missing_values': {}
    },
    'traffic': {
        'total_segments': len(segments),
        'total_time_records': traffic_count,
        'unique_streets': traffic_final_count
    }
}

# Count missing values per AQI column
for col in pollutants:
    missing = aqi_df.filter(F.col(col).isNull()).count()
    data_quality['aqi']['missing_values'][col] = missing

# Count missing weather values
for col in ['temperature', 'humidity', 'visibility', 'wind_speed']:
    if col in weather_df.columns:
        missing = weather_df.filter(F.col(col).isNull()).count()
        data_quality['weather']['missing_values'][col] = missing

print("[✓] Data quality profiling complete")
print(f"    AQI: {aqi_clean_count}/{aqi_count} clean records")
print(f"    Weather: aggregated {weather_count} hourly → {daily_weather_count} daily")
print(f"    Traffic: {traffic_final_count} unique streets from {len(segments)} segments")

# ============================================================
# STEP 7: LOAD — Export Processed Data as JavaScript File
# ============================================================
print("\n" + "─" * 60)
print("STEP 7: LOAD — Exporting Processed Data")
print("─" * 60)

# Assemble all data into one object
dashboard_data = {
    'generated_at': datetime.now().isoformat(),
    'pipeline': 'PySpark ETL + MLlib',
    'spark_version': spark.version,
    'kpi': kpi_data,
    'monthly_trends': monthly_trends_list,
    'seasonal_stats': seasonal_data,
    'aqi_categories': aqi_cat_data,
    'weather_conditions': weather_conditions,
    'monthly_weather': monthly_weather_list,
    'traffic_rankings': traffic_rankings,
    'traffic_scatter': traffic_scatter,
    'correlation_results': correlation_results,
    'scatter_data': scatter_list,
    'worst_days': worst_days_list,
    'yearly_trends': yearly_data,
    'ml_results': ml_results,
    'data_quality': data_quality
}

# Write as JavaScript file (loadable via <script> tag, no server needed)
output_path = os.path.join(OUTPUT_DIR, "dashboard_data.js")
with open(output_path, 'w', encoding='utf-8') as f:
    f.write("// Auto-generated by PySpark ETL Pipeline\n")
    f.write(f"// Generated at: {datetime.now().isoformat()}\n")
    f.write(f"// Spark version: {spark.version}\n")
    f.write("// DO NOT EDIT — Re-run main_pipeline.py to regenerate\n\n")
    f.write("window.DASHBOARD_DATA = ")
    json.dump(dashboard_data, f, indent=2, default=str)
    f.write(";\n")

file_size = os.path.getsize(output_path)
print(f"[✓] Exported: {output_path}")
print(f"    File size: {file_size / 1024:.1f} KB")

# Also write as plain JSON for reference
json_path = os.path.join(OUTPUT_DIR, "dashboard_data.json")
with open(json_path, 'w', encoding='utf-8') as f:
    json.dump(dashboard_data, f, indent=2, default=str)
print(f"[✓] Also exported: {json_path}")

# ============================================================
# DONE
# ============================================================
print("\n" + "=" * 60)
print("  PIPELINE COMPLETE ✓")
print("=" * 60)
print(f"""
  Summary:
  ├── Records processed:  {aqi_count + weather_count + traffic_count:,}
  ├── AQI records:        {aqi_clean_count:,}
  ├── Weather records:    {weather_count:,} hourly → {daily_weather_count:,} daily
  ├── Traffic segments:   {traffic_final_count:,} streets
  ├── Joined records:     {joined_count:,} (AQI ⋈ Weather)
  ├── Correlations:       {len(correlation_results)} pairs
  ├── ML models trained:  2 (LinearRegression, RandomForest)
  └── Output file:        processed_data/dashboard_data.js

  Next: Open web/index.html in your browser to view the dashboard!
""")

# Stop Spark session
spark.stop()
print("[✓] Spark session stopped.")

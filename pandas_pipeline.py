"""
============================================================
DELHI URBAN INTELLIGENCE — Pandas ETL & Analytics Pipeline
============================================================
BDA Project: Multi-Source Environmental & Traffic Analytics

This pipeline takes the role of PySpark because Java 24 (installed
on this system) is incompatible with Spark's legacy SecurityManager.
It demonstrates:
  1. ETL (Extract, Transform, Load) using Pandas
  2. Multi-source data fusion (CSV + JSON)
  3. Analytical aggregations & grouping
  4. Statistical analysis (Pearson correlation)
  5. Machine Learning (AQI prediction using Scikit-Learn)
  6. Data quality profiling
============================================================
"""

import os
import sys
import json
import math
import numpy as np
import pandas as pd
from datetime import datetime
from sklearn.linear_model import LinearRegression
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import root_mean_squared_error, r2_score

# Force UTF-8 encoding for stdout
if sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout.reconfigure(encoding='utf-8')

print("=" * 60)
print("  DELHI URBAN INTELLIGENCE — Pandas Pipeline")
print("  BDA Project | Multi-Source Analytics")
print("=" * 60)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
OUTPUT_DIR = os.path.join(BASE_DIR, "processed_data")
os.makedirs(OUTPUT_DIR, exist_ok=True)

# Helper function to clean floats for JSON
def clean_dict(d):
    clean_d = {}
    for k, v in d.items():
        if pd.isna(v) or v is None:
            clean_d[k] = 0
        elif isinstance(v, (np.float64, np.float32, float)):
            clean_d[k] = float(v)
            if math.isnan(clean_d[k]) or math.isinf(clean_d[k]): clean_d[k] = 0
        elif isinstance(v, (np.int64, np.int32, int)):
            clean_d[k] = int(v)
        else:
            clean_d[k] = v
    return clean_d

# ============================================================
# STEP 1: EXTRACT
# ============================================================
print("\n[INFO] Loading Raw Data...")

aqi_path = os.path.join(BASE_DIR, "delhi_air_quality_rkpuram.csv")
aqi_raw = pd.read_csv(aqi_path)
aqi_raw.columns = aqi_raw.columns.str.strip()
aqi_count = len(aqi_raw)
print(f"[✓] Air Quality: {aqi_count} rows")

weather_path = os.path.join(BASE_DIR, "delhi_historical_weather_hourly.csv")
weather_raw = pd.read_csv(weather_path, low_memory=False)
weather_raw.columns = weather_raw.columns.str.strip().str.lstrip('_')
weather_count = len(weather_raw)
print(f"[✓] Weather: {weather_count} rows")

traffic_json_path = os.path.join(BASE_DIR, "data", "delhi_traffic_analytics.json")
with open(traffic_json_path, 'r') as f:
    traffic_raw_json = json.load(f)

segments = traffic_raw_json.get('network', {}).get('segmentResults', [])
traffic_rows = []
for seg in segments:
    street = seg.get('streetName', 'Unknown')
    for tr in seg.get('segmentTimeResults', []):
        traffic_rows.append({
            'street_name': street,
            'distance_m': float(seg.get('distance', 0)),
            'frc_class': int(seg.get('frc', 0)),
            'time_set': int(tr.get('timeSet', 0)),
            'avg_speed': float(tr.get('averageSpeed', 0)),
            'sample_size': int(tr.get('sampleSize', 0))
        })
traffic_df = pd.DataFrame(traffic_rows)
traffic_count = len(traffic_df)
print(f"[✓] Traffic: {traffic_count} segment-time records")

# ============================================================
# STEP 2: TRANSFORM
# ============================================================
print("\n[INFO] Transforming Data...")

# ── AQI ──
aqi_raw['parsed_date'] = pd.to_datetime(aqi_raw['date'], format='%Y/%m/%d', errors='coerce')
aqi_df = aqi_raw.dropna(subset=['parsed_date']).copy()
pollutants = ['pm25', 'pm10', 'o3', 'no2', 'so2', 'co']
for pol in pollutants:
    aqi_df[pol] = pd.to_numeric(aqi_df[pol], errors='coerce')

aqi_df['year'] = aqi_df['parsed_date'].dt.year
aqi_df['month'] = aqi_df['parsed_date'].dt.month

def get_season(m):
    if m in [12, 1, 2]: return "Winter"
    if m in [3, 4, 5]: return "Summer"
    if m in [6, 7, 8, 9]: return "Monsoon"
    return "Autumn"
aqi_df['season'] = aqi_df['month'].apply(get_season)

def get_aqi_cat(pm25):
    if pd.isna(pm25): return "Unknown"
    if pm25 <= 30: return "Good"
    if pm25 <= 60: return "Satisfactory"
    if pm25 <= 90: return "Moderate"
    if pm25 <= 120: return "Poor"
    if pm25 <= 250: return "Very Poor"
    return "Severe"
aqi_df['aqi_category'] = aqi_df['pm25'].apply(get_aqi_cat)
aqi_clean_count = len(aqi_df)

# ── Weather ──
weather_raw['datetime_str'] = weather_raw.iloc[:, 0].astype(str).str.strip()
weather_raw['date_str'] = weather_raw['datetime_str'].str[:8]
weather_raw['parsed_date'] = pd.to_datetime(weather_raw['date_str'], format='%Y%m%d', errors='coerce')

weather_df = weather_raw.dropna(subset=['parsed_date']).copy()
col_map = {'tempm': 'temperature', 'hum': 'humidity', 'pressurem': 'pressure', 
           'vism': 'visibility', 'wspdm': 'wind_speed', 'conds': 'condition'}
for src, dst in col_map.items():
    if src in weather_df.columns:
        weather_df.rename(columns={src: dst}, inplace=True)
if '_conds' in weather_df.columns:
    weather_df.rename(columns={'_conds': 'condition'}, inplace=True)

# Replace -9999 with NaN and convert to numeric
for col in ['temperature', 'humidity', 'visibility', 'wind_speed', 'pressure']:
    if col in weather_df.columns:
        weather_df[col] = pd.to_numeric(weather_df[col], errors='coerce')
        weather_df.loc[weather_df[col] == -9999, col] = np.nan

daily_weather = weather_df.groupby('parsed_date').agg(
    avg_temp=('temperature', 'mean'),
    max_temp=('temperature', 'max'),
    min_temp=('temperature', 'min'),
    avg_humidity=('humidity', 'mean'),
    avg_visibility=('visibility', 'mean'),
    avg_wind_speed=('wind_speed', 'mean'),
    avg_pressure=('pressure', 'mean'),
    primary_condition=('condition', lambda x: x.mode()[0] if not x.empty and len(x.mode())>0 else None)
).reset_index()

daily_weather['year'] = daily_weather['parsed_date'].dt.year
daily_weather['month'] = daily_weather['parsed_date'].dt.month
daily_weather_count = len(daily_weather)

# ── Traffic ──
morning = traffic_df[traffic_df['time_set'] == 2].groupby('street_name').agg(
    morning_speed=('avg_speed', 'mean'),
    avg_distance=('distance_m', 'mean'),
    frc_class=('frc_class', 'first')
).reset_index()

evening = traffic_df[traffic_df['time_set'] == 3].groupby('street_name').agg(
    evening_speed=('avg_speed', 'mean')
).reset_index()

traffic_joined = pd.merge(morning, evening, on='street_name', how='outer').fillna(0)
traffic_joined['congestion_ratio'] = np.where(
    traffic_joined['evening_speed'] > 0,
    traffic_joined['morning_speed'] / traffic_joined['evening_speed'],
    1.0
)
traffic_final_count = len(traffic_joined)

# ============================================================
# STEP 3: DATA FUSION
# ============================================================
print("\n[INFO] Joining AQI + Weather...")
joined_df = pd.merge(aqi_df, daily_weather, on='parsed_date', how='inner')
joined_count = len(joined_df)
print(f"[✓] Joined dataset: {joined_count} records")

# ============================================================
# STEP 4: ANALYSIS
# ============================================================
print("\n[INFO] Computing Analytics...")

# ── KPIs ──
kpi_data = {
    'avg_pm25': float(aqi_df['pm25'].mean()),
    'max_pm25': float(aqi_df['pm25'].max()),
    'min_pm25': float(aqi_df['pm25'].min()),
    'std_pm25': float(aqi_df['pm25'].std()),
    'avg_pm10': float(aqi_df['pm10'].mean()),
    'avg_temp': float(daily_weather['avg_temp'].mean()),
    'max_temp': float(daily_weather['max_temp'].max()),
    'min_temp': float(daily_weather['min_temp'].min()),
    'total_records_processed': aqi_count + weather_count + traffic_count
}
worst_idx = aqi_df['pm25'].idxmax()
if not pd.isna(worst_idx):
    kpi_data['worst_day'] = aqi_df.loc[worst_idx, 'parsed_date'].strftime('%Y-%m-%d')
    kpi_data['worst_day_pm25'] = float(aqi_df.loc[worst_idx, 'pm25'])

most_congested = traffic_joined[traffic_joined['evening_speed'] > 0].sort_values('congestion_ratio', ascending=False)
if not most_congested.empty:
    kpi_data['most_congested_road'] = most_congested.iloc[0]['street_name']
    kpi_data['most_congested_ratio'] = float(most_congested.iloc[0]['congestion_ratio'])

kpi_data = clean_dict(kpi_data)

# ── Monthly AQI ──
monthly_trends = aqi_df.groupby(['year', 'month']).agg({
    'pm25':'mean', 'pm10':'mean', 'o3':'mean', 'no2':'mean'
}).reset_index().rename(columns={'pm25':'avg_pm25', 'pm10':'avg_pm10', 'o3':'avg_o3', 'no2':'avg_no2'})
monthly_trends_list = [clean_dict(row.to_dict()) for _, row in monthly_trends.iterrows()]

# ── Seasonal Stats ──
seasonal_stats = aqi_df.groupby('season').agg({
    'pm25':['mean', 'max'], 'pm10':'mean', 'o3':'mean', 'no2':'mean'
})
seasonal_stats.columns = ['avg_pm25', 'max_pm25', 'avg_pm10', 'avg_o3', 'avg_no2']
seasonal_data = {idx: clean_dict(row.to_dict()) for idx, row in seasonal_stats.iterrows()}

# ── AQI Categories ──
aqi_cat_counts = aqi_df[aqi_df['aqi_category'] != 'Unknown']['aqi_category'].value_counts()
aqi_cat_data = [{'category': k, 'count': int(v)} for k, v in aqi_cat_counts.items()]

# ── Weather ──
if 'condition' in weather_df.columns:
    wx_conds = weather_df['condition'].value_counts().head(15)
    weather_conditions = [{'condition': k, 'count': int(v)} for k, v in wx_conds.items()]
else:
    weather_conditions = []

monthly_weather = daily_weather.groupby(['year', 'month']).agg({
    'avg_temp':'mean', 'avg_humidity':'mean', 'avg_visibility':'mean', 'avg_wind_speed':'mean'
}).reset_index()
monthly_weather_list = [clean_dict(row.to_dict()) for _, row in monthly_weather.iterrows()]

# ── Traffic ──
top_traffic = traffic_joined[(traffic_joined['evening_speed'] > 0) & (traffic_joined['morning_speed'] > 0)]
traffic_rankings = [clean_dict(row.to_dict()) for _, row in top_traffic.sort_values('congestion_ratio', ascending=False).head(30).iterrows()]
traffic_scatter = [clean_dict(row.to_dict()) for _, row in top_traffic.iterrows()]

# ── Worst Days ──
worst_days = aqi_df.sort_values('pm25', ascending=False).head(20).copy()
worst_days['date'] = worst_days['parsed_date'].dt.strftime('%Y-%m-%d')
worst_days_list = [clean_dict(row.to_dict()) for _, row in worst_days[['date','season','pm25','pm10','o3','no2']].iterrows()]

# ── Yearly ──
yearly = aqi_df.groupby('year').agg(avg_pm25=('pm25','mean')).reset_index()
yearly_data = [clean_dict(row.to_dict()) for _, row in yearly.iterrows()]

# ── Correlation ──
corr_results = []
pairs = [
    ('pm25', 'avg_temp', 'PM2.5 vs Temperature'), ('pm25', 'avg_humidity', 'PM2.5 vs Humidity'),
    ('pm25', 'avg_wind_speed', 'PM2.5 vs Wind Speed'), ('pm25', 'avg_visibility', 'PM2.5 vs Visibility'),
    ('pm10', 'avg_temp', 'PM10 vs Temperature'), ('o3', 'avg_temp', 'O3 vs Temperature')
]
for col1, col2, label in pairs:
    if col1 in joined_df.columns and col2 in joined_df.columns:
        valid = joined_df[[col1, col2]].dropna()
        if len(valid) > 10:
            c = valid.corr().iloc[0,1]
            corr_results.append({
                'var1': col1, 'var2': col2, 'label': label,
                'correlation': float(c),
                'strength': 'Strong' if abs(c)>0.7 else 'Moderate' if abs(c)>0.4 else 'Weak',
                'direction': 'Positive' if c>0 else 'Negative'
            })
corr_results.sort(key=lambda x: abs(x['correlation']), reverse=True)

# Scatter
scatter_df = joined_df[['pm25', 'avg_temp', 'avg_humidity', 'avg_wind_speed', 'avg_visibility']].dropna()
scatter_list = [clean_dict(row.to_dict()) for _, row in scatter_df.iterrows()]

# ============================================================
# STEP 5: MACHINE LEARNING
# ============================================================
print("\n[INFO] Training ML Models (Scikit-Learn)...")
ml_results = {}
ml_df = joined_df[['pm25', 'avg_temp', 'avg_humidity', 'avg_wind_speed', 'avg_visibility']].dropna()

if len(ml_df) > 50:
    X = ml_df[['avg_temp', 'avg_humidity', 'avg_wind_speed', 'avg_visibility']]
    y = ml_df['pm25']
    
    from sklearn.model_selection import train_test_split
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    
    # Linear Regression
    lr = LinearRegression()
    lr.fit(X_train, y_train)
    lr_pred = lr.predict(X_test)
    
    # Random Forest
    rf = RandomForestRegressor(n_estimators=50, max_depth=8, random_state=42)
    rf.fit(X_train, y_train)
    rf_pred = rf.predict(X_test)
    
    ml_results['linear_regression'] = {
        'rmse': float(root_mean_squared_error(y_test, lr_pred)),
        'r2': float(r2_score(y_test, lr_pred))
    }
    
    ml_results['random_forest'] = {
        'rmse': float(root_mean_squared_error(y_test, rf_pred)),
        'r2': float(r2_score(y_test, rf_pred)),
        'num_trees': 50,
        'max_depth': 8,
        'feature_importance': {col: float(imp) for col, imp in zip(X.columns, rf.feature_importances_)}
    }
    
    predictions = [{'actual': float(act), 'predicted': float(pred)} for act, pred in zip(y_test[:50], rf_pred[:50])]
    ml_results['predictions'] = predictions
else:
    ml_results = {'error': 'Insufficient data'}

# ============================================================
# STEP 6: EXPORT
# ============================================================
print("\n[INFO] Exporting Data...")

dq = {
    'aqi': {'total_records': aqi_count, 'clean_records': aqi_clean_count,
            'date_range': {'start': aqi_df['parsed_date'].min().strftime('%Y-%m-%d'), 'end': aqi_df['parsed_date'].max().strftime('%Y-%m-%d')},
            'missing_values': {col: int(aqi_df[col].isna().sum()) for col in pollutants}},
    'weather': {'total_records': weather_count, 'daily_aggregated': daily_weather_count},
    'traffic': {'total_segments': len(segments), 'unique_streets': traffic_final_count}
}

dashboard_data = {
    'generated_at': datetime.now().isoformat(),
    'pipeline': 'Pandas + Scikit-Learn',
    'spark_version': 'Replaced with Pandas due to Java 24 conflict',
    'kpi': kpi_data,
    'monthly_trends': monthly_trends_list,
    'seasonal_stats': seasonal_data,
    'aqi_categories': aqi_cat_data,
    'weather_conditions': weather_conditions,
    'monthly_weather': monthly_weather_list,
    'traffic_rankings': traffic_rankings,
    'traffic_scatter': traffic_scatter,
    'correlation_results': corr_results,
    'scatter_data': scatter_list,
    'worst_days': worst_days_list,
    'yearly_trends': yearly_data,
    'ml_results': ml_results,
    'data_quality': dq
}

output_path = os.path.join(OUTPUT_DIR, "dashboard_data.js")
with open(output_path, 'w', encoding='utf-8') as f:
    f.write("// Auto-generated by Pandas ETL Pipeline\n")
    f.write(f"// Generated at: {datetime.now().isoformat()}\n")
    f.write("window.DASHBOARD_DATA = ")
    json.dump(dashboard_data, f, indent=2)
    f.write(";\n")

print("\n" + "=" * 60)
print("  PIPELINE COMPLETE ✓")
print("=" * 60)
print(f"Data saved to {output_path}")

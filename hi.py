import json
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns

def process_traffic_data(json_filepath):
    """Phase 1: Ingest and flatten the nested JSON Big Data."""
    print("Ingesting traffic.json...")
    with open(json_filepath, 'r') as f:
        data = json.load(f)
        
    flat_data = []
    # Locate segment results under the network key
    segment_results = data.get('network', {}).get('segmentResults', [])
    for segment in segment_results:
        street = segment.get('streetName', 'Unknown')
        dist = segment.get('distance', 0)
        
        m_speed, m_ratio, e_speed, e_ratio = np.nan, np.nan, np.nan, np.nan
        
        for time_res in segment.get('segmentTimeResults', []):
            if time_res.get('timeSet') == 2: # Morning (9-10 AM)
                m_speed = time_res.get('averageSpeed')
                m_ratio = time_res.get('travelTimeRatio')
            elif time_res.get('timeSet') == 3: # Evening (7-8 PM)
                e_speed = time_res.get('averageSpeed')
                e_ratio = time_res.get('travelTimeRatio')
                
        flat_data.append({
            'Street_Name': street,
            'Distance_m': dist,
            'Morning_Speed_kmh': m_speed,
            'Evening_Speed_kmh': e_speed,
            'Morning_Congestion_Ratio': m_ratio,
            'Evening_Congestion_Ratio': e_ratio
        })

    df = pd.DataFrame(flat_data)
    # Aggregate by street to handle multiple small road segments cleanly
    street_df = df.groupby('Street_Name').mean().reset_index()
    return street_df

def process_aqi_data(csv_filepath):
    """Phase 2: Ingest, clean, and filter the AQI CSV."""
    print("Ingesting AQI CSV...")
    aqi_df = pd.read_csv(csv_filepath)
    aqi_df.columns = aqi_df.columns.str.strip()
    
    # Parse dates and handle missing values
    aqi_df['date'] = pd.to_datetime(aqi_df['date'], format='mixed', errors='coerce')
    cols_to_convert = ['pm25', 'pm10', 'no2']
    
    for col in cols_to_convert:
        if col in aqi_df.columns:
            aqi_df[col] = pd.to_numeric(aqi_df[col].astype(str).str.strip(), errors='coerce')
            
    # Filter for August 2024 to perfectly match the TomTom traffic batch
    mask = (aqi_df['date'] >= '2024-08-01') & (aqi_df['date'] <= '2024-08-31')
    aqi_aug = aqi_df[mask].copy().sort_values('date')
    
    # Linear interpolation for any offline sensor gaps
    aqi_aug[cols_to_convert] = aqi_aug[cols_to_convert].interpolate(method='linear')
    return aqi_aug

def statistical_analysis(traffic_df, aqi_df):
    """Phase 3: BDA Statistical Correlation & Output"""
    print("Running Statistical Analysis...")
    
    # 1. Descriptive Stats for the Month
    avg_pm25 = aqi_df['pm25'].mean()
    avg_no2 = aqi_df['no2'].mean()
    worst_street = traffic_df.loc[traffic_df['Evening_Congestion_Ratio'].idxmax()]
    
    print("-" * 30)
    print(f"DELHI BDA PROJECT SUMMARY (Aug 2024)")
    print(f"Average PM2.5: {avg_pm25:.2f} (Safe limit is 60)")
    print(f"Average NO2: {avg_no2:.2f}")
    print(f"Most Congested Street: {worst_street['Street_Name']} (Ratio: {worst_street['Evening_Congestion_Ratio']:.2f}x delay)")
    print("-" * 30)

    # 2. Scatter Plot: Traffic Speed vs Congestion
    plt.figure(figsize=(10, 6))
    sns.scatterplot(
        data=traffic_df, 
        x='Evening_Speed_kmh', 
        y='Evening_Congestion_Ratio',
        s=100, color='crimson'
    )
    plt.title('Diagnostic Analytics: Traffic Speed vs. Congestion Ratio (Evening)')
    plt.xlabel('Average Evening Speed (km/h)')
    plt.ylabel('Congestion Ratio (Higher = Worse Delay)')
    plt.grid(True, linestyle='--', alpha=0.6)
    plt.tight_layout()
    plt.savefig('traffic_diagnostic_plot.png')
    print("Saved 'traffic_diagnostic_plot.png'")

    # 3. Top Congested Streets (Evening)
    top_congested = traffic_df.nlargest(15, 'Evening_Congestion_Ratio').copy()
    plt.figure(figsize=(11, 7))
    sns.barplot(
        data=top_congested,
        x='Evening_Congestion_Ratio',
        y='Street_Name',
        color='tomato'
    )
    plt.title('Top 15 Streets by Evening Congestion Ratio')
    plt.xlabel('Evening Congestion Ratio')
    plt.ylabel('Street Name')
    plt.tight_layout()
    plt.savefig('top_congested_streets.png')
    print("Saved 'top_congested_streets.png'")

    # 4. Morning vs Evening Speed Distribution
    speed_long = traffic_df[['Morning_Speed_kmh', 'Evening_Speed_kmh']].melt(
        var_name='Time_Period',
        value_name='Speed_kmh'
    )
    speed_long['Time_Period'] = speed_long['Time_Period'].str.replace('_Speed_kmh', '', regex=False)

    plt.figure(figsize=(8, 6))
    sns.boxplot(data=speed_long, x='Time_Period', y='Speed_kmh', color='skyblue')
    plt.title('Morning vs Evening Speed Distribution')
    plt.xlabel('Time Period')
    plt.ylabel('Speed (km/h)')
    plt.tight_layout()
    plt.savefig('speed_distribution_boxplot.png')
    print("Saved 'speed_distribution_boxplot.png'")

    # 5. Evening Congestion Distribution
    plt.figure(figsize=(10, 6))
    sns.histplot(traffic_df['Evening_Congestion_Ratio'].dropna(), bins=25, kde=True, color='purple')
    plt.title('Distribution of Evening Congestion Ratio')
    plt.xlabel('Evening Congestion Ratio')
    plt.ylabel('Number of Streets')
    plt.tight_layout()
    plt.savefig('evening_congestion_histogram.png')
    print("Saved 'evening_congestion_histogram.png'")

    # 6. Traffic metrics correlation heatmap
    heatmap_cols = [
        'Distance_m',
        'Morning_Speed_kmh',
        'Evening_Speed_kmh',
        'Morning_Congestion_Ratio',
        'Evening_Congestion_Ratio'
    ]
    corr_matrix = traffic_df[heatmap_cols].corr(numeric_only=True)

    plt.figure(figsize=(9, 7))
    sns.heatmap(
        corr_matrix,
        annot=True,
        fmt='.2f',
        cmap='YlOrRd',
        linewidths=0.5,
        square=True,
        cbar_kws={'shrink': 0.8}
    )
    plt.title('Traffic Metrics Correlation Heatmap')
    plt.tight_layout()
    plt.savefig('traffic_correlation_heatmap.png')
    print("Saved 'traffic_correlation_heatmap.png'")

    # 7. Export Final Master Tables
    traffic_df.to_csv('master_traffic_table.csv', index=False)
    aqi_df.to_csv('master_aqi_table.csv', index=False)
    print("Exported master CSV files for your project submission.")

if __name__ == "__main__":
    # Define file paths
    TRAFFIC_FILE = 'data/delhi_traffic_analytics.json'
    AQI_FILE = 'data/delhi_air_quality_rkpuram.csv'
    
    try:
        # Run Pipeline
        traffic_data = process_traffic_data(TRAFFIC_FILE)
        aqi_data = process_aqi_data(AQI_FILE)
        statistical_analysis(traffic_data, aqi_data)
        print("Pipeline execution completed successfully.")
    except FileNotFoundError as e:
        print(f"Error: Could not find the file. {e}")
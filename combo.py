# =============================================================================
#  CONFIGURATION — edit these before running
# =============================================================================

FILE_AQI     = "delhi_air_quality_rkpuram.csv"
FILE_WEATHER = "delhi_historical_weather_hourly.csv"
FILE_TRAFFIC = "master_traffic_table.csv"

OUTPUT_FILE  = "dashboard.png"   # set to None to skip saving
SHOW_PLOT    = True
FIG_W, FIG_H = 18, 12
DPI          = 150
BG           = "#0e1117"

# =============================================================================
#  SCRIPT
# =============================================================================

import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

# ── Load & clean Data 1 (AQI) ────────────────────────────────────────────────
df1 = pd.read_csv(FILE_AQI, skipinitialspace=True)
df1.columns = df1.columns.str.strip().str.lower()          # strip spaces, lowercase
df1["date"] = pd.to_datetime(df1["date"], infer_datetime_format=True)
df1 = df1.sort_values("date")

print("AQI columns   :", list(df1.columns))
print("AQI shape     :", df1.shape)
print(df1.head(2))

# ── Load & clean Data 2 (Weather) ────────────────────────────────────────────
df2 = pd.read_csv(FILE_WEATHER, skipinitialspace=True)
df2.columns = df2.columns.str.strip()
df2["datetime_utc"] = pd.to_datetime(df2["datetime_utc"].str.strip(),
                                      format="%Y%m%d-%H:%M", errors="coerce")
for col in ["_tempm", "_hum", "_vism", "_pressurem", "_wspdm"]:
    df2[col] = pd.to_numeric(df2[col], errors="coerce")
    df2[col] = df2[col].replace(-9999, pd.NA)
df2 = df2.dropna(subset=["datetime_utc"]).sort_values("datetime_utc")

print("\nWeather columns:", list(df2.columns))
print("Weather shape  :", df2.shape)

# ── Load & clean Data 3 (Traffic) ────────────────────────────────────────────
df3 = pd.read_csv(FILE_TRAFFIC, skipinitialspace=True)
df3.columns = df3.columns.str.strip()
df3 = df3.reset_index().rename(columns={"index": "street_idx"})

print("\nTraffic columns:", list(df3.columns))
print("Traffic shape  :", df3.shape)

# ── Plot ──────────────────────────────────────────────────────────────────────
plt.style.use("dark_background")
C1 = ["#ff6b6b", "#ffa94d", "#69db7c", "#74c0fc", "#da77f2", "#f783ac"]

fig = plt.figure(figsize=(FIG_W, FIG_H), facecolor=BG)
fig.suptitle("Multi-Source Environmental & Traffic Dashboard",
             fontsize=17, fontweight="bold", color="white", y=0.98)

def style_ax(ax):
    ax.set_facecolor(BG)
    ax.tick_params(colors="#aaaaaa")
    ax.grid(axis="y", color="#222222", linewidth=0.7)
    for sp in ax.spines.values():
        sp.set_edgecolor("#333333")

# Subplot 1 — AQI
ax1 = fig.add_subplot(2, 1, 1)
style_ax(ax1)
for col, lbl, clr in zip(["pm25","pm10","o3","no2","so2","co"],
                          ["PM2.5","PM10","O₃","NO₂","SO₂","CO"], C1):
    ax1.plot(df1["date"], df1[col], marker="o", linewidth=2, markersize=5,
             label=lbl, color=clr)
ax1.set_title("Air Quality Pollutants", color="white", fontsize=13, pad=10)
ax1.set_ylabel("Concentration (µg/m³ or ppm)", color="#aaaaaa")
ax1.xaxis.set_major_formatter(mdates.DateFormatter("%b %d"))
ax1.xaxis.set_major_locator(mdates.DayLocator(interval=1))
ax1.legend(loc="upper right", framealpha=0.2, labelcolor="white", fontsize=9)

# Subplot 2 — Weather
ax2 = fig.add_subplot(2, 2, 3)
style_ax(ax2)
ax2.plot(df2["datetime_utc"], df2["_tempm"],  color="#ff6b6b", linewidth=2,
         marker="o", markersize=4, label="Temp (°C)")
ax2.plot(df2["datetime_utc"], df2["_hum"],    color="#74c0fc", linewidth=2,
         marker="s", markersize=4, label="Humidity (%)")
ax2r = ax2.twinx()
ax2r.plot(df2["datetime_utc"], df2["_vism"],  color="#ffd43b", linewidth=1.5,
          linestyle="--", marker="^", markersize=4, label="Visibility (km)")
ax2r.set_ylabel("Visibility (km)", color="#ffd43b", fontsize=9)
ax2r.tick_params(colors="#ffd43b")
ax2r.spines["right"].set_edgecolor("#333333")
ax2.set_title("Weather Conditions", color="white", fontsize=12, pad=8)
ax2.set_ylabel("Temp / Humidity", color="#aaaaaa")
ax2.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
ax2.tick_params(colors="#aaaaaa", axis="x", rotation=30)
ax2.tick_params(colors="#aaaaaa", axis="y")
l1, lb1 = ax2.get_legend_handles_labels()
l2, lb2 = ax2r.get_legend_handles_labels()
ax2.legend(l1+l2, lb1+lb2, loc="lower left", framealpha=0.2,
           labelcolor="white", fontsize=8)

# Subplot 3 — Traffic
ax3 = fig.add_subplot(2, 2, 4)
style_ax(ax3)
x = df3["street_idx"]
ax3.plot(x, df3["Morning_Speed_kmh"], color="#69db7c", linewidth=2,
         marker="o", markersize=5, label="Morning Speed")
ax3.plot(x, df3["Evening_Speed_kmh"], color="#ff6b6b", linewidth=2,
         marker="s", markersize=5, label="Evening Speed")
ax3r = ax3.twinx()
ax3r.bar(x, df3["Evening_Congestion_Ratio"], alpha=0.2,
         color="#da77f2", label="Eve. Congestion Ratio")
ax3r.set_ylabel("Congestion Ratio", color="#da77f2", fontsize=9)
ax3r.tick_params(colors="#da77f2")
ax3r.spines["right"].set_edgecolor("#333333")
ax3r.set_ylim(0, 2.5)
ax3.set_title("Traffic Speed & Congestion", color="white", fontsize=12, pad=8)
ax3.set_ylabel("Speed (km/h)", color="#aaaaaa")
ax3.set_xticks(x)
ax3.set_xticklabels(df3["Street_Name"], rotation=45, ha="right",
                    fontsize=7, color="#aaaaaa")
l3, lb3 = ax3.get_legend_handles_labels()
l4, lb4 = ax3r.get_legend_handles_labels()
ax3.legend(l3+l4, lb3+lb4, loc="upper right", framealpha=0.2,
           labelcolor="white", fontsize=8)

plt.tight_layout(rect=[0, 0, 1, 0.96])

if OUTPUT_FILE:
    plt.savefig(OUTPUT_FILE, dpi=DPI, bbox_inches="tight", facecolor=BG)
    print(f"\nSaved: {OUTPUT_FILE}")

if SHOW_PLOT:
    plt.show()
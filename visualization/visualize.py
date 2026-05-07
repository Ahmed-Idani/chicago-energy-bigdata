#!/usr/bin/env python3
"""
Generate 6 charts from Chicago Energy Benchmarking data.
Output: visualization/output/*.png
Usage : python3 visualize.py
"""
import os
import warnings
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

warnings.filterwarnings("ignore")

plt.rcParams.update({"figure.dpi": 150, "font.size": 11,
                     "axes.titlesize": 13, "axes.titleweight": "bold",
                     "figure.facecolor": "white"})

CSV     = "/root/Chicago_Energy_Benchmarking.csv"
OUT_DIR = "/root/visualization/output"
os.makedirs(OUT_DIR, exist_ok=True)

df = pd.read_csv(CSV, low_memory=False)
df = df[df["Reporting Status"].isin(["Submitted", "Submitted Data"])].copy()

NUMERIC = [
    "Site EUI (kBtu/sq ft)", "Source EUI (kBtu/sq ft)",
    "Total GHG Emissions (Metric Tons CO2e)", "GHG Intensity (kg CO2e/sq ft)",
    "ENERGY STAR Score", "Electricity Use (kBtu)", "Natural Gas Use (kBtu)",
    "Gross Floor Area - Buildings (sq ft)", "Year Built",
]
for c in NUMERIC:
    if c in df.columns:
        df[c] = pd.to_numeric(df[c].astype(str).str.replace(",", "", regex=False), errors="coerce")

df["Community Area"] = df["Community Area"].str.upper().str.strip()
df_eui = df[(df["Site EUI (kBtu/sq ft)"] > 0) & (df["Site EUI (kBtu/sq ft)"] < 1000)].copy()

print(f"{len(df):,} rows ready\n")

# 1. Bar chart — average site EUI by property type
stats = (df_eui.groupby("Primary Property Type")["Site EUI (kBtu/sq ft)"]
               .agg(["mean", "count"]).reset_index()
               .rename(columns={"mean": "eui", "count": "n"})
               .query("n >= 30").sort_values("eui").tail(15))

fig, ax = plt.subplots(figsize=(12, 7))
bars = ax.barh(stats["Primary Property Type"], stats["eui"],
               color=sns.color_palette("YlOrRd", len(stats)), edgecolor="white")
for b, v, n in zip(bars, stats["eui"], stats["n"]):
    ax.text(b.get_width() + 1, b.get_y() + b.get_height() / 2,
            f"{v:.1f}  (n={n})", va="center", ha="left", fontsize=9)
ax.axvline(95.7, color="navy", linestyle="--", linewidth=1.5, label="Dataset average: 95.7")
ax.set_xlabel("Average Site EUI (kBtu/sq ft)")
ax.set_title("Average Energy Intensity by Property Type — Chicago 2014-2023")
ax.legend(); ax.grid(axis="x", alpha=0.3); sns.despine()
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/01_eui_by_type.png", bbox_inches="tight"); plt.close()
print("  01_eui_by_type.png")

# 2. Heatmap — EUI by community area × year
top_areas = (df_eui.groupby("Community Area")["Site EUI (kBtu/sq ft)"]
                   .count().nlargest(15).index.tolist())
pivot = (df_eui[df_eui["Community Area"].isin(top_areas) & df_eui["Data Year"].between(2018, 2023)]
         .groupby(["Community Area", "Data Year"])["Site EUI (kBtu/sq ft)"]
         .mean().unstack("Data Year").fillna(0))

fig, ax = plt.subplots(figsize=(12, 8))
sns.heatmap(pivot, annot=True, fmt=".0f", cmap="YlOrRd", linewidths=0.5,
            linecolor="white", cbar_kws={"label": "Site EUI (kBtu/sq ft)"}, ax=ax)
ax.set_title("Average Site EUI by Community Area and Year (2018-2023)")
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/02_heatmap_eui.png", bbox_inches="tight"); plt.close()
print("  02_heatmap_eui.png")

# 3. Scatter — Energy Star score vs GHG emissions
df_sc = df[df["ENERGY STAR Score"].notna() &
           df["Total GHG Emissions (Metric Tons CO2e)"].notna() &
           (df["Total GHG Emissions (Metric Tons CO2e)"] < 100000) &
           df["Primary Property Type"].notna()].copy()
top5 = df_sc["Primary Property Type"].value_counts().head(5).index
df_sc = df_sc[df_sc["Primary Property Type"].isin(top5)]

fig, ax = plt.subplots(figsize=(12, 7))
for i, pt in enumerate(top5):
    sub = df_sc[df_sc["Primary Property Type"] == pt]
    ax.scatter(sub["ENERGY STAR Score"], sub["Total GHG Emissions (Metric Tons CO2e)"],
               alpha=0.3, s=15, color=sns.color_palette("tab10")[i],
               label=f"{pt} (n={len(sub):,})")

x = df_sc["ENERGY STAR Score"].values
y = df_sc["Total GHG Emissions (Metric Tons CO2e)"].values
mask = ~(np.isnan(x) | np.isnan(y))
ax.plot(np.linspace(1, 100, 100), np.poly1d(np.polyfit(x[mask], y[mask], 1))(np.linspace(1, 100, 100)),
        "r--", linewidth=2, label="Trend")

ax.set_xlabel("ENERGY STAR Score (100 = best)"); ax.set_ylabel("GHG Emissions (tCO2e)")
ax.set_title("ENERGY STAR Score vs GHG Emissions")
ax.legend(fontsize=9, markerscale=2); ax.grid(alpha=0.3); sns.despine()
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/03_scatter_star_ghg.png", bbox_inches="tight"); plt.close()
print("  03_scatter_star_ghg.png")

# 4. Pie + bar — reporting status distribution
df_all = pd.read_csv(CSV, low_memory=False)
sc = df_all["Reporting Status"].value_counts()

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))
colors = ["#2196F3", "#64B5F6", "#F44336", "#FF9800", "#9E9E9E"]
ax1.pie(sc.values, labels=sc.index, autopct="%1.1f%%",
        colors=colors[:len(sc)], startangle=90,
        wedgeprops={"linewidth": 2, "edgecolor": "white"})
ax1.set_title("Reporting Status Distribution (28,329 buildings)")
bars = ax2.bar(sc.index, sc.values, color=colors[:len(sc)], edgecolor="white")
for b, v in zip(bars, sc.values):
    ax2.text(b.get_x() + b.get_width() / 2, b.get_height() + 80,
             f"{v:,}", ha="center", fontsize=9)
ax2.set_ylabel("Number of buildings"); ax2.tick_params(axis="x", rotation=30)
ax2.grid(axis="y", alpha=0.3); sns.despine(ax=ax2)
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/04_reporting_status.png", bbox_inches="tight"); plt.close()
print("  04_reporting_status.png")

# 5. Line chart — consumption trend over time
evo = (df_eui.groupby("Data Year")
             .agg(mean=("Site EUI (kBtu/sq ft)", "mean"),
                  median=("Site EUI (kBtu/sq ft)", "median"),
                  n=("Site EUI (kBtu/sq ft)", "count"))
             .reset_index().sort_values("Data Year"))

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12, 8), sharex=True)
ax1.plot(evo["Data Year"], evo["mean"],   "o-", color="#2196F3", lw=2.5, ms=8, label="Mean")
ax1.plot(evo["Data Year"], evo["median"], "s--", color="#F44336", lw=2, ms=6, label="Median")
ax1.fill_between(evo["Data Year"], evo["mean"], evo["median"], alpha=0.1, color="#2196F3")
ax1.set_ylabel("Site EUI (kBtu/sq ft)"); ax1.legend(); ax1.grid(alpha=0.3); ax1.set_ylim(bottom=0)
ax1.set_title("Energy Consumption Trend — Chicago 2014-2023"); sns.despine(ax=ax1)
ax2.bar(evo["Data Year"], evo["n"], color="#64B5F6", edgecolor="white", alpha=0.8)
for _, r in evo.iterrows():
    ax2.text(r["Data Year"], r["n"] + 30, f"{r['n']:,}", ha="center", fontsize=8)
ax2.set_ylabel("Buildings reported"); ax2.set_xlabel("Year")
ax2.grid(axis="y", alpha=0.3); sns.despine(ax=ax2)
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/05_trend.png", bbox_inches="tight"); plt.close()
print("  05_trend.png")

# 6. Box plot — site EUI distribution by property type
top8  = df_eui["Primary Property Type"].value_counts().head(8).index.tolist()
df_bx = df_eui[df_eui["Primary Property Type"].isin(top8)]
order = (df_bx.groupby("Primary Property Type")["Site EUI (kBtu/sq ft)"]
              .median().sort_values(ascending=False).index.tolist())

fig, ax = plt.subplots(figsize=(14, 7))
sns.boxplot(data=df_bx, x="Primary Property Type", y="Site EUI (kBtu/sq ft)",
            order=order, palette="Blues", showfliers=False, ax=ax)
ax.axhline(df_eui["Site EUI (kBtu/sq ft)"].mean(), color="red", linestyle="--", lw=1.5,
           label=f"Global mean: {df_eui['Site EUI (kBtu/sq ft)'].mean():.1f}")
ax.set_xlabel("Property Type"); ax.set_ylabel("Site EUI (kBtu/sq ft)")
ax.set_title("Site EUI Distribution by Property Type — Chicago 2014-2023")
ax.tick_params(axis="x", rotation=35); ax.legend(); ax.grid(axis="y", alpha=0.3); sns.despine()
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/06_boxplot_eui.png", bbox_inches="tight"); plt.close()
print("  06_boxplot_eui.png")

print(f"\nAll charts saved to {OUT_DIR}/")

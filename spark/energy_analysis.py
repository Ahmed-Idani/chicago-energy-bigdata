#!/usr/bin/env python3
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, regexp_replace, upper
from pyspark.sql.types import DoubleType, IntegerType

HDFS_INPUT  = "hdfs:///user/root/energy/input/Chicago_Energy_Benchmarking.csv"
HDFS_OUTPUT = "hdfs:///user/root/energy/parquet_clean"

spark = SparkSession.builder \
    .appName("Chicago Energy Benchmarking") \
    .config("spark.sql.shuffle.partitions", "4") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print(f"  Chicago Energy Benchmarking  |  Spark {spark.version}")
print("=" * 60)

# --- 1. Load ---
print("\n[1/6] Loading CSV from HDFS...")
df_raw = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .option("quote", '"').option("escape", '"') \
    .csv(HDFS_INPUT)
print(f"    {df_raw.count():,} rows  |  {len(df_raw.columns)} columns")

# --- 2. Clean ---
print("\n[2/6] Cleaning...")

RENAME = {
    "Data Year": "data_year", "ID": "id",
    "Property Name": "property_name", "Reporting Status": "reporting_status",
    "Address": "address", "ZIP Code": "zip_code",
    "Community Area": "community_area", "Primary Property Type": "property_type",
    "Gross Floor Area - Buildings (sq ft)": "floor_area_sqft",
    "Year Built": "year_built", "# of Buildings": "num_buildings",
    "ENERGY STAR Score": "energy_star_score",
    "Electricity Use (kBtu)": "electricity_kbtu",
    "Natural Gas Use (kBtu)": "gas_kbtu",
    "District Steam Use (kBtu)": "steam_kbtu",
    "Site EUI (kBtu/sq ft)": "site_eui",
    "Source EUI (kBtu/sq ft)": "source_eui",
    "Weather Normalized Site EUI (kBtu/sq ft)": "site_eui_norm",
    "Total GHG Emissions (Metric Tons CO2e)": "ghg_total",
    "GHG Intensity (kg CO2e/sq ft)": "ghg_intensity",
    "Latitude": "latitude", "Longitude": "longitude", "Row_ID": "row_id",
}

df = df_raw
for old, new in RENAME.items():
    if old in df.columns:
        df = df.withColumnRenamed(old, new)

df = df.filter(col("reporting_status").isin("Submitted", "Submitted Data"))
print(f"    After status filter: {df.count():,} rows")

# Numeric columns use comma as thousands separator in the raw CSV
NUMERIC_COLS = [
    "floor_area_sqft", "year_built", "num_buildings", "energy_star_score",
    "electricity_kbtu", "gas_kbtu", "steam_kbtu", "site_eui", "source_eui",
    "site_eui_norm", "ghg_total", "ghg_intensity", "latitude", "longitude",
]
for c in NUMERIC_COLS:
    if c in df.columns:
        df = df.withColumn(c, regexp_replace(col(c), ",", "").cast(DoubleType()))

df = df.withColumn("data_year", col("data_year").cast(IntegerType()))
df = df.withColumn("community_area", upper(col("community_area")))
df_clean = df.filter((col("site_eui").isNull()) | (col("site_eui").between(0.1, 2000)))
df_clean = df_clean.withColumn("decade",
    when(col("year_built") < 1940, "Before 1940")
    .when(col("year_built") < 1960, "1940-1959")
    .when(col("year_built") < 1980, "1960-1979")
    .when(col("year_built") < 2000, "1980-1999")
    .when(col("year_built") >= 2000, "2000+")
    .otherwise("Unknown")
)
print(f"    Clean dataset: {df_clean.count():,} rows")

# --- 3. Save as Parquet ---
print(f"\n[3/6] Saving Parquet to {HDFS_OUTPUT}")
df_clean.write.mode("overwrite").parquet(HDFS_OUTPUT)

# --- 4. Descriptive stats ---
print("\n[4/6] Descriptive statistics...")
df_clean.select("site_eui", "source_eui", "ghg_total", "energy_star_score").describe().show()

df_clean.withColumn("score_band",
    when(col("energy_star_score") < 25,  "0-24  (Very poor)")
    .when(col("energy_star_score") < 50, "25-49 (Below average)")
    .when(col("energy_star_score") < 75, "50-74 (Average to good)")
    .otherwise("75-100 (Excellent)")
).groupBy("score_band").count().orderBy("score_band").show()

# --- 5. Spark SQL ---
print("\n[5/6] Spark SQL queries...")
df_clean.createOrReplaceTempView("energy")

spark.sql("""
    SELECT property_type,
           ROUND(AVG(site_eui), 2)             AS avg_site_eui,
           ROUND(AVG(electricity_kbtu)/1e6, 3) AS avg_elec_gbtu,
           ROUND(AVG(gas_kbtu)/1e6, 3)         AS avg_gas_gbtu,
           COUNT(*)                             AS building_count
    FROM energy
    WHERE site_eui IS NOT NULL AND property_type IS NOT NULL
    GROUP BY property_type ORDER BY avg_site_eui DESC LIMIT 15
""").show(15, truncate=False)

spark.sql("""
    SELECT community_area,
           ROUND(SUM(ghg_total), 0) AS total_ghg_tco2e,
           ROUND(AVG(ghg_total), 1) AS avg_ghg,
           COUNT(*)                  AS building_count
    FROM energy
    WHERE ghg_total IS NOT NULL AND community_area IS NOT NULL
    GROUP BY community_area ORDER BY total_ghg_tco2e DESC LIMIT 10
""").show(10, truncate=False)

spark.sql("""
    SELECT data_year,
           ROUND(AVG(site_eui), 2) AS avg_site_eui,
           COUNT(*)                 AS building_count
    FROM energy WHERE site_eui IS NOT NULL
    GROUP BY data_year ORDER BY data_year
""").show()

spark.sql("""
    SELECT data_year,
           COALESCE(property_name, '(unnamed)') AS name,
           address, property_type,
           energy_star_score,
           ROUND(site_eui, 1)  AS site_eui,
           ROUND(ghg_total, 0) AS ghg_total
    FROM energy
    WHERE energy_star_score < 20 AND energy_star_score IS NOT NULL
    ORDER BY energy_star_score ASC, ghg_total DESC LIMIT 20
""").show(20, truncate=False)

spark.sql("""
    SELECT property_type,
           ROUND(AVG(electricity_kbtu)/1e6, 3) AS avg_elec_gbtu,
           ROUND(AVG(gas_kbtu)/1e6, 3)          AS avg_gas_gbtu,
           ROUND(AVG(electricity_kbtu) /
               NULLIF(AVG(electricity_kbtu) + AVG(gas_kbtu), 0) * 100, 1) AS pct_electric,
           COUNT(*) AS building_count
    FROM energy
    WHERE electricity_kbtu IS NOT NULL AND gas_kbtu IS NOT NULL
      AND property_type IS NOT NULL AND (electricity_kbtu + gas_kbtu) > 0
    GROUP BY property_type HAVING COUNT(*) >= 20
    ORDER BY pct_electric DESC LIMIT 15
""").show(15, truncate=False)

# --- 6. Advanced ---
print("\n[6/6] Advanced analysis...")

spark.sql("""
    SELECT decade,
           ROUND(AVG(site_eui), 2)  AS avg_site_eui,
           ROUND(AVG(ghg_total), 0) AS avg_ghg,
           COUNT(*)                  AS building_count
    FROM energy
    WHERE decade != 'Unknown' AND site_eui IS NOT NULL
    GROUP BY decade ORDER BY decade
""").show()

corr = df_clean.filter(
    col("year_built").isNotNull() & col("site_eui").isNotNull()
).stat.corr("year_built", "site_eui")
print(f"\n    Pearson correlation  year_built ↔ site_eui : {corr:.4f}")

spark.sql("""
    SELECT CASE
               WHEN floor_area_sqft < 100000  THEN 'Small  (< 100k sqft)'
               WHEN floor_area_sqft < 500000  THEN 'Medium (100k-500k)'
               WHEN floor_area_sqft < 1000000 THEN 'Large  (500k-1M)'
               ELSE                                'X-Large (> 1M)'
           END                           AS size_band,
           ROUND(AVG(site_eui), 2)       AS avg_site_eui,
           ROUND(AVG(ghg_total), 0)      AS avg_ghg,
           COUNT(*)                       AS building_count
    FROM energy
    WHERE floor_area_sqft IS NOT NULL AND site_eui IS NOT NULL
    GROUP BY size_band ORDER BY size_band
""").show()

print("\n" + "=" * 60)
print(f"  Done.  Clean Parquet → {HDFS_OUTPUT}")
print("=" * 60)

spark.stop()

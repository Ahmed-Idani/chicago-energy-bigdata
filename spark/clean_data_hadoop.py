#!/usr/bin/env python3
"""
Hadoop-based data cleaning job using Spark.
Processes raw CSV from HDFS, cleans data, and saves as Parquet.
This replaces the local Python cleaning script (scripts/clean_csv.py).

Usage:
  spark-submit --master yarn --deploy-mode cluster spark/clean_data_hadoop.py
  
Output:
  hdfs:///user/root/energy/input/chicago_energy_clean/
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, regexp_replace, upper, trim
from pyspark.sql.types import DoubleType, IntegerType, StringType

HDFS_INPUT  = "hdfs:///user/root/energy/input/Chicago_Energy_Benchmarking.csv"
HDFS_OUTPUT = "hdfs:///user/root/energy/input/chicago_energy_clean"

def clean_numeric_column(df, col_name):
    """Remove commas and convert to double, handle nulls."""
    return df.withColumn(
        col_name,
        when(
            (col(col_name) != "") & (col(col_name).isNotNull()),
            regexp_replace(col(col_name), ",", "").cast(DoubleType())
        ).otherwise(None)
    )

def main():
    # Initialize Spark session
    spark = SparkSession.builder \
        .appName("Chicago Energy Data Cleaning") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    
    print("=" * 70)
    print("  Chicago Energy Benchmarking — Hadoop Cleaning Pipeline")
    print(f"  Spark Version: {spark.version}")
    print("=" * 70)
    
    # Step 1: Load raw CSV from HDFS
    print("\n[1/5] Loading raw CSV from HDFS...")
    try:
        df_raw = spark.read \
            .option("header", "true") \
            .option("inferSchema", "false") \
            .option("quote", '"') \
            .option("escape", '"') \
            .csv(HDFS_INPUT)
        print(f"  ✓ Loaded {df_raw.count():,} rows | {len(df_raw.columns)} columns")
    except Exception as e:
        print(f"  ✗ Error loading data: {e}")
        spark.stop()
        return False
    
    # Step 2: Filter valid records (only "Submitted" or "Submitted Data")
    print("\n[2/5] Filtering valid records...")
    valid_statuses = ("Submitted", "Submitted Data")
    df_filtered = df_raw.filter(
        col("Reporting Status").isin(*valid_statuses)
    )
    filtered_count = df_filtered.count()
    removed_count = df_raw.count() - filtered_count
    print(f"  ✓ Kept {filtered_count:,} rows | Removed {removed_count:,} invalid entries")
    
    # Step 3: Clean numeric columns (remove commas)
    print("\n[3/5] Cleaning numeric columns...")
    numeric_cols = [
        "Gross Floor Area - Buildings (sq ft)",
        "ENERGY STAR Score",
        "Electricity Use (kBtu)",
        "Natural Gas Use (kBtu)",
        "District Steam Use (kBtu)",
        "Site EUI (kBtu/sq ft)",
        "Source EUI (kBtu/sq ft)",
        "Weather Normalized Site EUI (kBtu/sq ft)",
        "Total GHG Emissions (Metric Tons CO2e)",
        "GHG Intensity (kg CO2e/sq ft)",
        "Year Built",
        "# of Buildings",
    ]
    
    df_clean = df_filtered
    for col_name in numeric_cols:
        if col_name in df_clean.columns:
            df_clean = clean_numeric_column(df_clean, col_name)
    print(f"  ✓ Cleaned {len(numeric_cols)} numeric columns")
    
    # Step 4: Clean string columns
    print("\n[4/5] Cleaning string columns...")
    string_cols = [
        "Community Area",
        "Property Name",
        "Address",
        "Primary Property Type",
    ]
    for col_name in string_cols:
        if col_name in df_clean.columns:
            df_clean = df_clean.withColumn(
                col_name,
                upper(trim(col(col_name)))
            )
    print(f"  ✓ Cleaned {len(string_cols)} string columns (uppercase, trimmed)")
    
    # Step 5: Save cleaned data as Parquet to HDFS
    print("\n[5/5] Writing cleaned data to HDFS (Parquet format)...")
    try:
        df_clean.coalesce(4).write \
            .mode("overwrite") \
            .parquet(HDFS_OUTPUT)
        print(f"  ✓ Wrote {df_clean.count():,} clean records to {HDFS_OUTPUT}")
    except Exception as e:
        print(f"  ✗ Error writing output: {e}")
        spark.stop()
        return False
    
    print("\n" + "=" * 70)
    print("  ✓ Data cleaning completed successfully")
    print("=" * 70)
    
    spark.stop()
    return True

if __name__ == "__main__":
    main()

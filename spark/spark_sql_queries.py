#!/usr/bin/env python3
"""
Advanced Spark SQL queries — run after energy_analysis.py has created the Parquet files.
Usage: spark-submit --master local[*] spark_sql_queries.py
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Chicago Energy - Advanced SQL") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet("hdfs:///user/root/energy/parquet_clean")
df.createOrReplaceTempView("energy")
print(f"Loaded {df.count():,} rows\n")

# GHG rank within each property type (window function)
spark.sql("""
    SELECT *
    FROM (
        SELECT property_type,
               COALESCE(property_name, address) AS building,
               data_year,
               ROUND(ghg_total, 0)              AS ghg_total,
               DENSE_RANK() OVER (
                   PARTITION BY property_type ORDER BY ghg_total DESC
               ) AS ghg_rank
        FROM energy
        WHERE ghg_total IS NOT NULL AND property_type IS NOT NULL
    ) t
    WHERE ghg_rank <= 3
    ORDER BY property_type, ghg_rank
""").show(40, truncate=False)

# Pivot — average EUI per type per year
spark.sql("""
    SELECT * FROM (
        SELECT property_type, data_year, ROUND(AVG(site_eui), 1) AS eui
        FROM energy
        WHERE site_eui IS NOT NULL
          AND property_type IN (
              'Office', 'K-12 School', 'Hotel',
              'Multifamily Housing',
              'Hospital (General Medical & Surgical)'
          )
        GROUP BY property_type, data_year
    )
    PIVOT (MAX(eui) FOR data_year IN (2019, 2020, 2021, 2022, 2023))
    ORDER BY property_type
""").show(20, truncate=False)

# Buildings that improved their Energy Star score by more than 10 points 2020 → 2022
spark.sql("""
    SELECT a.property_name, a.address, a.property_type,
           ROUND(a.energy_star_score, 0) AS score_2020,
           ROUND(b.energy_star_score, 0) AS score_2022,
           ROUND(b.energy_star_score - a.energy_star_score, 0) AS improvement
    FROM energy a JOIN energy b ON a.id = b.id
    WHERE a.data_year = 2020 AND b.data_year = 2022
      AND a.energy_star_score IS NOT NULL
      AND b.energy_star_score IS NOT NULL
      AND (b.energy_star_score - a.energy_star_score) > 10
    ORDER BY improvement DESC LIMIT 15
""").show(15, truncate=False)

spark.stop()

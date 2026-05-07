#!/usr/bin/env python3
"""
Random Forest model to predict Energy Star score from building features.
Usage: spark-submit --master local[*] spark_advanced.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml import Pipeline

spark = SparkSession.builder \
    .appName("Chicago Energy - Random Forest") \
    .getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 60)
print("  Predicting ENERGY STAR Score — Random Forest")
print("=" * 60)

df = spark.read.parquet("hdfs:///user/root/energy/parquet_clean")

df_ml = df.select(
    "energy_star_score", "floor_area_sqft", "year_built",
    "electricity_kbtu", "gas_kbtu", "site_eui", "property_type"
).dropna()
print(f"\nML dataset: {df_ml.count():,} rows")

indexer = StringIndexer(inputCol="property_type", outputCol="property_type_idx",
                        handleInvalid="keep")
assembler = VectorAssembler(
    inputCols=["floor_area_sqft", "year_built", "electricity_kbtu",
               "gas_kbtu", "site_eui", "property_type_idx"],
    outputCol="features", handleInvalid="keep"
)
rf = RandomForestRegressor(featuresCol="features", labelCol="energy_star_score",
                           numTrees=50, maxDepth=6, seed=42)

train, test = df_ml.randomSplit([0.8, 0.2], seed=42)
print(f"Train: {train.count():,}  |  Test: {test.count():,}")

print("\nTraining...")
model = Pipeline(stages=[indexer, assembler, rf]).fit(train)
preds = model.transform(test)

rmse = RegressionEvaluator(labelCol="energy_star_score", predictionCol="prediction",
                            metricName="rmse").evaluate(preds)
r2   = RegressionEvaluator(labelCol="energy_star_score", predictionCol="prediction",
                            metricName="r2").evaluate(preds)

print(f"\n  RMSE : {rmse:.2f} points")
print(f"  R²   : {r2:.4f}  ({r2*100:.1f}% of variance explained)")

feature_names = ["floor_area_sqft", "year_built", "electricity_kbtu",
                 "gas_kbtu", "site_eui", "property_type_idx"]
importances = model.stages[-1].featureImportances

print("\n  Feature importances:")
for name, imp in sorted(zip(feature_names, importances), key=lambda x: -x[1]):
    print(f"  {name:25s}  {imp:.3f}  {'█' * int(imp * 40)}")

preds.select("property_type", "site_eui",
             col("energy_star_score").alias("actual"),
             col("prediction").cast("int").alias("predicted")
             ).show(10, truncate=False)

spark.stop()

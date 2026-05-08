# Chicago Energy Benchmarking — Spark Streaming & Grafana Integration

## Overview

This document describes the new **Spark Streaming** and **Grafana Dashboard** components added to the Chicago Energy Big Data pipeline.

### What's New

1. **Hadoop-based Data Cleaning** (`spark/clean_data_hadoop.py`)
   - Replaces local Python cleaning script
   - Runs on Hadoop/YARN cluster
   - Outputs clean Parquet files to HDFS

2. **Spark Streaming** (`spark/streaming_grafana.py`)
   - Real-time metrics aggregation
   - HTTP API for Grafana integration
   - Metrics by property type and community area

3. **Grafana Dashboards**
   - Real-time visualization of energy metrics
   - InfluxDB time-series database
   - Pre-configured datasources and dashboards

---

## Architecture

### Updated Pipeline

```
┌─────────────────────────────────────────────────────────────┐
│  Raw CSV (Local or Cloud)                                   │
└──────────────────┬──────────────────────────────────────────┘
                   │ docker cp + hdfs dfs -put
                   ▼
        ╔═══════════════════════════╗
        ║  HDFS Input Directory     ║
        ║  /user/root/energy/input/ ║
        ╚═════════════╤═════════════╝
                      │
        ┌─────────────▼──────────────┐
        │  Spark Cleaning Job        │
        │  (Hadoop-based)            │ ← NEW
        │  clean_data_hadoop.py      │
        └──────────┬──────────────────┘
                   │
        ╔═══════════▼══════════════════════════════╗
        ║  Clean Parquet Files (HDFS)              ║
        ║  /user/root/energy/input/...             ║
        ╚═════════════════╤════════════════════════╝
                          │
         ┌────────────────┼─────────────────┐
         │                │                 │
         ▼                ▼                 ▼
    ┌─────────┐     ┌──────────┐    ┌───────────────┐
    │MapReduce│     │  Spark   │    │ Spark         │
    │ (Java)  │     │ Analysis │    │ Streaming     │ ← NEW
    │         │     │          │    │ (Real-time)   │
    └─────────┘     └──────────┘    └───┬───────────┘
         │                │              │
         └────────────────┼──────────────┘
                          │
                    ╔═════▼═════════════╗
                    ║  HBase Storage    ║
                    ║  + InfluxDB       ║ ← NEW
                    ╚════════╤══════════╝
                             │
                    ╔════════▼═════════╗
                    │  Grafana         │ ← NEW
                    │  Dashboard       │
                    └──────────────────┘
```

---

## 1. Hadoop-Based Data Cleaning

### Purpose

Move data cleaning from **local machine** to **Hadoop cluster** for:
- Scalability (process large files efficiently)
- Consistency (clean data before analysis)
- Automation (part of distributed pipeline)

### File

**Location:** `spark/clean_data_hadoop.py`

### How It Works

1. **Input:** Raw CSV from HDFS
   ```
   /user/root/energy/input/Chicago_Energy_Benchmarking.csv
   ```

2. **Processing:**
   - Filter valid records (status = "Submitted" or "Submitted Data")
   - Remove commas from numeric fields
   - Normalize string fields (uppercase, trim)
   - Cast data types

3. **Output:** Clean Parquet files to HDFS
   ```
   /user/root/energy/input/chicago_energy_clean/
   ```

### Run Manually

```bash
docker exec hadoop-master spark-submit \
    --master yarn \
    --deploy-mode client \
    --executor-memory 2G \
    --driver-memory 1G \
    spark/clean_data_hadoop.py
```

---

## 2. Spark Streaming with Grafana Integration

### Purpose

Provide **real-time metrics** via HTTP API for Grafana visualization:
- Aggregate metrics by property type
- Aggregate metrics by community area
- Expose metrics via JSON HTTP endpoints
- Live dashboard updates

### File

**Location:** `spark/streaming_grafana.py`

### How It Works

1. **Data Source:** Clean Parquet files from HDFS
2. **Processing:**
   - Compute average Site EUI by property type
   - Compute Energy Star scores
   - Calculate electricity/gas usage averages
   - Compute GHG emissions by community
3. **Output:**
   - Metrics cache (in-memory)
   - HTTP endpoints for Grafana
   - Optional: JSON to HDFS (for archival)

### HTTP API Endpoints

The streaming job exposes metrics via HTTP on port **5000**:

#### 1. All Metrics
```
GET http://localhost:5000/metrics
```

Response:
```json
{
  "by_property_type": [
    {
      "timestamp": "2026-05-08T14:32:00.123456",
      "property_type": "OFFICE",
      "avg_site_eui": 85.3,
      "max_site_eui": 150.2,
      "min_site_eui": 20.1,
      "avg_energy_star": 72.5,
      "building_count": 2345,
      "avg_electricity_kbtu": 5234.2,
      "avg_gas_kbtu": 1823.5
    }
  ],
  "by_community_area": [
    {
      "timestamp": "2026-05-08T14:32:00.123456",
      "community_area": "DOWNTOWN",
      "avg_site_eui": 92.1,
      "building_count": 456,
      "avg_ghg": 85.3
    }
  ]
}
```

#### 2. Property Type Metrics
```
GET http://localhost:5000/metrics/by-property-type
```

#### 3. Community Area Metrics
```
GET http://localhost:5000/metrics/by-community
```

### Run the Streaming Job

**Start:**
```bash
bash scripts/start_streaming.sh
```

**Stop:**
```bash
bash scripts/stop_streaming.sh
```

**Manual:**
```bash
docker exec hadoop-master spark-submit \
    --master yarn \
    --deploy-mode client \
    --executor-memory 2G \
    --driver-memory 1G \
    spark/streaming_grafana.py
```

---

## 3. Grafana Dashboards

### Setup

#### Services Added to Docker Compose

1. **InfluxDB** (Time-Series Database)
   - Port: 8086
   - Database: `energy_metrics`
   - Admin: admin / admin

2. **Grafana** (Visualization Platform)
   - Port: 3000
   - Admin: admin / admin
   - Pre-configured datasources

### File Locations

- **Datasources:** `docs/grafana-datasources.yml`
- **Dashboard Config:** `docs/grafana-dashboards.yml`
- **Dashboard JSON:** `docs/chicago-energy-dashboard.json`

### First-Time Setup

1. **Start the environment:**
   ```bash
   bash scripts/setup_environment.sh
   ```

2. **Open Grafana:**
   ```
   http://localhost:3000
   Login: admin / admin
   ```

3. **Datasources are pre-configured:**
   - InfluxDB (local)
   - HTTP Metrics API (from Spark Streaming)

4. **Create panels using:**
   - **Data Source:** HTTP Metrics API or InfluxDB
   - **Query:** Get JSON from metrics endpoints
   - **Refresh Rate:** 30 seconds (configurable)

### Dashboard Panels

The pre-built dashboard includes:

1. **Average Site EUI by Property Type** (Gauge)
   - Shows energy efficiency by building type
   - Color-coded by performance level

2. **Energy Star Scores Trend** (Time Series)
   - Track Energy Star score changes over time
   - By property type

3. **Building Distribution** (Pie Chart)
   - Number of buildings per community area
   - Visual representation of dataset composition

4. **Average GHG Emissions** (Gauge)
   - Total greenhouse gas emissions
   - Efficiency metric

### Customizing Dashboards

1. In Grafana, click **+ New Dashboard**
2. Click **Add Panel**
3. Select data source: **HTTP Metrics API**
4. Configure query:
   ```
   GET /metrics/by-property-type
   ```
5. Choose visualization type (Graph, Gauge, Pie, etc.)
6. Save

---

## 4. Complete Pipeline Execution

### Quick Start

```bash
# 1. Setup environment (start all services)
bash scripts/setup_environment.sh

# 2. Run full pipeline (upload → clean → analyze → stream)
bash scripts/run_full_pipeline.sh
```

### Step-by-Step Manual Execution

#### Step 1: Start Environment
```bash
docker-compose up -d
sleep 30
```

#### Step 2: Upload Data to HDFS
```bash
docker cp data/Chicago_Energy_Benchmarking_20260507.csv hadoop-master:/tmp/
docker exec hadoop-master hdfs dfs -put /tmp/Chicago_Energy_Benchmarking_20260507.csv /user/root/energy/input/Chicago_Energy_Benchmarking.csv
```

#### Step 3: Run Hadoop Cleaning
```bash
bash scripts/setup_environment.sh
```

#### Step 4: Run Spark Analysis
```bash
docker exec hadoop-master spark-submit \
    --master yarn \
    --deploy-mode client \
    spark/energy_analysis.py
```

#### Step 5: Start Streaming
```bash
bash scripts/start_streaming.sh
```

#### Step 6: Access Grafana
```
http://localhost:3000
admin / admin
```

---

## 5. Monitoring & Debugging

### Check Services Status

```bash
# Docker services
docker-compose ps

# HDFS health
docker exec hadoop-master hdfs dfs -ls /user/root/energy/

# Streaming logs
docker exec hadoop-master tail -f /tmp/streaming_grafana.log

# Metrics API
curl http://localhost:5000/metrics

# Grafana health
curl http://localhost:3000/api/health

# InfluxDB health
curl http://localhost:8086/health
```

### Common Issues

#### 1. Streaming job not starting
```bash
# Check logs
docker exec hadoop-master tail -100 /tmp/streaming_grafana.log

# Kill any zombie processes
docker exec hadoop-master pkill -9 -f streaming_grafana.py
```

#### 2. Metrics not appearing in Grafana
```bash
# Verify HTTP API is responding
curl http://localhost:5000/metrics

# Check datasource configuration in Grafana UI
# Configuration → Data Sources → HTTP Metrics API
```

#### 3. HDFS full
```bash
# Clear old data
docker exec hadoop-master hdfs dfs -rm -r /user/root/energy/

# Re-initialize
bash scripts/setup_environment.sh
```

---

## 6. File Structure

```
chicago-energy-bigdata/
├── docker-compose.yml              # Updated with InfluxDB & Grafana
├── scripts/
│   ├── run_full_pipeline.sh        # ← NEW: Orchestrate entire pipeline
│   ├── setup_environment.sh         # ← NEW: Initialize services
│   ├── start_streaming.sh           # ← NEW: Start streaming job
│   ├── stop_streaming.sh            # ← NEW: Stop streaming job
│   ├── clean_csv.py                 # (Legacy - still available)
│   └── ...
├── spark/
│   ├── clean_data_hadoop.py         # ← NEW: Hadoop-based cleaning
│   ├── streaming_grafana.py         # ← NEW: Spark streaming + Grafana
│   ├── energy_analysis.py           # (Existing)
│   └── ...
├── docs/
│   ├── grafana-datasources.yml      # ← NEW: Grafana datasources config
│   ├── grafana-dashboards.yml       # ← NEW: Grafana dashboards config
│   ├── chicago-energy-dashboard.json # ← NEW: Dashboard template
│   └── ...
└── ...
```

---

## 7. Performance Optimization

### Spark Configuration

The cleaning and streaming jobs use optimized settings:

```python
.config("spark.sql.shuffle.partitions", "8")      # Parallel tasks
.config("spark.sql.adaptive.enabled", "true")     # Dynamic optimization
--executor-memory 2G                              # Executor memory
--driver-memory 1G                                # Driver memory
```

### Grafana Refresh Rate

Dashboard refresh is set to **30 seconds** by default. Adjust in:
- Grafana UI: Dashboard Settings → Refresh Rate
- Or modify: `docs/chicago-energy-dashboard.json` → `"refresh": "30s"`

---

## 8. Next Steps

1. **Integrate Machine Learning:**
   - Add ML predictions to Grafana panels
   - Real-time anomaly detection

2. **Scale to Real-Time Streaming:**
   - Connect to Kafka for live data ingestion
   - Update `streaming_grafana.py` to read from Kafka instead of HDFS

3. **Add Alerting:**
   - Configure Grafana alerts
   - Send notifications when EUI exceeds thresholds

4. **Advanced Analytics:**
   - Correlate weather data with energy usage
   - Predictive maintenance models

---

## 9. References

- [Spark Documentation](https://spark.apache.org/docs/latest/)
- [Grafana Documentation](https://grafana.com/docs/grafana/latest/)
- [InfluxDB Documentation](https://docs.influxdata.com/)
- [HDFS Architecture](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html)

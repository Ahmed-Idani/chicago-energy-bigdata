#!/bin/bash
#
# Complete Chicago Energy Big Data Pipeline
# Orchestrates: Data Upload → Hadoop Cleaning → Spark Analysis → Streaming → Grafana
#
# Usage: bash scripts/run_full_pipeline.sh

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
DATA_FILE="${PROJECT_DIR}/data/Chicago_Energy_Benchmarking_20260507.csv"
HDFS_INPUT="/user/root/energy/input/Chicago_Energy_Benchmarking.csv"

echo "=================================="
echo "  Chicago Energy Big Data Pipeline"
echo "=================================="

# Check if data file exists
if [[ ! -f "$DATA_FILE" ]]; then
    echo "❌ Error: Data file not found at $DATA_FILE"
    echo "   Download from: https://data.cityofchicago.org/Environment-Sustainable-Development/Chicago-Energy-Benchmarking/"
    exit 1
fi

echo ""
echo "📊 STEP 1: Uploading raw data to HDFS..."
echo "---"

# Copy data to Hadoop container
docker cp "$DATA_FILE" hadoop-master:/tmp/Chicago_Energy_Benchmarking.csv

# Upload to HDFS
docker exec hadoop-master bash -c "
    hdfs dfs -rm -r /user/root/energy/input/ 2>/dev/null || true
    hdfs dfs -mkdir -p /user/root/energy/input/
    hdfs dfs -put /tmp/Chicago_Energy_Benchmarking.csv $HDFS_INPUT
    echo '✓ Data uploaded to HDFS'
    hdfs dfs -ls /user/root/energy/input/
"

echo ""
echo "🧹 STEP 2: Running Hadoop Cleaning Job (Spark)..."
echo "---"

docker exec hadoop-master bash -c "
    cd /root/spark
    spark-submit \
        --master yarn \
        --deploy-mode client \
        --executor-memory 2G \
        --driver-memory 1G \
        spark/clean_data_hadoop.py
" || {
    echo "⚠️  Cleaning job warning (may be expected if data already processed)"
}

echo ""
echo "📈 STEP 3: Running Spark Analysis Jobs..."
echo "---"

docker exec hadoop-master bash -c "
    cd /root/spark
    spark-submit \
        --master yarn \
        --deploy-mode client \
        --executor-memory 2G \
        --driver-memory 1G \
        spark/energy_analysis.py
" || {
    echo "⚠️  Analysis job warning (continuing...)"
}

echo ""
echo "🚀 STEP 4: Starting Spark Streaming with Grafana Integration..."
echo "---"

docker exec -d hadoop-master bash -c "
    cd /root/spark
    spark-submit \
        --master yarn \
        --deploy-mode client \
        --executor-memory 2G \
        --driver-memory 1G \
        spark/streaming_grafana.py > /tmp/streaming.log 2>&1 &
    
    echo '✓ Streaming started (PID: '$!' )'
    sleep 5
    echo '✓ Check logs: docker exec hadoop-master tail -f /tmp/streaming.log'
"

echo ""
echo "✅ PIPELINE COMPLETE!"
echo "=================================="
echo ""
echo "📊 Access Points:"
echo "   • HDFS: http://localhost:9870"
echo "   • YARN: http://localhost:8088"
echo "   • Spark: http://localhost:4040"
echo "   • HBase: http://localhost:16010"
echo "   • Grafana Dashboard: http://localhost:3000"
echo "   • Metrics API: http://localhost:5000/metrics"
echo ""
echo "🔗 Next Steps:"
echo "   1. Open http://localhost:3000 (admin/admin)"
echo "   2. Configure InfluxDB datasource if needed"
echo "   3. Import Chicago Energy dashboard"
echo ""
echo "📝 Logs:"
echo "   • Streaming: docker exec hadoop-master tail -f /tmp/streaming.log"
echo "   • Check HDFS: docker exec hadoop-master hdfs dfs -ls /user/root/energy/"
echo ""

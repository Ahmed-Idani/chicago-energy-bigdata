#!/bin/bash
#
# Setup and initialize the Chicago Energy Big Data environment
# - Starts Docker containers
# - Initializes HDFS directories
# - Initializes HBase tables
# - Validates Grafana and InfluxDB connectivity

set -e

echo "=================================="
echo "  Setting up Big Data Environment"
echo "=================================="

echo ""
echo "📦 STEP 1: Starting Docker containers..."
echo "---"

docker-compose -f docker-compose.yml up -d

# Wait for services to start
echo "⏳ Waiting for services to be ready..."
sleep 30

echo ""
echo "✓ Containers started"
docker-compose ps

echo ""
echo "🗂️  STEP 2: Initializing HDFS directories..."
echo "---"

docker exec hadoop-master bash -c "
    hdfs dfs -mkdir -p /user/root/energy/input
    hdfs dfs -mkdir -p /user/root/energy/input/chicago_energy_clean
    hdfs dfs -mkdir -p /user/root/energy/parquet_clean
    hdfs dfs -mkdir -p /user/root/energy/streaming_metrics/by_property_type
    hdfs dfs -mkdir -p /user/root/energy/streaming_metrics/by_community_area
    hdfs dfs -mkdir -p /user/root/energy/checkpoints/streaming
    echo '✓ HDFS directories created'
"

echo ""
echo "🗄️  STEP 3: Initializing HBase tables..."
echo "---"

bash /root/hbase/create_table.sh || echo "⚠️  HBase table setup (may already exist)"

echo ""
echo "✅ Health Check..."
echo "---"

# Check HDFS
echo -n "  HDFS: "
curl -s http://localhost:9870 > /dev/null && echo "✓ Ready" || echo "⚠️  Not responding"

# Check YARN
echo -n "  YARN: "
curl -s http://localhost:8088 > /dev/null && echo "✓ Ready" || echo "⚠️  Not responding"

# Check HBase
echo -n "  HBase: "
curl -s http://localhost:16010 > /dev/null && echo "✓ Ready" || echo "⚠️  Not responding"

# Check InfluxDB
echo -n "  InfluxDB: "
curl -s http://localhost:8086/health > /dev/null && echo "✓ Ready" || echo "⚠️  Not responding"

# Check Grafana
echo -n "  Grafana: "
curl -s http://localhost:3000/api/health > /dev/null && echo "✓ Ready" || echo "⚠️  Starting..."

echo ""
echo "✅ ENVIRONMENT SETUP COMPLETE!"
echo "=================================="
echo ""
echo "📊 Web Interfaces:"
echo "   • HDFS NameNode: http://localhost:9870"
echo "   • YARN ResourceManager: http://localhost:8088"
echo "   • HBase Master: http://localhost:16010"
echo "   • Grafana: http://localhost:3000 (admin/admin)"
echo "   • InfluxDB: http://localhost:8086"
echo ""
echo "🚀 Next: bash scripts/run_full_pipeline.sh"
echo ""

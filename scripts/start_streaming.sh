#!/bin/bash
#
# Start Spark Streaming pipeline for Grafana
# Runs the streaming job in the background and monitors it

set -e

LOGFILE="/tmp/streaming_grafana.log"

echo "🚀 Starting Spark Streaming for Grafana..."
echo ""

docker exec hadoop-master bash -c "
    cd /root/spark
    
    # Kill any existing streaming job
    pkill -f streaming_grafana.py || true
    sleep 2
    
    # Start new job in background
    spark-submit \
        --master yarn \
        --deploy-mode client \
        --executor-memory 2G \
        --driver-memory 1G \
        --conf spark.dynamicAllocation.enabled=false \
        spark/streaming_grafana.py > $LOGFILE 2>&1 &
    
    SPID=\$!
    echo \"Streaming Job PID: \$SPID\"
    sleep 5
    
    if ps -p \$SPID > /dev/null; then
        echo \"✓ Streaming job started successfully\"
    else
        echo \"❌ Streaming job failed to start\"
        echo \"Logs:\"
        cat $LOGFILE
        exit 1
    fi
"

echo ""
echo "📊 Metrics Available At:"
echo "   • All Metrics: http://localhost:5000/metrics"
echo "   • By Property Type: http://localhost:5000/metrics/by-property-type"
echo "   • By Community: http://localhost:5000/metrics/by-community"
echo ""
echo "📈 Grafana Dashboard: http://localhost:3000"
echo ""
echo "📝 Logs: docker exec hadoop-master tail -f $LOGFILE"
echo ""

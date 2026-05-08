#!/bin/bash
#
# Stop Spark Streaming job and clean up

echo "⏹️  Stopping Spark Streaming..."

docker exec hadoop-master bash -c "
    pkill -f streaming_grafana.py || echo 'No streaming job running'
    echo '✓ Streaming stopped'
"

echo ""
echo "To restart: bash scripts/start_streaming.sh"
echo ""

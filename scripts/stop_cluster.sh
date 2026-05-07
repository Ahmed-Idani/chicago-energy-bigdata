#!/bin/bash
# stop_cluster.sh — Arrêt propre du cluster Hadoop
# Usage : bash scripts/stop_cluster.sh

echo "Arrêt du cluster Hadoop..."

# Arrêter les services dans l'ordre inverse
docker exec hadoop-master bash -c "
    echo 'Arrêt HBase...'
    stop-hbase.sh 2>/dev/null || true
    sleep 2
    echo 'Arrêt YARN...'
    /usr/local/hadoop/sbin/stop-yarn.sh
    echo 'Arrêt HDFS...'
    /usr/local/hadoop/sbin/stop-dfs.sh
" 2>/dev/null || echo "Les conteneurs étaient déjà arrêtés"

# Arrêter les conteneurs Docker
echo "Arrêt des conteneurs Docker..."
docker-compose down

echo "Cluster arrêté."

#!/bin/bash
# upload_to_hdfs.sh — Copie le CSV local dans HDFS
# À exécuter depuis le dossier racine du projet
# Usage : bash scripts/upload_to_hdfs.sh

CSV_LOCAL="data/Chicago_Energy_Benchmarking_20260507.csv"
CSV_NOM="Chicago_Energy_Benchmarking.csv"
HDFS_PATH="/user/root/energy/input"

if [ ! -f "$CSV_LOCAL" ]; then
    echo "ERREUR : $CSV_LOCAL non trouvé"
    exit 1
fi

echo "Copie du CSV dans le conteneur..."
docker cp "$CSV_LOCAL" "hadoop-master:/root/$CSV_NOM"

echo "Chargement dans HDFS..."
docker exec hadoop-master bash -c "
    hdfs dfs -mkdir -p $HDFS_PATH
    hdfs dfs -put -f /root/$CSV_NOM $HDFS_PATH/
    hdfs dfs -ls $HDFS_PATH/
"

echo "CSV chargé dans HDFS : $HDFS_PATH/$CSV_NOM"

#!/bin/bash
# start_cluster.sh — Démarrage complet du cluster Hadoop + chargement du CSV
# À exécuter depuis le dossier racine du projet (où se trouve docker-compose.yml)
# Usage : bash scripts/start_cluster.sh

set -e

VERT='\033[0;32m'
BLEU='\033[0;34m'
JAUNE='\033[1;33m'
ROUGE='\033[0;31m'
RESET='\033[0m'

CSV_LOCAL="data/Chicago_Energy_Benchmarking_20260507.csv"
CSV_NOM="Chicago_Energy_Benchmarking.csv"

echo -e "${BLEU}═══════════════════════════════════════════════════${RESET}"
echo -e "${BLEU}   DÉMARRAGE DU CLUSTER HADOOP BIG DATA            ${RESET}"
echo -e "${BLEU}═══════════════════════════════════════════════════${RESET}"

# ── 1. Démarrer les conteneurs Docker ────────────────────────────────────────
echo ""
echo -e "${JAUNE}[1/6] Démarrage des conteneurs Docker...${RESET}"
docker-compose up -d
sleep 8  # Laisser le temps aux conteneurs de démarrer
echo -e "${VERT}✓ Conteneurs démarrés${RESET}"

# Vérifier que les 3 conteneurs sont bien en cours d'exécution
for conteneur in hadoop-master hadoop-worker1 hadoop-worker2; do
    statut=$(docker inspect --format='{{.State.Status}}' $conteneur 2>/dev/null || echo "absent")
    if [ "$statut" != "running" ]; then
        echo -e "${ROUGE}ERREUR : $conteneur n'est pas en cours d'exécution (statut: $statut)${RESET}"
        exit 1
    fi
    echo -e "${VERT}  ✓ $conteneur : running${RESET}"
done

# ── 2. Démarrer HDFS ─────────────────────────────────────────────────────────
echo ""
echo -e "${JAUNE}[2/6] Démarrage de HDFS...${RESET}"
docker exec hadoop-master bash -c "
    /usr/local/hadoop/sbin/start-dfs.sh
    sleep 5
    echo 'Processus Java actifs sur master :'
    jps
"
echo -e "${VERT}✓ HDFS démarré${RESET}"

# ── 3. Démarrer YARN ─────────────────────────────────────────────────────────
echo ""
echo -e "${JAUNE}[3/6] Démarrage de YARN...${RESET}"
docker exec hadoop-master bash -c "/usr/local/hadoop/sbin/start-yarn.sh"
sleep 3
echo -e "${VERT}✓ YARN démarré${RESET}"

# ── 4. Démarrer HBase ────────────────────────────────────────────────────────
echo ""
echo -e "${JAUNE}[4/6] Démarrage de HBase...${RESET}"
docker exec hadoop-master bash -c "start-hbase.sh"
sleep 5
echo -e "${VERT}✓ HBase démarré${RESET}"

# ── 5. Copier et charger le CSV dans HDFS ────────────────────────────────────
echo ""
echo -e "${JAUNE}[5/6] Chargement du CSV dans HDFS...${RESET}"

if [ ! -f "$CSV_LOCAL" ]; then
    echo -e "${ROUGE}ERREUR : Fichier CSV non trouvé : $CSV_LOCAL${RESET}"
    echo "Téléchargez-le depuis : https://data.cityofchicago.org/"
    exit 1
fi

# Copier le CSV dans le conteneur
docker cp "$CSV_LOCAL" "hadoop-master:/root/$CSV_NOM"
echo "  CSV copié dans le conteneur"

# Créer les dossiers HDFS et charger le fichier
docker exec hadoop-master bash -c "
    hdfs dfs -mkdir -p /user/root/energy/input
    hdfs dfs -rm -f /user/root/energy/input/$CSV_NOM 2>/dev/null || true
    hdfs dfs -put /root/$CSV_NOM /user/root/energy/input/
    echo 'Vérification HDFS :'
    hdfs dfs -ls /user/root/energy/input/
"
echo -e "${VERT}✓ CSV chargé dans HDFS${RESET}"

# ── 6. Vérification finale ────────────────────────────────────────────────────
echo ""
echo -e "${JAUNE}[6/6] Vérification finale...${RESET}"
docker exec hadoop-master bash -c "
    echo '--- Processus Java (master) ---'
    jps
    echo ''
    echo '--- Fichiers HDFS ---'
    hdfs dfs -ls /user/root/energy/input/
"

# ── Résumé ────────────────────────────────────────────────────────────────────
echo ""
echo -e "${BLEU}═══════════════════════════════════════════════════${RESET}"
echo -e "${VERT}  CLUSTER PRÊT !${RESET}"
echo -e "${BLEU}═══════════════════════════════════════════════════${RESET}"
echo ""
echo "  Interfaces web :"
echo "    HDFS  → http://localhost:9870"
echo "    YARN  → http://localhost:8088"
echo "    HBase → http://localhost:16010"
echo ""
echo "  Pour entrer dans le master :"
echo "    docker exec -it hadoop-master bash"
echo ""
echo "  Étapes suivantes :"
echo "    1. MapReduce : bash /root/mapreduce/compile_and_run.sh"
echo "    2. Spark     : spark-submit --master local[*] /root/spark/energy_analysis.py"
echo "    3. HBase     : python3 /root/hbase/load_data.py"
echo "    4. Visu      : python3 /root/visualization/visualize.py"
echo ""

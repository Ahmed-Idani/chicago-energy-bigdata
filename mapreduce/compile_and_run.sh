#!/bin/bash
# compile_and_run.sh — Compilation et exécution des 3 jobs MapReduce
# Supporte Maven (recommandé) ou javac direct (fallback)
#
# Usage depuis le conteneur hadoop-master :
#   bash /root/mapreduce/compile_and_run.sh          → auto-détecte Maven
#   bash /root/mapreduce/compile_and_run.sh --maven  → force Maven
#   bash /root/mapreduce/compile_and_run.sh --javac  → force javac

set -e

HDFS_INPUT="/user/root/energy/input/Chicago_Energy_Benchmarking.csv"
BASE_DIR="/root/mapreduce"

VERT='\033[0;32m'
BLEU='\033[0;34m'
ROUGE='\033[0;31m'
JAUNE='\033[1;33m'
RESET='\033[0m'

# ── Détecter le mode de compilation ─────────────────────────────────────────
MODE="auto"
if [ "$1" = "--maven" ]; then MODE="maven"; fi
if [ "$1" = "--javac" ]; then MODE="javac"; fi
if [ "$MODE" = "auto" ]; then
    command -v mvn &>/dev/null && MODE="maven" || MODE="javac"
fi

echo -e "${BLEU}═══════════════════════════════════════════════════════${RESET}"
echo -e "${BLEU}   COMPILATION ET EXÉCUTION DES 3 JOBS MAPREDUCE       ${RESET}"
echo -e "${BLEU}   Mode : $MODE                                         ${RESET}"
echo -e "${BLEU}═══════════════════════════════════════════════════════${RESET}"

# ── Vérifications préalables ─────────────────────────────────────────────────
if ! jps | grep -q "NameNode"; then
    echo -e "${ROUGE}ERREUR : NameNode non démarré. Lancez : start-dfs.sh && start-yarn.sh${RESET}"
    exit 1
fi
if ! hdfs dfs -test -e "$HDFS_INPUT"; then
    echo -e "${ROUGE}ERREUR : CSV absent de HDFS : $HDFS_INPUT${RESET}"
    exit 1
fi
echo -e "${VERT}✓ Cluster Hadoop actif, fichier CSV présent dans HDFS${RESET}"

# ════════════════════════════════════════════════════════════════════════════
# MODE MAVEN
# ════════════════════════════════════════════════════════════════════════════
if [ "$MODE" = "maven" ]; then

    if ! command -v mvn &>/dev/null; then
        echo -e "${JAUNE}Maven absent → installation...${RESET}"
        apt-get update -qq && apt-get install -y -qq maven
    fi

    echo ""
    echo -e "${JAUNE}[Compilation] mvn clean package (3 modules)...${RESET}"
    cd "$BASE_DIR"
    mvn clean package -q
    echo -e "${VERT}✓ Compilation Maven terminée${RESET}"

    JAR1="$BASE_DIR/job1/target/energy-job1.jar"
    JAR2="$BASE_DIR/job2/target/energy-job2.jar"
    JAR3="$BASE_DIR/job3/target/energy-job3.jar"

# ════════════════════════════════════════════════════════════════════════════
# MODE JAVAC (fallback)
# ════════════════════════════════════════════════════════════════════════════
else

    echo ""
    echo -e "${JAUNE}[Compilation] javac (sans Maven)...${RESET}"
    export HADOOP_CLASSPATH=$(hadoop classpath)
    BUILD="$BASE_DIR/build"

    rm -rf "$BUILD" && mkdir -p "$BUILD"
    javac -encoding UTF-8 -classpath "$HADOOP_CLASSPATH" -d "$BUILD" "$BASE_DIR/job1/src/main/java/"*.java
    jar cf "$BASE_DIR/job1-energy.jar" -C "$BUILD" .
    echo -e "${VERT}✓ Job 1 compilé${RESET}"

    rm -rf "$BUILD" && mkdir -p "$BUILD"
    javac -encoding UTF-8 -classpath "$HADOOP_CLASSPATH" -d "$BUILD" "$BASE_DIR/job2/src/main/java/"*.java
    jar cf "$BASE_DIR/job2-energy.jar" -C "$BUILD" .
    echo -e "${VERT}✓ Job 2 compilé${RESET}"

    rm -rf "$BUILD" && mkdir -p "$BUILD"
    javac -encoding UTF-8 -classpath "$HADOOP_CLASSPATH" -d "$BUILD" "$BASE_DIR/job3/src/main/java/"*.java
    jar cf "$BASE_DIR/job3-energy.jar" -C "$BUILD" .
    echo -e "${VERT}✓ Job 3 compilé${RESET}"

    JAR1="$BASE_DIR/job1-energy.jar"
    JAR2="$BASE_DIR/job2-energy.jar"
    JAR3="$BASE_DIR/job3-energy.jar"

fi

# ════════════════════════════════════════════════════════════════════════════
# EXÉCUTION (identique quel que soit le mode de compilation)
# ════════════════════════════════════════════════════════════════════════════

echo ""
echo -e "${BLEU}[Job 1] Comptage par type de propriété et par année...${RESET}"
hdfs dfs -rm -r /user/root/energy/output_job1 2>/dev/null || true
hadoop jar "$JAR1" EnergyDriver "$HDFS_INPUT" /user/root/energy/output_job1
echo -e "${VERT}✓ Job 1 terminé${RESET}"
echo "  Extrait :"
hdfs dfs -cat /user/root/energy/output_job1/part-r-00000 | head -12

echo ""
echo -e "${BLEU}[Job 2] Moyenne Site EUI par Community Area...${RESET}"
hdfs dfs -rm -r /user/root/energy/output_job2 2>/dev/null || true
hadoop jar "$JAR2" AvgEUIDriver "$HDFS_INPUT" /user/root/energy/output_job2
echo -e "${VERT}✓ Job 2 terminé${RESET}"
echo "  Extrait :"
hdfs dfs -cat /user/root/energy/output_job2/part-r-00000 | head -10

echo ""
echo -e "${BLEU}[Job 3] Top 10 bâtiments les plus polluants (GHG)...${RESET}"
hdfs dfs -rm -r /user/root/energy/output_job3 2>/dev/null || true
hadoop jar "$JAR3" TopNDriver "$HDFS_INPUT" /user/root/energy/output_job3
echo -e "${VERT}✓ Job 3 terminé${RESET}"
echo ""
echo "  === TOP 10 BÂTIMENTS LES PLUS POLLUANTS ==="
hdfs dfs -cat /user/root/energy/output_job3/part-r-00000

echo ""
echo -e "${BLEU}═══════════════════════════════════════════════════════${RESET}"
echo -e "${VERT}  TOUS LES JOBS TERMINÉS !${RESET}"
echo -e "${BLEU}═══════════════════════════════════════════════════════${RESET}"
echo "  Suivi YARN → http://localhost:8088"

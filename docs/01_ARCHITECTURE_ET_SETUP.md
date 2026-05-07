# 01 — Architecture et Mise en Route du Cluster

---

## Qu'est-ce qu'on va faire dans ce document ?

On va démarrer notre cluster Hadoop dockerisé, vérifier que tous les services fonctionnent, copier le CSV dans HDFS, et s'assurer que Spark et HBase sont opérationnels. À la fin de ce document, le cluster sera 100 % prêt pour les analyses.

---

## 1. Notre Architecture Docker

On simule un vrai cluster Hadoop avec 3 machines virtuelles Docker :

```
╔══════════════════════════════════════════════════════════════════════╗
║                     NOTRE CLUSTER DOCKER                             ║
║                                                                      ║
║  ┌──────────────────────────────────────────────────────────────┐   ║
║  │                  hadoop-master                                │   ║
║  │                  IP: hadoop-master (réseau Docker: hadoop)    │   ║
║  │                                                              │   ║
║  │  Services actifs :                                           │   ║
║  │    NameNode (HDFS)      → port 9870 → http://localhost:9870  │   ║
║  │    ResourceManager (YARN)→ port 8088 → http://localhost:8088 │   ║
║  │    HMaster (HBase)      → port 16010→ http://localhost:16010 │   ║
║  │    Spark Master         → port 7077                          │   ║
║  └──────────────────┬───────────────────────────────────────────┘   ║
║                     │  Réseau Docker "hadoop"                        ║
║          ┌──────────┴──────────┐                                     ║
║          ▼                     ▼                                     ║
║  ┌───────────────┐   ┌───────────────┐                              ║
║  │hadoop-worker1 │   │hadoop-worker2 │                              ║
║  │               │   │               │                              ║
║  │ DataNode      │   │ DataNode      │  ← stockent les blocs HDFS  ║
║  │ NodeManager   │   │ NodeManager   │  ← exécutent les containers  ║
║  │               │   │               │    YARN (Mappers/Reducers)  ║
║  │ port: 8040    │   │ port: 8041    │                              ║
║  └───────────────┘   └───────────────┘                              ║
╚══════════════════════════════════════════════════════════════════════╝

  [Votre machine locale]
       │
       │  docker exec -it hadoop-master bash
       ▼
  [Terminal dans hadoop-master]
```

**Pourquoi Docker ?**
Docker nous permet de simuler un cluster multi-machines sur un seul ordinateur. Chaque conteneur est une machine virtuelle légère avec son propre système de fichiers, réseau, et processus.

---

## 2. Étapes de Démarrage

### Étape 1 — Démarrer les conteneurs Docker

Dans un terminal sur votre machine locale, depuis le dossier du projet :

```bash
# Démarrer les 3 conteneurs en arrière-plan
docker-compose up -d

# Vérifier que les 3 conteneurs sont bien démarrés (état "Up")
docker-compose ps
```

Vous devriez voir quelque chose comme :
```
NAME              IMAGE                              STATUS
hadoop-master     liliasfaxi/hadoop-cluster:latest   Up
hadoop-worker1    liliasfaxi/hadoop-cluster:latest   Up
hadoop-worker2    liliasfaxi/hadoop-cluster:latest   Up
```

Si un conteneur est en état "Exit", relancez-le avec :
```bash
docker-compose restart hadoop-master
```

### Étape 2 — Entrer dans le conteneur Master

```bash
docker exec -it hadoop-master bash
```

Vous êtes maintenant dans un terminal DANS le conteneur hadoop-master. Votre prompt change en quelque chose comme `root@hadoop-master:~#`.

### Étape 3 — Démarrer les services Hadoop

```bash
# Démarrer HDFS (NameNode + DataNodes)
/usr/local/hadoop/sbin/start-dfs.sh

# Démarrer YARN (ResourceManager + NodeManagers)
/usr/local/hadoop/sbin/start-yarn.sh
```

### Étape 4 — Vérifier les processus Java

```bash
jps
```

**Sur hadoop-master** vous devez voir :
```
XXXX NameNode          ← HDFS : gère les métadonnées
XXXX SecondaryNameNode ← HDFS : checkpoint du NameNode
XXXX ResourceManager   ← YARN : gère les ressources
XXXX Jps               ← la commande jps elle-même
```

**Sur hadoop-worker1 et hadoop-worker2** (depuis une autre fenêtre de terminal) :
```bash
docker exec -it hadoop-worker1 jps
```
Vous devez voir :
```
XXXX DataNode           ← HDFS : stocke les blocs
XXXX NodeManager        ← YARN : exécute les containers
XXXX Jps
```

**Si un processus manque**, cherchez l'erreur dans les logs :
```bash
# Logs du NameNode
cat /usr/local/hadoop/logs/hadoop-root-namenode-hadoop-master.log | tail -50
```

### Étape 5 — Vérifier les interfaces Web

Ouvrez un navigateur sur votre machine locale :

| Interface | URL | Ce qu'on vérifie |
|-----------|-----|-----------------|
| HDFS | http://localhost:9870 | Onglet "Datanodes" → doit montrer 2 nœuds actifs |
| YARN | http://localhost:8088 | Onglet "Nodes" → doit montrer 2 nœuds actifs |

---

## 3. Copier le CSV dans HDFS

Le CSV se trouve sur votre machine locale. Il faut d'abord le copier dans le conteneur Master, puis le mettre dans HDFS.

### Depuis votre machine locale (PAS dans le conteneur) :

```bash
# Copier le CSV depuis votre machine locale vers le conteneur
docker cp data/Chicago_Energy_Benchmarking_20260507.csv hadoop-master:/root/Chicago_Energy_Benchmarking.csv
```

### Depuis le conteneur hadoop-master :

```bash
# Créer les dossiers dans HDFS
hdfs dfs -mkdir -p /user/root/energy/input

# Copier le CSV dans HDFS
hdfs dfs -put /root/Chicago_Energy_Benchmarking.csv /user/root/energy/input/

# Vérifier que le fichier est bien dans HDFS
hdfs dfs -ls /user/root/energy/input/
```

Vous devez voir :
```
Found 1 items
-rw-r--r--   3 root supergroup   XXXXXX YYYY-MM-DD HH:MM /user/root/energy/input/Chicago_Energy_Benchmarking.csv
```

Le `3` après `-rw-r--r--` indique le facteur de réplication (3 copies).

```bash
# Vérifier la taille et les blocs
hdfs fsck /user/root/energy/input/Chicago_Energy_Benchmarking.csv -files -blocks
```

---

## 4. Démarrage de Spark

```bash
# Mode interactif PySpark (Python)
pyspark --master local[*]

# Mode interactif Spark Shell (Scala)
spark-shell --master local[*]

# L'option --master local[*] = utiliser tous les cœurs CPU disponibles
# Pour utiliser YARN : --master yarn
```

**Vérification dans PySpark** :
```python
# Dans le shell pyspark, taper :
spark.version
# Doit afficher : '3.5.0'

# Tester la lecture du CSV
df = spark.read.csv("hdfs:///user/root/energy/input/Chicago_Energy_Benchmarking.csv",
                    header=True, inferSchema=True)
df.count()
# Doit afficher : 28329
```

Pour quitter : `exit()` ou Ctrl+D.

---

## 5. Démarrage de HBase

```bash
# Démarrer HBase (depuis hadoop-master)
start-hbase.sh

# Vérifier les processus HBase
jps
# Doit maintenant inclure : HMaster, HRegionServer
```

**Ouvrir le shell HBase** :
```bash
hbase shell
```

Vous entrez dans un shell interactif HBase. Pour tester :
```
hbase shell> list
# Affiche les tables existantes (vide au début)

hbase shell> status
# Affiche l'état du cluster HBase

hbase shell> exit
```

**Interface web HBase** : http://localhost:16010
Vous y verrez les Region Servers actifs et les tables existantes.

---

## 6. Script d'Automatisation Complet

Le fichier `scripts/start_cluster.sh` automatise tout ce qui précède.

**Depuis votre machine locale** :
```bash
# Rendre le script exécutable
chmod +x scripts/start_cluster.sh

# Démarrer tout le cluster
./scripts/start_cluster.sh
```

Ce script :
1. Démarre les conteneurs Docker
2. Attend que le réseau soit prêt
3. Lance HDFS et YARN
4. Lance HBase
5. Copie et charge le CSV dans HDFS
6. Vérifie que tout est opérationnel

---

## Récapitulatif des commandes de base

```bash
# ─────── Depuis votre machine locale ───────
docker-compose up -d                    # Démarrer le cluster
docker-compose ps                       # Vérifier l'état
docker exec -it hadoop-master bash      # Entrer dans le master
docker-compose down                     # Arrêter le cluster

# ─────── Depuis hadoop-master ───────
start-dfs.sh                            # Démarrer HDFS
start-yarn.sh                           # Démarrer YARN
start-hbase.sh                          # Démarrer HBase
stop-hbase.sh                           # Arrêter HBase
stop-yarn.sh                            # Arrêter YARN
stop-dfs.sh                             # Arrêter HDFS
jps                                     # Voir les processus Java actifs

# ─────── HDFS ───────
hdfs dfs -ls /chemin/                   # Lister
hdfs dfs -mkdir -p /chemin/             # Créer dossier
hdfs dfs -put fichier /hdfs/chemin/     # Upload
hdfs dfs -get /hdfs/chemin fichier      # Download
hdfs dfs -cat /hdfs/chemin/fichier      # Afficher
hdfs dfs -rm -r /hdfs/chemin/           # Supprimer
hdfs dfs -du -h /hdfs/chemin/           # Taille

# ─────── YARN ───────
yarn application -list                  # Jobs en cours
yarn logs -applicationId app_XXX        # Logs d'un job

# ─────── Spark ───────
pyspark --master local[*]               # Shell PySpark
spark-submit script.py                  # Exécuter un script
spark-submit --master yarn script.py    # Sur YARN

# ─────── HBase ───────
hbase shell                             # Shell interactif
```

---

## Ce qu'il faut retenir

- Le cluster est composé de **1 master** (cerveau) et **2 workers** (muscles).
- L'ordre de démarrage est important : **HDFS → YARN → HBase**.
- **`jps`** est votre meilleur ami pour vérifier que tous les processus Java sont actifs.
- Le CSV doit être dans **HDFS** pour que Hadoop et Spark puissent le lire en distribué.
- Les interfaces web (ports 9870, 8088, 16010) permettent de surveiller le cluster visuellement.

---

*Document précédent → [00_INTRODUCTION_BIGDATA.md](00_INTRODUCTION_BIGDATA.md)*
*Document suivant → [02_COMPRENDRE_LE_DATASET.md](02_COMPRENDRE_LE_DATASET.md)*

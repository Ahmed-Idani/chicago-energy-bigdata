# 05 — Section 3 : HBase + Visualisation

---

## Avant de commencer — La théorie qu'il faut comprendre

Ce document est structuré en deux parties. La **Partie A** couvre HBase : pourquoi les bases NoSQL existent, comment HBase fonctionne de l'intérieur (architecture, LSM tree, WAL), et comment concevoir un bon Row Key. La **Partie B** couvre la visualisation : quels graphiques choisir, pourquoi, et comment les interpréter. La connexion entre les deux et avec le reste du pipeline est expliquée en fin de document.

---

# PARTIE A — HBASE

---

# PARTIE THÉORIE HBASE

---

## 1. Le besoin de NoSQL — Pourquoi les bases SQL ne suffisent pas

### 1.1 Les limites des bases relationnelles

Les bases SQL (MySQL, PostgreSQL, Oracle) ont révolutionné l'informatique dans les années 1970. Elles reposent sur le **modèle relationnel** : des tables avec des colonnes typées, des relations entre tables via des clés étrangères, et un langage d'interrogation puissant (SQL).

Elles excellent pour :
- Des datasets structurés de taille raisonnable (< quelques dizaines de millions de lignes)
- Des transactions complexes avec rollback
- Des requêtes ad hoc complexes (JOIN sur plusieurs tables)

Mais elles montrent leurs limites face au Big Data :

```
Problème 1 — Scalabilité horizontale
  MySQL peut scaler verticalement (un serveur plus puissant)
  → coût exponentiel, limite physique
  Hadoop/HBase scale horizontalement (ajouter des machines)
  → coût linéaire, limite théoriquement infinie

Problème 2 — Schéma fixe
  ALTER TABLE sur une table de 500 millions de lignes
  → plusieurs heures de downtime
  HBase : ajout de colonnes sans modification du schéma
  → instantané

Problème 3 — Accès à une ligne sur des milliards
  MySQL sans index → scan table entière → secondes ou minutes
  MySQL avec index → quelques millisecondes, mais index = mémoire
  HBase → 1-5 ms sur des milliards de lignes, par design

Problème 4 — Données sparse (creuses)
  MySQL : une colonne NULL prend quand même de l'espace (selon le moteur)
  HBase : une cellule vide n'existe simplement pas → pas d'espace utilisé
```

### 1.2 Le mouvement NoSQL (2007-2010)

Le terme **NoSQL** (Not Only SQL) est apparu vers 2009 pour désigner une nouvelle génération de bases de données conçues pour les données massives. Trois projets ont déclenché ce mouvement :

```
2006 : Google publie Bigtable
       "A Distributed Storage System for Structured Data"
       → L'ancêtre direct de HBase

2007 : Amazon publie Dynamo
       "Amazon's Highly Available Key-value Store"
       → L'ancêtre de Cassandra, DynamoDB

2009 : Apache lance HBase
       Implémentation open-source de Bigtable sur Hadoop
```

### 1.3 Les 4 familles NoSQL

| Famille | Exemples | Modèle | Cas d'usage |
|---|---|---|---|
| **Clé-Valeur** | Redis, DynamoDB | `clé → valeur opaque` | Cache, sessions, données simples |
| **Colonne-orienté** | HBase, Cassandra | `clé → colonnes dynamiques` | Analytics, IoT, séries temporelles |
| **Document** | MongoDB, CouchDB | `clé → document JSON/BSON` | Profils utilisateurs, catalogues |
| **Graphe** | Neo4j, JanusGraph | `nœuds + arêtes typés` | Réseaux sociaux, recommandations |

**HBase appartient à la famille colonne-orienté**. C'est la base idéale pour les données que l'on accède par identifiant unique avec un besoin de débit très élevé.

---

## 2. Le Théorème CAP

### 2.1 Le principe

Le théorème CAP (Brewer, 2000) dit qu'un système distribué **ne peut garantir que 2 propriétés sur 3** simultanément :

```
┌─────────────────────────────────────────────────────────────────┐
│                       THÉORÈME CAP                               │
│                                                                  │
│                    C — Cohérence                                 │
│                   (Consistency)                                  │
│                   "Tous les nœuds                                │
│                    voient la même                                │
│                    donnée en même temps"                         │
│                         /\                                       │
│                        /  \                                      │
│                       /    \                                     │
│                      /  ???  \                                   │
│                     /──────────\                                 │
│    A — Disponibilité            P — Tolérance aux partitions     │
│   (Availability)               (Partition Tolerance)             │
│   "Chaque requête               "Le système continue             │
│    reçoit une réponse"           même si des nœuds               │
│                                  se déconnectent"                │
└─────────────────────────────────────────────────────────────────┘

MySQL / PostgreSQL : CP  → Cohérence + Tolérance aux partitions
HBase              : CP  → Cohérence + Tolérance aux partitions
Cassandra          : AP  → Disponibilité + Tolérance aux partitions
Redis (cluster)    : CP  → Cohérence + Tolérance aux partitions
```

**HBase choisit CP** : si une partition réseau survient, HBase peut refuser certaines lectures/écritures pour garantir que les données lues sont toujours cohérentes. On ne lira jamais une valeur obsolète.

### 2.2 ACID vs BASE

Les bases SQL suivent le modèle **ACID** :
- **A**tomicity : une transaction réussit en entier ou échoue en entier
- **C**onsistency : les contraintes sont toujours respectées
- **I**solation : les transactions concurrentes ne s'interfèrent pas
- **D**urability : les données committées survivent aux pannes

Les bases NoSQL comme HBase suivent souvent le modèle **BASE** :
- **B**asically **A**vailable : le système répond toujours (éventuellement)
- **S**oft state : l'état peut changer sans intervention (propagation)
- **E**ventually consistent : les données deviendront cohérentes... éventuellement

HBase, étant CP, offre une cohérence forte : une écriture est soit visible sur tous les RegionServers, soit invisible. Pas d'état intermédiaire.

---

## 3. Architecture HBase — Les composants internes

### 3.1 Vue d'ensemble

```
┌──────────────────────────────────────────────────────────────────────┐
│                       ARCHITECTURE HBASE                              │
│                                                                       │
│  ┌────────────────────────────────────────────────────────────────┐  │
│  │                         HMASTER                                 │  │
│  │  (tourne sur hadoop-master)                                     │  │
│  │                                                                  │  │
│  │  • Gère les métadonnées des tables (schéma, column families)    │  │
│  │  • Assigne les Regions aux RegionServers                        │  │
│  │  • Surveille les RegionServers (via ZooKeeper)                  │  │
│  │  • Déclenche les splits et compactions                          │  │
│  │  • Ne sert PAS les lectures/écritures directement               │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                │                                      │
│             ┌──────────────────┼──────────────────┐                  │
│             ▼                  ▼                  ▼                  │
│  ┌──────────────────┐ ┌──────────────────┐ ┌──────────────────┐      │
│  │  REGIONSERVER 1  │ │  REGIONSERVER 2  │ │  REGIONSERVER 3  │      │
│  │  (Worker 1)      │ │  (Worker 2)      │ │  ...             │      │
│  │                  │ │                  │ │                  │      │
│  │ ┌─────────────┐  │ │ ┌─────────────┐  │ │ ┌─────────────┐  │      │
│  │ │  Region 1   │  │ │ │  Region 2   │  │ │ │  Region 3   │  │      │
│  │ │ (lignes     │  │ │ │ (lignes     │  │ │ │ (lignes     │  │      │
│  │ │  A → M)     │  │ │ │  M → Z)     │  │ │ │  tables 2)  │  │      │
│  │ └─────────────┘  │ │ └─────────────┘  │ │ └─────────────┘  │      │
│  └──────────────────┘ └──────────────────┘ └──────────────────┘      │
│                                │                                      │
│  ┌─────────────────────────────▼────────────────────────────────┐    │
│  │                        ZOOKEEPER                              │    │
│  │  "Le coordinateur distribué"                                  │    │
│  │  • Garde la liste des RegionServers actifs                    │    │
│  │  • Localise la table META (qui dit quelle Region est où)      │    │
│  │  • Détecte les pannes HMaster (élit un nouveau master)        │    │
│  └──────────────────────────────────────────────────────────────┘    │
│                                │                                      │
│  ┌─────────────────────────────▼────────────────────────────────┐    │
│  │                          HDFS                                  │    │
│  │  • Stocke les HFiles (données persistantes)                   │    │
│  │  • Stocke les WAL (Write-Ahead Logs)                          │    │
│  │  • HBase ne gère pas le stockage physique — HDFS le fait      │    │
│  └──────────────────────────────────────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────┘
```

### 3.2 ZooKeeper — Le coordinateur

ZooKeeper est un service de coordination distribué. Dans HBase, il joue 3 rôles :

1. **Service de découverte** : quand un client veut lire une donnée, il demande d'abord à ZooKeeper "où est la table META ?" La table META contient l'adresse de toutes les Regions.

2. **Détecteur de pannes** : chaque RegionServer envoie un heartbeat à ZooKeeper. Si un RegionServer ne répond plus, ZooKeeper notifie le HMaster qui réassigne les Regions.

3. **Election de leader** : si le HMaster principal tombe, ZooKeeper élit automatiquement le HMaster standby.

### 3.3 Regions — Le sharding de HBase

Une **Region** est un sous-ensemble continu de lignes d'une table, défini par un intervalle de Row Keys.

```
Table energy_benchmarking avec 100 000 lignes :

Region 1 : Row Keys "2014_..." → "2018_..."  (sur Worker 1)
Region 2 : Row Keys "2018_..." → "2021_..."  (sur Worker 2)
Region 3 : Row Keys "2021_..." → "2023_..."  (sur Worker 1)
```

Quand une Region dépasse ~10 Go (configurable), HBase la **split** automatiquement en deux Regions, et les redistribue sur les RegionServers disponibles. C'est le mécanisme d'auto-scaling de HBase.

**Pourquoi les Row Keys sont triées lexicographiquement :**

```
"2022_101234" vient avant "2022_101235" (ordre alphabétique)
→ Toutes les lignes de 2022 sont physiquement adjacentes
→ Un scan de 2022 lit des blocs contigus sur disque
→ Très efficace (lecture séquentielle >> lecture aléatoire)
```

---

## 4. Le Chemin d'une Écriture dans HBase — LSM Tree

### 4.1 Vue d'ensemble du chemin d'écriture

```
CLIENT                REGIONSERVER              HDFS
  │                        │                     │
  │  put("2022_101722",    │                     │
  │      {"info:name":     │                     │
  │       "500 W Monroe"}) │                     │
  │─────────────────────→  │                     │
  │                        │                     │
  │                        │  1. WAL : écriture  │
  │                        │     séquentielle du  │
  │                        │     log             │
  │                        │────────────────────→│
  │                        │                     │  ← WAL écrit dans HDFS
  │                        │                     │    (durabilité garantie)
  │                        │                     │
  │                        │  2. MemStore : la   │
  │                        │     donnée est mise  │
  │                        │     en mémoire RAM  │
  │                        │     (rapide)        │
  │                        │                     │
  │  OK (acquittement)     │                     │
  │←─────────────────────  │                     │
  │                        │                     │
  │                        │  (en arrière-plan)  │
  │                        │  3. Flush : quand   │
  │                        │     MemStore est    │
  │                        │     plein → écriture │
  │                        │     HFile sur HDFS  │
  │                        │────────────────────→│
```

### 4.2 Le WAL (Write-Ahead Log)

Le WAL est un journal séquentiel de toutes les opérations d'écriture. Il est écrit **avant** que la donnée soit mise en mémoire.

**Pourquoi c'est nécessaire** : le MemStore est en RAM. Si le RegionServer tombe avant que les données soient flushées sur disque, les données RAM seraient perdues. Le WAL, lui, est dans HDFS (persistant). Au redémarrage, HBase rejoue le WAL pour reconstruire l'état du MemStore.

```
Scénario de panne :
  Heure 10:00 → WAL écrit 5000 puts
  Heure 10:05 → MemStore flushé en HFile (WAL peut être archivé)
  Heure 10:07 → WAL écrit 2000 puts supplémentaires
  Heure 10:08 → RegionServer TOMBE (crash)
  
  Redémarrage HBase :
    → Rejoue le WAL depuis la dernière checkpoint (Heure 10:05)
    → Récupère les 2000 puts perdus
    → Aucune donnée perdue
```

### 4.3 Le MemStore

Le MemStore est un **buffer en mémoire RAM** par Column Family. Les données y sont stockées triées par Row Key.

Quand le MemStore atteint ~64 Mo (configurable), il est **flushé** (déversé) sur disque sous forme d'un **HFile**.

```
MemStore (RAM) :
  "2022_101234" → {info:name="500 W Monroe", energy:site_eui="85.5"}
  "2022_201456" → {info:name="Rush Hospital", energy:site_eui="350.2"}
  ...
  [64 Mo atteints]
  → Flush → HFile sur HDFS
```

### 4.4 Les HFiles et la Compaction

Chaque flush crée un nouveau HFile. Avec le temps, une Region accumule de nombreux HFiles.

```
Après 10 flushes :
  HFile 1 : lignes 2014_... → 2015_... (64 Mo)
  HFile 2 : lignes 2015_... → 2016_... (64 Mo)
  HFile 3 : lignes 2016_... → 2017_... (64 Mo)
  ...
  HFile 10 : lignes 2022_... → 2023_... (64 Mo)
```

Pour lire la ligne `2022_101722`, HBase devrait consulter les 10 HFiles. C'est lent. HBase résout ça avec la **compaction** :

**Minor Compaction** : fusionne quelques petits HFiles en un plus grand (en arrière-plan, pas d'interruption).

**Major Compaction** : fusionne TOUS les HFiles d'une Region en un seul et supprime les cellules obsolètes/supprimées. Coûteux, planifié la nuit.

```
Après Major Compaction :
  HFile unique : toutes les lignes de la Region (640 Mo)
  → Une seule lecture suffit pour n'importe quelle ligne
```

### 4.5 Le LSM Tree — Log-Structured Merge-Tree

L'ensemble WAL + MemStore + HFiles + Compaction forme un **LSM Tree** (Log-Structured Merge-Tree). C'est le modèle de stockage de nombreuses bases modernes (HBase, Cassandra, LevelDB, RocksDB).

```
LSM Tree résumé :
  Écriture → WAL (durabilité) + MemStore (rapidité)
  Lecture  → MemStore d'abord → puis HFiles (du plus récent au plus ancien)
  Fond     → Compaction (merge des HFiles pour optimiser les lectures)

Avantages :
  ✓ Écriture très rapide (séquentielle WAL + RAM)
  ✓ Lecture acceptable (MemStore en premier, HFiles triés)
  ✓ Économe en I/O disque

Inconvénients :
  ✗ Lecture peut consulter plusieurs HFiles (avant compaction)
  ✗ Compaction consomme des I/O disque périodiquement
```

---

## 5. Le Modèle de Données HBase

### 5.1 Les 5 dimensions d'une cellule HBase

Une cellule HBase est identifiée par **5 coordonnées** :

```
Table
  └─ Row Key (ex: "2022_101722")
       └─ Column Family (ex: "energy")
            └─ Column Qualifier (ex: "site_eui")
                 └─ Timestamp (version)
                      └─ Valeur (ex: "85.5")
```

### 5.2 Comparaison avec SQL

| Concept SQL | Équivalent HBase | Différence clé |
|---|---|---|
| Table | Table | Identique |
| Clé primaire | Row Key | Toujours trié lexicographiquement |
| Colonne | Column Family : Column Qualifier | Schéma flexible |
| `NULL` | Cellule absente | Pas d'espace gaspillé |
| Index | Pas d'index secondaire natif | Uniquement via Row Key |
| JOIN | Pas de JOIN | Dénormalisation nécessaire |
| VARCHAR, INT... | `bytes` | HBase ne connaît pas les types |

### 5.3 Sparse Storage — Les cellules absentes

Un bâtiment peut ne pas avoir de Score ENERGY STAR. En SQL, cette cellule contiendrait NULL et occuperait de la place. Dans HBase, la cellule n'existe pas du tout.

```
Bâtiment 2022_101722 :
  info:name     = "500 W Monroe"
  energy:site_eui = "85.5"
  energy:star_score = "72"
  emissions:ghg_total = "15316.5"
  location:lat  = "41.876543"

Bâtiment 2022_999999 (entrepôt sans Energy Star) :
  info:name     = "Warehouse North"
  energy:site_eui = "120.0"
  emissions:ghg_total = "28000.0"
  (star_score n'existe pas → 0 octet utilisé)
```

### 5.4 Notre schéma — Table energy_benchmarking

```
Table : energy_benchmarking
Row Key : <DataYear>_<ID>  (ex: "2022_101722")

┌──────────────────────────────────────────────────────────────────────────
│ Column Family: info
│   name       → Property Name
│   address    → Address
│   zip_code   → ZIP Code
│   community  → Community Area (UPPERCASE)
│   type       → Primary Property Type
│   floor_area → Gross Floor Area (sans virgules)
│   year_built → Year Built
│
│ Column Family: energy
│   star_score    → ENERGY STAR Score
│   elec_kbtu     → Electricity Use (kBtu)
│   gas_kbtu      → Natural Gas Use (kBtu)
│   site_eui      → Site EUI (kBtu/sq ft)
│   source_eui    → Source EUI (kBtu/sq ft)
│   site_eui_norm → Weather Normalized Site EUI
│
│ Column Family: emissions
│   ghg_total     → Total GHG Emissions (Metric Tons CO2e)
│   ghg_intensity → GHG Intensity (kg CO2e/sq ft)
│
│ Column Family: location
│   lat → Latitude
│   lon → Longitude
└──────────────────────────────────────────────────────────────────────────
```

---

## 6. Design du Row Key — La décision la plus importante

### 6.1 Pourquoi le Row Key est critique

Le Row Key est **le seul index de HBase**. Il n'y a pas d'index secondaire natif. Toute requête efficace repose sur le Row Key. Un mauvais Row Key rend HBase inutilisable.

### 6.2 Le problème du Hotspotting

Si vos Row Keys sont séquentiels (ex: 1, 2, 3, 4, ...) ou temporels (ex: timestamps), **toutes les écritures récentes vont vers la même Region** (la dernière) :

```
Row Keys temporels :
  2024-01-01_001  → Region A
  2024-01-01_002  → Region A
  2024-01-01_003  → Region A  ← toutes les nouvelles données ici
  ...

Résultat : Region A = hotspot (surchargée)
           Region B, C, D = idle (sous-utilisées)
           Le cluster n'est pas utilisé de façon équilibrée
```

### 6.3 Notre choix : `DataYear_ID`

Notre Row Key `2022_101722` est un bon compromis pour ce dataset :

```
2022_101722  → scan efficace par année (STARTROW = "2022_")
2023_101722  → même bâtiment, année différente → ligne différente

Avantages :
  ✓ Scan par année : STARTROW = "2022_", STOPROW = "2023_"
  ✓ Accès direct : get("2022_101722") en ~1ms
  ✓ Tri naturel : les années s'enchaînent dans l'ordre

Inconvénient :
  ✗ Légère hotspotting sur les nouvelles années
     (toutes les insertions 2023 vont dans la même zone)
  Solution : acceptable car les données sont chargées en batch,
             pas en streaming continu
```

### 6.4 Patterns de Row Key — Que choisir selon l'usage ?

```
Usage : accès par identifiant unique
  Row Key = ID seul ("101722")
  → get en O(1)
  ✗ Impossible de scanner par année ou par quartier

Usage : accès par année (notre cas)
  Row Key = Année_ID ("2022_101722")
  → scan par année en O(lignes de l'année)
  ✗ Ne permet pas de scanner par ID (toutes les années d'un bâtiment)

Usage : accès par bâtiment sur toutes les années
  Row Key = ID_Année ("101722_2022")
  → scan par bâtiment en O(années du bâtiment)
  ✗ Ne permet pas de scanner par année

Usage : accès par quartier + année
  Row Key = CommunityArea_Année_ID ("THE_LOOP_2022_101722")
  → scan par quartier+année
  ✗ Hotspot si certains quartiers ont beaucoup plus de bâtiments
```

**La leçon** : le Row Key doit refléter **le pattern d'accès dominant** de votre application.

---

## 7. L'API Thrift — Comment Python parle à HBase

### 7.1 Le protocole Thrift

HBase est écrit en Java. Python ne peut pas appeler directement du code Java. La solution : **Apache Thrift**, un framework de sérialisation et d'appels distants (RPC).

```
Application Python (happybase)
    │
    │  Socket TCP (port 9090)
    │  Protocole Thrift binary
    ▼
Serveur Thrift HBase (hbase thrift start &)
    │
    │  Appels Java internes
    ▼
RegionServer HBase
    │
    ▼
HDFS (HFiles)
```

`happybase` est le client Python qui parle Thrift pour vous. Vous appelez `table.put(...)` en Python, happybase sérialise la requête en Thrift binary, l'envoie sur le socket, le serveur Thrift la traduit en appel Java HBase.

### 7.2 Pourquoi pas REST ?

HBase propose aussi une API REST (port 8080). Thrift est 5-10x plus rapide car :
- Thrift = protocole binaire compact
- REST = HTTP + JSON texte = plus de données à transmettre + parsing JSON

Pour un chargement en masse (23 000 lignes), la différence est significative.

---

# PARTIE PRATIQUE HBASE

---

## 8. Commandes HBase Shell

```bash
# Démarrer le shell HBase
hbase shell
```

**Créer la table** :
```
create 'energy_benchmarking',
    {NAME => 'info',      VERSIONS => 1},
    {NAME => 'energy',    VERSIONS => 1},
    {NAME => 'emissions', VERSIONS => 1},
    {NAME => 'location',  VERSIONS => 1}

list
describe 'energy_benchmarking'
```

**Insérer et lire** :
```
# Insérer
put 'energy_benchmarking', '2022_101722', 'info:name',       '500 W Monroe'
put 'energy_benchmarking', '2022_101722', 'info:type',       'Office'
put 'energy_benchmarking', '2022_101722', 'energy:site_eui', '85.5'
put 'energy_benchmarking', '2022_101722', 'emissions:ghg_total', '15316.5'

# Lire une ligne complète
get 'energy_benchmarking', '2022_101722'

# Lire une colonne spécifique
get 'energy_benchmarking', '2022_101722', 'energy:site_eui'

# Scanner les 5 premières lignes
scan 'energy_benchmarking', {LIMIT => 5}

# Scanner tous les bâtiments de 2022
scan 'energy_benchmarking', {
    STARTROW => '2022_',
    STOPROW  => '2023_',
    LIMIT    => 20
}

# Scanner uniquement la column family energy
scan 'energy_benchmarking', {COLUMNS => ['energy'], LIMIT => 10}

# Compter les lignes (lent sur gros datasets)
count 'energy_benchmarking'
```

**Gérer la table** :
```
disable 'energy_benchmarking'
drop    'energy_benchmarking'
truncate 'energy_benchmarking'  # vider sans supprimer
```

---

## 9. Script Python — `hbase/load_data.py`

```python
#!/usr/bin/env python3
import csv, sys, time, os

try:
    import happybase
except ImportError:
    sys.exit("pip install happybase")

CSV_PATH   = "/root/Chicago_Energy_Benchmarking.csv"
TABLE_NAME = "energy_benchmarking"
BATCH_SIZE = 500
VALID      = {"Submitted", "Submitted Data"}

def enc(v):
    return v.encode() if v else b""

def strip_commas(v):
    return v.replace(",", "").strip() if v else ""

print("Connexion à HBase (Thrift)...")
try:
    conn = happybase.Connection("localhost")
    conn.open()
except Exception as e:
    sys.exit(f"Impossible de se connecter : {e}\nLancer : hbase thrift start &")

tables = [t.decode() for t in conn.tables()]
if TABLE_NAME not in tables:
    conn.create_table(TABLE_NAME, {
        "info": {}, "energy": {}, "emissions": {}, "location": {}
    })

table = conn.table(TABLE_NAME)
total = skipped = 0
start = time.time()

with open(CSV_PATH, encoding="utf-8", newline="") as f:
    reader = csv.DictReader(f)
    with table.batch(batch_size=BATCH_SIZE) as batch:
        for row in reader:
            if row.get("Reporting Status", "").strip() not in VALID:
                skipped += 1
                continue

            year = row.get("Data Year", "").strip()
            bid  = row.get("ID", "").strip()
            if not year or not bid:
                continue

            data = {
                b"info:name":       enc(row.get("Property Name", "")),
                b"info:address":    enc(row.get("Address", "")),
                b"info:zip_code":   enc(row.get("ZIP Code", "")),
                b"info:community":  enc(row.get("Community Area", "").upper()),
                b"info:type":       enc(row.get("Primary Property Type", "")),
                b"info:floor_area": enc(strip_commas(row.get("Gross Floor Area - Buildings (sq ft)", ""))),
                b"info:year_built": enc(row.get("Year Built", "")),

                b"energy:star_score":  enc(row.get("ENERGY STAR Score", "")),
                b"energy:elec_kbtu":   enc(strip_commas(row.get("Electricity Use (kBtu)", ""))),
                b"energy:gas_kbtu":    enc(strip_commas(row.get("Natural Gas Use (kBtu)", ""))),
                b"energy:site_eui":    enc(strip_commas(row.get("Site EUI (kBtu/sq ft)", ""))),
                b"energy:source_eui":  enc(strip_commas(row.get("Source EUI (kBtu/sq ft)", ""))),

                b"emissions:ghg_total":     enc(strip_commas(row.get("Total GHG Emissions (Metric Tons CO2e)", ""))),
                b"emissions:ghg_intensity": enc(strip_commas(row.get("GHG Intensity (kg CO2e/sq ft)", ""))),

                b"location:lat": enc(row.get("Latitude", "")),
                b"location:lon": enc(row.get("Longitude", "")),
            }

            batch.put(f"{year}_{bid}".encode(), {k: v for k, v in data.items() if v})
            total += 1
            if total % 1000 == 0:
                print(f"  {total:,} lignes  ({total / (time.time() - start):.0f} lignes/sec)")

elapsed = time.time() - start
print(f"\nTerminé — {total:,} insérées, {skipped:,} ignorées en {elapsed:.1f}s")
conn.close()
```

**Exécution** :
```bash
pip install happybase
hbase thrift start &
sleep 5
python3 /root/hbase/load_data.py

# Vérifier
hbase shell
count 'energy_benchmarking'
scan 'energy_benchmarking', {LIMIT => 3}
```

---

# PARTIE B — VISUALISATION

---

# PARTIE THÉORIE VISUALISATION

---

## 10. Pourquoi Visualiser — La théorie des graphiques

### 10.1 Le principe de la visualisation de données

La visualisation de données n'est pas une décoration. C'est un outil de **communication** et de **découverte**. Un tableau de 23 000 nombres ne communique rien. Un graphique bien choisi révèle immédiatement un pattern, une tendance, une anomalie.

```
Règle de base : chaque graphique répond à UNE question précise.
Avant de créer un graphique, demandez-vous :
  "Quelle question est-ce que je veux répondre ?"
```

### 10.2 Choisir le bon type de graphique

```
┌─────────────────────────────────────────────────────────────────┐
│          GUIDE DE CHOIX DU TYPE DE GRAPHIQUE                     │
│                                                                  │
│  Comparer des catégories (les types de bâtiments ont-ils des    │
│  EUI différents ?)                                              │
│  → BAR CHART (barres verticales ou horizontales)                │
│                                                                  │
│  Montrer une évolution dans le temps (l'EUI diminue-t-il ?)     │
│  → LINE CHART (courbe temporelle)                               │
│                                                                  │
│  Voir la relation entre deux variables (score ↔ émissions)      │
│  → SCATTER PLOT (nuage de points)                               │
│                                                                  │
│  Voir la distribution d'une variable (la variance de l'EUI)     │
│  → BOX PLOT (boîte à moustaches)                                │
│                                                                  │
│  Voir deux dimensions simultanément (quartier × année)          │
│  → HEATMAP (carte de chaleur)                                   │
│                                                                  │
│  Montrer des proportions (quel % de bâtiments ont soumis ?)     │
│  → PIE CHART (camembert)                                        │
└─────────────────────────────────────────────────────────────────┘
```

### 10.3 Lecture d'un Box Plot

Le box plot mérite une explication particulière car il concentre beaucoup d'information :

```
       ┌─────────────────┐
       │                 │  ← Q3 (75ème percentile)
       │      Boîte       │
  ─────┤      IQR         ├─────  ← Médiane (Q2, 50ème percentile)
       │                 │
       │                 │  ← Q1 (25ème percentile)
       └─────────────────┘
            │       │
            │       │  ← Moustaches : s'étendent jusqu'à
            │       │    Q3 + 1.5*IQR (max non-outlier)
                        et Q1 - 1.5*IQR (min non-outlier)

IQR = Interquartile Range = Q3 - Q1
     = la plage des 50% du milieu des données
     = mesure de la dispersion robuste aux outliers
```

Dans notre graphique 6 (box plot par type de propriété) :
- Une boîte haute = grande variabilité de l'EUI dans ce type
- Une médiane haute = la moitié des bâtiments de ce type sont très énergivores
- Une médiane basse = la moitié sont efficaces

---

# PARTIE PRATIQUE VISUALISATION

---

## 11. Les 6 Graphiques — Script `visualization/visualize.py`

```python
#!/usr/bin/env python3
import os, warnings
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import seaborn as sns

warnings.filterwarnings("ignore")

plt.rcParams.update({"figure.dpi": 150, "font.size": 11,
                     "axes.titlesize": 13, "axes.titleweight": "bold",
                     "figure.facecolor": "white"})

CSV     = "/root/Chicago_Energy_Benchmarking.csv"
OUT_DIR = "/root/visualization/output"
os.makedirs(OUT_DIR, exist_ok=True)

df = pd.read_csv(CSV, low_memory=False)
df = df[df["Reporting Status"].isin(["Submitted", "Submitted Data"])].copy()

NUMERIC = [
    "Site EUI (kBtu/sq ft)", "Source EUI (kBtu/sq ft)",
    "Total GHG Emissions (Metric Tons CO2e)", "GHG Intensity (kg CO2e/sq ft)",
    "ENERGY STAR Score", "Electricity Use (kBtu)", "Natural Gas Use (kBtu)",
    "Gross Floor Area - Buildings (sq ft)", "Year Built",
]
for c in NUMERIC:
    if c in df.columns:
        df[c] = pd.to_numeric(df[c].astype(str).str.replace(",", "", regex=False),
                              errors="coerce")

df["Community Area"] = df["Community Area"].str.upper().str.strip()
df_eui = df[(df["Site EUI (kBtu/sq ft)"] > 0) &
            (df["Site EUI (kBtu/sq ft)"] < 1000)].copy()

print(f"{len(df):,} lignes prêtes\n")

# ── Graphique 1 : Bar chart — EUI moyen par type de propriété ─────────────
# Question : quels types de bâtiments consomment le plus ?
# Choix bar chart horizontal : noms de types sont longs → lisibilité
stats = (df_eui.groupby("Primary Property Type")["Site EUI (kBtu/sq ft)"]
               .agg(["mean", "count"]).reset_index()
               .rename(columns={"mean": "eui", "count": "n"})
               .query("n >= 30").sort_values("eui").tail(15))

fig, ax = plt.subplots(figsize=(12, 7))
bars = ax.barh(stats["Primary Property Type"], stats["eui"],
               color=sns.color_palette("YlOrRd", len(stats)), edgecolor="white")
for b, v, n in zip(bars, stats["eui"], stats["n"]):
    ax.text(b.get_width() + 1, b.get_y() + b.get_height() / 2,
            f"{v:.1f}  (n={n})", va="center", ha="left", fontsize=9)
ax.axvline(95.7, color="navy", linestyle="--", linewidth=1.5,
           label="Moyenne dataset : 95.7 kBtu/sq ft")
ax.set_xlabel("EUI moyen (kBtu/sq ft)")
ax.set_title("Consommation Énergétique Moyenne par Type de Propriété — Chicago 2014-2023")
ax.legend(); ax.grid(axis="x", alpha=0.3); sns.despine()
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/01_eui_by_type.png", bbox_inches="tight"); plt.close()
print("  01_eui_by_type.png")

# ── Graphique 2 : Heatmap — EUI moyen par quartier × année ────────────────
# Question : y a-t-il des quartiers qui s'améliorent ou se dégradent ?
# Choix heatmap : deux dimensions simultanément (quartier + temps)
top_areas = (df_eui.groupby("Community Area")["Site EUI (kBtu/sq ft)"]
                   .count().nlargest(15).index.tolist())
pivot = (df_eui[df_eui["Community Area"].isin(top_areas) &
                df_eui["Data Year"].between(2018, 2023)]
         .groupby(["Community Area", "Data Year"])["Site EUI (kBtu/sq ft)"]
         .mean().unstack("Data Year").fillna(0))

fig, ax = plt.subplots(figsize=(12, 8))
sns.heatmap(pivot, annot=True, fmt=".0f", cmap="YlOrRd", linewidths=0.5,
            linecolor="white", cbar_kws={"label": "Site EUI (kBtu/sq ft)"}, ax=ax)
ax.set_title("Site EUI Moyen par Community Area et par Année (2018-2023)")
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/02_heatmap_eui.png", bbox_inches="tight"); plt.close()
print("  02_heatmap_eui.png")

# ── Graphique 3 : Scatter — Energy Star Score vs GHG ──────────────────────
# Question : les bâtiments bien notés émettent-ils vraiment moins de CO2 ?
# Choix scatter : relation entre deux variables continues
df_sc = df[df["ENERGY STAR Score"].notna() &
           df["Total GHG Emissions (Metric Tons CO2e)"].notna() &
           (df["Total GHG Emissions (Metric Tons CO2e)"] < 100000) &
           df["Primary Property Type"].notna()].copy()
top5 = df_sc["Primary Property Type"].value_counts().head(5).index
df_sc = df_sc[df_sc["Primary Property Type"].isin(top5)]

fig, ax = plt.subplots(figsize=(12, 7))
for i, pt in enumerate(top5):
    sub = df_sc[df_sc["Primary Property Type"] == pt]
    ax.scatter(sub["ENERGY STAR Score"], sub["Total GHG Emissions (Metric Tons CO2e)"],
               alpha=0.3, s=15, color=sns.color_palette("tab10")[i],
               label=f"{pt} (n={len(sub):,})")
x = df_sc["ENERGY STAR Score"].values
y = df_sc["Total GHG Emissions (Metric Tons CO2e)"].values
mask = ~(np.isnan(x) | np.isnan(y))
ax.plot(np.linspace(1, 100, 100),
        np.poly1d(np.polyfit(x[mask], y[mask], 1))(np.linspace(1, 100, 100)),
        "r--", linewidth=2, label="Tendance")
ax.set_xlabel("ENERGY STAR Score (100 = excellent)")
ax.set_ylabel("GHG Emissions (tCO2e)")
ax.set_title("ENERGY STAR Score vs Émissions GHG")
ax.legend(fontsize=9, markerscale=2); ax.grid(alpha=0.3); sns.despine()
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/03_scatter_star_ghg.png", bbox_inches="tight"); plt.close()
print("  03_scatter_star_ghg.png")

# ── Graphique 4 : Pie + Bar — Reporting Status ────────────────────────────
# Question : combien de bâtiments ont réellement soumis leurs données ?
# Choix pie : montrer des proportions sur un tout (100%)
# + bar chart complémentaire pour les valeurs exactes
df_all = pd.read_csv(CSV, low_memory=False)
sc = df_all["Reporting Status"].value_counts()

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))
colors = ["#2196F3", "#64B5F6", "#F44336", "#FF9800", "#9E9E9E"]
ax1.pie(sc.values, labels=sc.index, autopct="%1.1f%%",
        colors=colors[:len(sc)], startangle=90,
        wedgeprops={"linewidth": 2, "edgecolor": "white"})
ax1.set_title("Répartition des Statuts de Déclaration (28 329 bâtiments)")
bars = ax2.bar(sc.index, sc.values, color=colors[:len(sc)], edgecolor="white")
for b, v in zip(bars, sc.values):
    ax2.text(b.get_x() + b.get_width() / 2, b.get_height() + 80,
             f"{v:,}", ha="center", fontsize=9)
ax2.set_ylabel("Nombre de bâtiments")
ax2.tick_params(axis="x", rotation=30)
ax2.grid(axis="y", alpha=0.3); sns.despine(ax=ax2)
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/04_reporting_status.png", bbox_inches="tight"); plt.close()
print("  04_reporting_status.png")

# ── Graphique 5 : Line chart — Évolution temporelle ───────────────────────
# Question : la consommation énergétique de Chicago diminue-t-elle au fil du temps ?
# Choix line chart : données continues dans le temps → courbe temporelle
evo = (df_eui.groupby("Data Year")
             .agg(mean=("Site EUI (kBtu/sq ft)", "mean"),
                  median=("Site EUI (kBtu/sq ft)", "median"),
                  n=("Site EUI (kBtu/sq ft)", "count"))
             .reset_index().sort_values("Data Year"))

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(12, 8), sharex=True)
ax1.plot(evo["Data Year"], evo["mean"],   "o-", color="#2196F3", lw=2.5, ms=8, label="Moyenne")
ax1.plot(evo["Data Year"], evo["median"], "s--", color="#F44336", lw=2, ms=6, label="Médiane")
ax1.fill_between(evo["Data Year"], evo["mean"], evo["median"], alpha=0.1, color="#2196F3")
ax1.set_ylabel("Site EUI (kBtu/sq ft)")
ax1.set_title("Évolution de la Consommation Énergétique Moyenne à Chicago (2014-2023)")
ax1.legend(); ax1.grid(alpha=0.3); ax1.set_ylim(bottom=0); sns.despine(ax=ax1)
ax2.bar(evo["Data Year"], evo["n"], color="#64B5F6", edgecolor="white", alpha=0.8)
for _, r in evo.iterrows():
    ax2.text(r["Data Year"], r["n"] + 30, f"{r['n']:,}", ha="center", fontsize=8)
ax2.set_ylabel("Bâtiments déclarés")
ax2.set_xlabel("Année")
ax2.grid(axis="y", alpha=0.3); sns.despine(ax=ax2)
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/05_trend.png", bbox_inches="tight"); plt.close()
print("  05_trend.png")

# ── Graphique 6 : Box Plot — Distribution EUI par type ────────────────────
# Question : quelle est la variabilité de l'EUI dans chaque type de bâtiment ?
# Choix box plot : montre médiane, quartiles, et dispersion en une seule vue
top8  = df_eui["Primary Property Type"].value_counts().head(8).index.tolist()
df_bx = df_eui[df_eui["Primary Property Type"].isin(top8)]
order = (df_bx.groupby("Primary Property Type")["Site EUI (kBtu/sq ft)"]
              .median().sort_values(ascending=False).index.tolist())

fig, ax = plt.subplots(figsize=(14, 7))
sns.boxplot(data=df_bx, x="Primary Property Type", y="Site EUI (kBtu/sq ft)",
            order=order, palette="Blues", showfliers=False, ax=ax)
ax.axhline(df_eui["Site EUI (kBtu/sq ft)"].mean(), color="red", linestyle="--", lw=1.5,
           label=f"Moyenne globale : {df_eui['Site EUI (kBtu/sq ft)'].mean():.1f}")
ax.set_xlabel("Type de Propriété")
ax.set_ylabel("Site EUI (kBtu/sq ft)")
ax.set_title("Distribution de la Consommation Énergétique (Site EUI) par Type — Chicago 2014-2023")
ax.tick_params(axis="x", rotation=35)
ax.legend(); ax.grid(axis="y", alpha=0.3); sns.despine()
plt.tight_layout()
plt.savefig(f"{OUT_DIR}/06_boxplot_eui.png", bbox_inches="tight"); plt.close()
print("  06_boxplot_eui.png")

print(f"\nTous les graphiques dans {OUT_DIR}/")
```

**Exécution** :
```bash
pip install matplotlib seaborn pandas numpy
mkdir -p /root/visualization/output
python3 /root/visualization/visualize.py

# Récupérer les images (depuis votre machine locale)
docker cp hadoop-master:/root/visualization/output/ ./visualization/output/
```

---

# PARTIE C — CONNEXION AU PIPELINE

---

## 12. Comment HBase et la Visualisation s'intègrent dans le pipeline complet

```
┌──────────────────────────────────────────────────────────────────────┐
│        PIPELINE COMPLET — VUE DE HBASE ET VISUALISATION              │
│                                                                       │
│  [CSV local : data/Chicago_Energy_Benchmarking_20260507.csv]          │
│     │                                                                 │
│     │  scripts/upload_to_hdfs.sh                                      │
│     ▼                                                                 │
│  [HDFS] input/Chicago_Energy_Benchmarking.csv                         │
│     │                                                                 │
│     ├──→ [MapReduce] → output_job1, job2, job3 (agrégats dans HDFS)  │
│     │                                                                 │
│     └──→ [Spark] → parquet_clean/ (données nettoyées dans HDFS)      │
│               │                                                        │
│               │  Deux usages parallèles des données nettoyées :        │
│               │                                                        │
│  ┌────────────▼────────────────┐  ┌─────────────────────────────┐    │
│  │          HBASE               │  │       VISUALISATION          │    │
│  │                              │  │                              │    │
│  │  Charge depuis le CSV local  │  │  Charge depuis le CSV local  │    │
│  │  (hbase/load_data.py)        │  │  (visualization/visualize.py)│    │
│  │                              │  │                              │    │
│  │  Cas d'usage :               │  │  Cas d'usage :               │    │
│  │  • Requête par bâtiment ID   │  │  • Présentation des résultats│    │
│  │  • Scan par année            │  │  • 6 graphiques PNG          │    │
│  │  • API temps réel            │  │  • Rapport final             │    │
│  │  • Tableau de bord           │  │                              │    │
│  └──────────────────────────────┘  └─────────────────────────────┘    │
└──────────────────────────────────────────────────────────────────────┘
```

### Pourquoi HBase ne lit pas depuis le Parquet de Spark ?

Dans un vrai projet de production, HBase serait chargé **depuis Spark** (avec le connecteur Spark-HBase). Spark lirait le Parquet nettoyé et l'insérerait en masse dans HBase via des bulk loads HDFS → très efficace pour des milliards de lignes.

Dans notre TP, HBase charge directement le CSV pour :
1. **Simplicité** : `happybase` + CSV = moins de dépendances
2. **Pédagogie** : on voit clairement la mécanique du chargement HBase
3. **Taille du dataset** : 23 000 lignes → pas besoin d'optimiser le bulk load

### Ce que chaque outil apporte que les autres n'ont pas

```
MapReduce :
  ✓ Traitement Java bas-niveau → comprendre le paradigme distribué
  ✓ Contrôle explicite du Shuffle (Combiner, Partitioner)
  ✗ Lent, verbeux

Spark :
  ✓ Analyse riche (SQL, ML, Window Functions)
  ✓ 10-100x plus rapide que MapReduce
  ✓ Parquet optimisé pour les requêtes répétées
  ✗ Moins pédagogique pour comprendre le bas-niveau

HBase :
  ✓ Accès en <5ms par Row Key sur des millions de lignes
  ✓ Colonnes dynamiques, sparse storage
  ✗ Pas fait pour les analyses globales (utilisez Spark pour ça)

Visualisation :
  ✓ Communique les résultats à un humain
  ✗ Ne scale pas (tout en mémoire locale)
```

---

## Récapitulatif

**HBase :**
1. HBase est né de Google Bigtable (2006) — conçu pour des milliards de lignes avec accès en millisecondes.
2. Le **théorème CAP** : HBase choisit CP (Cohérence + Tolérance aux partitions).
3. Architecture : **HMaster** (métadonnées) + **RegionServers** (données) + **ZooKeeper** (coordination) + **HDFS** (stockage).
4. Chemin d'écriture : **WAL** (durabilité) → **MemStore** (rapidité) → **HFile** (persistance) → **Compaction** (optimisation lectures).
5. Ce modèle s'appelle **LSM Tree** — utilisé par HBase, Cassandra, RocksDB.
6. Le **Row Key** est la décision la plus importante : il doit refléter le pattern d'accès dominant.
7. Notre Row Key `DataYear_ID` permet des scans efficaces par année.
8. **Thrift** est le protocole qui permet à Python (happybase) de parler à HBase (Java).

**Visualisation :**
9. Chaque graphique répond à une question précise — le choix du type de graphique dépend de la question.
10. **Box plot** = médiane + quartiles + dispersion en une seule vue.
11. **Heatmap** = deux dimensions simultanément (quartier × temps).
12. HBase et la Visualisation sont les deux consommateurs finals du pipeline — l'un pour les applications temps réel, l'autre pour la communication des résultats.

---

*Document précédent → [04_SECTION2_SPARK.md](04_SECTION2_SPARK.md)*
*Document suivant → [06_SYNTHESE_ET_CONCLUSION.md](06_SYNTHESE_ET_CONCLUSION.md)*

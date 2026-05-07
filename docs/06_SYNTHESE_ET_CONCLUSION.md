# 06 — Synthèse et Conclusion

---

## Qu'est-ce qu'on a accompli dans ce TP ?

On a construit un pipeline Big Data complet sur un dataset réel de 28 329 enregistrements couvrant 10 années de données énergétiques des bâtiments de Chicago. On a utilisé 3 outils majeurs de l'écosystème Hadoop, chacun dans son rôle optimal.

---

## 1. Tableau Récapitulatif des Outils

| Outil | Rôle dans notre TP | Avantages | Limites |
|-------|-------------------|-----------|---------|
| **HDFS** | Stockage distribué du CSV (28 Mo) et des résultats | Tolérance aux pannes, réplication × 3, accessible par tous les autres outils | Pas fait pour l'accès ligne par ligne, lecture séquentielle uniquement |
| **MapReduce** | Batch processing : comptage, moyennes, Top-N | Fiable, scalable à l'infini, bien adapté aux traitements simples | Lent (lecture/écriture disque entre chaque étape), code verbose (Java) |
| **YARN** | Allocation CPU/RAM pour MapReduce et Spark | Partage équitable des ressources du cluster | Overhead de gestion pour les petits jobs |
| **Spark** | Analyses interactives, SQL, corrélations | 10-100x plus rapide que MapReduce (RAM), API Python riche, SQL intégré | Gourmand en RAM (problème si cluster petit), overhead pour les très petits datasets |
| **HBase** | Stockage NoSQL pour accès rapide à une ligne | 1-5 ms par accès, colonnes dynamiques, milliards de lignes | Pas de JOIN, pas de SQL natif, design du Row Key critique |
| **Python/Pandas** | Visualisation des résultats | Simple, bibliothèques riches (matplotlib, seaborn) | Tourne sur une seule machine (pas distribué) |

---

## 2. Le Pipeline Big Data que nous avons construit

```
╔════════════════════════════════════════════════════════════════════════╗
║           PIPELINE COMPLET — CHICAGO ENERGY BENCHMARKING              ║
║                                                                        ║
║  [CSV Local]                                                           ║
║       │                                                                ║
║       │  docker cp + hdfs dfs -put                                     ║
║       ▼                                                                ║
║  ┌──────────────────────────────────────────────────────┐             ║
║  │                      HDFS                             │             ║
║  │  /user/root/energy/input/Chicago_Energy_Benchmarking  │             ║
║  │  /user/root/energy/parquet_clean/  (après Spark)      │             ║
║  └────────────┬─────────────────────┬────────────────────┘             ║
║               │                     │                                  ║
║         ┌─────▼──────┐       ┌──────▼──────┐                          ║
║         │ MapReduce  │       │    Spark     │                          ║
║         │            │       │              │                          ║
║         │ Job1: comp.│       │ Nettoyage    │                          ║
║         │ Job2: moy. │       │ → Parquet    │                          ║
║         │ Job3: Top10│       │ SQL analyses │                          ║
║         └─────┬──────┘       └──────┬───────┘                         ║
║               │                     │                                  ║
║               └──────────┬──────────┘                                  ║
║                          │                                             ║
║                    ┌─────▼──────┐                                      ║
║                    │   HBase    │                                       ║
║                    │ Table:     │                                       ║
║                    │ energy_    │                                       ║
║                    │ benchmarking│                                      ║
║                    └─────┬──────┘                                      ║
║                          │                                             ║
║                    ┌─────▼──────┐                                      ║
║                    │Visualisation│                                      ║
║                    │ 6 graphiques│                                      ║
║                    │  PNG        │                                      ║
║                    └────────────┘                                      ║
╚════════════════════════════════════════════════════════════════════════╝
```

---

## 3. Résultats Clés Découverts

Ces insights sont tirés de l'analyse réelle des 28 329 enregistrements du dataset.

### 3.1 Les Data Centers et Hôpitaux dominent les émissions

Les 10 plus gros émetteurs de GHG sont exclusivement des Data Centers et des hôpitaux. Le bâtiment le plus polluant (**Digital Lakeside**, un Data Center) émet **185 162 tonnes de CO₂e par an** — soit l'équivalent de ~40 000 voitures sur une année.

**Implication** : Les politiques de réduction des émissions devraient cibler en priorité ce secteur plutôt que les logements.

### 3.2 Taux de non-soumission inquiétant

**13.6%** des bâtiments concernés (3 867) n'ont pas soumis leurs données. C'est problématique pour la fiabilité des analyses de tendances — ces bâtiments pourraient être les plus énergivores (et donc les moins enclins à déclarer).

### 3.3 Consommation moyenne stable malgré le programme

La consommation moyenne (Site EUI) ne montre pas de baisse spectaculaire sur 2014-2023. Cela suggère que les programmes d'incitation ont eu un effet limité, ou que les bâtiments les plus récents (plus efficaces) compensent les anciens.

### 3.4 Qualité des données très variable

- **99.7%** des valeurs de la colonne "All Other Fuel Use" sont manquantes → colonne inutilisable.
- **85.7%** de valeurs manquantes pour "Water Use" → analyse eau impossible.
- Les colonnes clés (Site EUI, GHG Emissions) ont ~20% de manquants.

**Leçon** : La qualité des données est souvent le plus grand défi du Big Data — pas la technologie.

### 3.5 Le type de bâtiment est le meilleur prédicteur de consommation

Les Community Areas avec les EUI les plus élevés (HERMOSA, PULLMAN, DOUGLAS) ont des bâtiments industriels ou médicaux. C'est le **type de bâtiment** qui explique la consommation, pas la localisation géographique.

---

## 4. Ce qu'on a Appris — Résumé Pédagogique

### Leçon 1 : Chaque outil a son rôle

Ne pas essayer d'utiliser un seul outil pour tout faire. MapReduce est excellent pour les traitements batch simples et répétables. Spark est meilleur pour l'exploration interactive. HBase est indispensable pour l'accès rapide à des lignes individuelles.

### Leçon 2 : La distribution est une solution à la scalabilité

Notre cluster avec 1 master + 2 workers est petit, mais le même code tourne sur 1000 machines. La scalabilité est **horizontale** (ajouter des machines) et non **verticale** (acheter un ordinateur plus puissant).

### Leçon 3 : Le nettoyage des données prend 80% du temps

On a passé autant de temps à comprendre et nettoyer le dataset (virgules dans les nombres, valeurs manquantes, outliers, normalisation) qu'à écrire le code d'analyse.

### Leçon 4 : Le design des clés est critique en NoSQL

Le Row Key HBase `DataYear_ID` n'est pas un détail — c'est la décision architecturale la plus importante. Un mauvais Row Key rend les scans 100x plus lents.

### Leçon 5 : La visualisation est essentielle pour communiquer

Les chiffres bruts ne parlent pas d'eux-mêmes. Un box plot ou une heatmap permettent de communiquer des insights en 5 secondes là où un tableau de chiffres prendrait 5 minutes.

---

## 5. Améliorations Possibles

### 5.1 Streaming avec Apache Kafka

Actuellement, notre analyse est **batch** (on traite tout le CSV d'un coup). En production réelle, les données arrivent en continu. On pourrait utiliser **Kafka + Spark Streaming** pour analyser chaque nouvelle déclaration dès qu'elle est soumise :

```
Nouveau rapport soumis → Kafka Topic → Spark Streaming → HBase → Dashboard temps réel
```

### 5.2 Machine Learning avec Spark MLlib

On pourrait prédire le **score ENERGY STAR** d'un bâtiment à partir de ses caractéristiques (type, surface, année de construction, localisation) sans avoir à le mesurer :

```python
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.feature import VectorAssembler

# Construire le vecteur de features
assembler = VectorAssembler(
    inputCols=["floor_area_sqft", "year_built", "electricity_kbtu", "gas_kbtu"],
    outputCol="features"
)
# Entraîner le modèle
rf = RandomForestRegressor(featuresCol="features", labelCol="energy_star_score")
```

### 5.3 Tableau de Bord Interactif

Connecter HBase à une API REST (Flask/FastAPI) et un frontend (React) pour un tableau de bord interactif permettant de :
- Rechercher un bâtiment par adresse
- Voir l'historique de sa consommation sur 10 ans
- Le comparer à la moyenne de son quartier

### 5.4 Géo-visualisation avec Leaflet.js

Nos données de latitude/longitude permettraient une carte interactive de Chicago montrant la consommation de chaque bâtiment avec un code couleur (rouge = énergivore, vert = efficace).

### 5.5 Intégration de données météo

Le dataset contient des valeurs EUI "normalisées" par la météo, mais pas les données météo brutes. En les croisant avec des données Météo de Chicago (disponibles en open data), on pourrait quantifier l'impact des hivers rigoureux sur la consommation.

---

## 6. Architecture de Production (Pour Aller Plus Loin)

Notre cluster Docker est parfait pour apprendre, mais voici à quoi ressemblerait une architecture de production réelle :

```
╔═════════════════════════════════════════════════════════════════╗
║              ARCHITECTURE DE PRODUCTION                          ║
║                                                                   ║
║  [Sources de données]                                            ║
║  API Chicago Data Portal → Kafka → HDFS (raw)                    ║
║                                                                   ║
║  [Traitement]                                                     ║
║  HDFS → Spark (nettoyage + ML) → HDFS (curated)                  ║
║  HDFS → HBase (accès rapide) → API REST                          ║
║                                                                   ║
║  [Cluster]                                                        ║
║  5-10 machines (cloud : AWS EMR, Google Dataproc, Azure HDInsight)║
║  Coût : ~500-2000 $/mois selon la taille                         ║
║                                                                   ║
║  [Monitoring]                                                     ║
║  Grafana (métriques cluster) + ELK Stack (logs)                  ║
╚═════════════════════════════════════════════════════════════════╝
```

---

## Commandes de Référence Rapide

```bash
# ─── CYCLE COMPLET DU TP ───────────────────────────────────────────

# 1. Démarrer le cluster
docker-compose up -d
docker exec -it hadoop-master bash
start-dfs.sh && start-yarn.sh && start-hbase.sh

# 2. Charger le CSV
docker cp data/Chicago_Energy_Benchmarking_20260507.csv hadoop-master:/root/Chicago_Energy_Benchmarking.csv
hdfs dfs -mkdir -p /user/root/energy/input
hdfs dfs -put /root/Chicago_Energy_Benchmarking.csv /user/root/energy/input/

# 3. MapReduce
cd /root/mapreduce
export HADOOP_CLASSPATH=$(hadoop classpath)
javac -classpath $HADOOP_CLASSPATH -d build src/*.java && jar cf energy-job1.jar -C build .
hadoop jar energy-job1.jar EnergyDriver /user/root/energy/input /user/root/energy/output_job1

# 4. Spark
spark-submit --master local[*] /root/spark/energy_analysis.py

# 5. HBase
hbase thrift start &
python3 /root/hbase/load_data.py

# 6. Visualisation
python3 /root/visualization/visualize.py

# 7. Arrêter le cluster
docker-compose down
```

---

## Ce qu'il faut retenir

| Concept | Résumé en une phrase |
|---------|---------------------|
| Big Data | Des données trop grosses pour un seul ordinateur → distribuer sur un cluster |
| HDFS | Système de fichiers distribué avec réplication pour la tolérance aux pannes |
| MapReduce | Traitement distribué en 3 phases : Map → Shuffle → Reduce |
| YARN | Chef d'orchestre qui alloue CPU et RAM aux jobs |
| Spark | MapReduce × 100 en vitesse, grâce au calcul en mémoire |
| HBase | Base NoSQL pour accéder à une ligne en 1ms sur des milliards d'enregistrements |
| Nettoyage | 80% du travail — ne jamais sous-estimer la qualité des données |
| Visualisation | Le dernier kilomètre — transformer les chiffres en insights compréhensibles |

---

**Félicitations pour avoir complété ce TP Big Data !**

Vous avez maintenant une compréhension pratique de l'écosystème Hadoop et de ses outils principaux. Les concepts vus ici — distribution, tolérance aux pannes, calcul parallèle, NoSQL — sont la base de toutes les architectures Big Data modernes.

---

*Document précédent → [05_SECTION3_HBASE_ET_VISUALISATION.md](05_SECTION3_HBASE_ET_VISUALISATION.md)*
*Retour au début → [00_INTRODUCTION_BIGDATA.md](00_INTRODUCTION_BIGDATA.md)*

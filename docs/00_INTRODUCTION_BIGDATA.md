# 00 — Introduction au Big Data

---

## Qu'est-ce qu'on va faire dans ce document ?

Avant de toucher au moindre code, on va comprendre **pourquoi** le Big Data existe, **quels problèmes** il résout, et **quels outils** on va utiliser dans ce TP. Chaque concept est expliqué avec des analogies du quotidien avant d'être formalisé.

---

## 1. C'est quoi le Big Data ?

Le terme « Big Data » désigne des ensembles de données tellement volumineux, rapides ou variés que les outils classiques (Excel, MySQL, etc.) ne peuvent plus les traiter efficacement.

On caractérise le Big Data par les **5V** :

| V | Nom | Définition | Exemple dans notre TP |
|---|-----|------------|----------------------|
| **Volume** | Taille des données | Des millions, milliards d'enregistrements | 28 329 lignes × 30 colonnes — et imaginez 100 villes pendant 20 ans |
| **Vélocité** | Vitesse de génération | Données créées en temps réel | Compteurs intelligents envoyant des mesures toutes les 15 minutes |
| **Variété** | Diversité des formats | Texte, images, JSON, CSV, flux... | Notre CSV + des PDF de rapports + des données GPS |
| **Véracité** | Qualité et fiabilité | Données incomplètes ou erronées | 85.7 % de valeurs manquantes dans la colonne Water Use |
| **Valeur** | Utilité métier | Ce qu'on tire de l'analyse | Identifier les bâtiments les plus polluants pour cibler des rénovations |

### Analogie

> Imaginez que vous devez compter tous les mots dans une bibliothèque de 10 millions de livres. Un seul bibliothécaire (votre ordinateur personnel) mettrait des années. Mais si vous divisez les livres en lots et donnez chaque lot à des milliers de bibliothécaires qui travaillent en même temps (le cluster), le travail prend quelques minutes. C'est l'idée fondamentale du Big Data : **diviser pour régner**.

---

## 2. Pourquoi les outils classiques ne suffisent pas ?

### Excel
- Limite : ~1 million de lignes. Notre dataset fait déjà 28 329 lignes — pour 50 villes américaines on serait à 1,5 million de lignes, Excel s'effondre.
- Pas de calcul distribué : tout tient sur un seul ordinateur.
- Pas adapté aux jointures complexes sur des milliards de lignes.

### MySQL / PostgreSQL
- Excellent pour des données structurées jusqu'à quelques dizaines de millions de lignes.
- Mais : un seul serveur = un seul point de panne, mise à l'échelle difficile (vertical seulement).
- Les requêtes analytiques (GROUP BY sur 100 millions de lignes) peuvent prendre des heures.
- Pas conçu pour stocker des données semi-structurées ou des colonnes dynamiques.

### La solution Big Data
Distribuer les données sur **plusieurs machines** qui travaillent **en parallèle**, avec des mécanismes de tolérance aux pannes intégrés.

---

## 3. L'écosystème Hadoop

Hadoop est un **framework open-source** (Apache Foundation) qui permet de stocker et traiter des données massives sur un cluster de machines ordinaires.

```
╔══════════════════════════════════════════════════════════════════╗
║                    ÉCOSYSTÈME HADOOP                             ║
║                                                                  ║
║  ┌─────────────────────────────────────────────────────────┐    ║
║  │                APPLICATIONS MÉTIER                       │    ║
║  │         MapReduce    Spark    HBase    Hive    Kafka      │    ║
║  └─────────────────────────────────────────────────────────┘    ║
║  ┌───────────────────────┐  ┌────────────────────────────┐      ║
║  │   YARN                │  │   HDFS                      │      ║
║  │ (Gestionnaire de      │  │ (Système de fichiers        │      ║
║  │  ressources)          │  │  distribué)                 │      ║
║  └───────────────────────┘  └────────────────────────────┘      ║
║  ┌─────────────────────────────────────────────────────────┐    ║
║  │           MACHINES PHYSIQUES (cluster)                   │    ║
║  │   [Master]    [Worker 1]    [Worker 2]    [Worker N]     │    ║
║  └─────────────────────────────────────────────────────────┘    ║
╚══════════════════════════════════════════════════════════════════╝
```

### 3.1 HDFS — Le système de fichiers distribué

**Analogie** : HDFS est comme une bibliothèque géante où chaque livre est découpé en chapitres (blocs de 128 Mo), et chaque chapitre est recopié dans 3 bibliothèques différentes de la ville. Si une bibliothèque brûle, les 2 autres ont encore le chapitre.

**Architecture** :

```
╔══════════════════════════════════════════════════════════════╗
║                    CLUSTER HDFS                              ║
║                                                              ║
║  ┌─────────────────────┐                                     ║
║  │     NAMENODE        │  ← Maître (annuaire)                ║
║  │  (hadoop-master)    │    "Le fichier Chicago.csv est       ║
║  │                     │     découpé en blocs A, B, C"       ║
║  │  Métadonnées :      │    "Bloc A → Worker1 + Worker2"     ║
║  │  - noms des fichiers│    "Bloc B → Worker2 + Worker3"     ║
║  │  - localisation des │                                     ║
║  │    blocs            │                                     ║
║  └──────────┬──────────┘                                     ║
║             │                                                ║
║    ┌────────┴────────┐                                       ║
║    ▼                 ▼                                       ║
║  ┌──────────┐  ┌──────────┐                                  ║
║  │ DATANODE │  │ DATANODE │  ← Esclaves (stockage réel)     ║
║  │ Worker 1 │  │ Worker 2 │    Contiennent les blocs réels   ║
║  │          │  │          │                                  ║
║  │ [Bloc A] │  │ [Bloc A] │  ← Bloc A répliqué sur 2 workers║
║  │ [Bloc B] │  │ [Bloc C] │                                  ║
║  └──────────┘  └──────────┘                                  ║
╚══════════════════════════════════════════════════════════════╝
```

**Concepts clés HDFS** :
- **Bloc** : unité de stockage = 128 Mo par défaut. Un fichier de 300 Mo = 3 blocs.
- **Réplication** : chaque bloc est copié 3 fois sur des machines différentes (facteur configurable).
- **NameNode** : le cerveau — il garde la carte de qui stocke quoi. S'il tombe, HDFS devient inutilisable → on le configure en HA (High Availability) en production.
- **DataNode** : les muscles — ils stockent les données réelles et envoient des "heartbeats" au NameNode toutes les 3 secondes.
- **Lecture** : le client demande au NameNode "où est mon fichier ?" → le NameNode répond "Bloc 1 est sur Worker2, Bloc 2 est sur Worker1" → le client lit directement sur les DataNodes.

**Commandes HDFS** essentielles :
```bash
hdfs dfs -ls /user/root/          # lister les fichiers
hdfs dfs -put fichier.csv /dossier/ # copier local → HDFS
hdfs dfs -get /dossier/fichier .    # copier HDFS → local
hdfs dfs -mkdir -p /dossier/sous/   # créer un répertoire
hdfs dfs -cat /fichier.txt          # afficher un fichier
hdfs dfs -rm -r /dossier/           # supprimer
```

---

### 3.2 MapReduce — Le modèle de programmation

**Analogie** : Vous voulez compter combien de fois chaque mot apparaît dans 1000 livres. Vous distribuez 10 livres à chaque assistant (Map), chaque assistant fait son décompte, puis un coordinateur rassemble tous les décomptes partiels et fait les totaux finaux (Reduce).

**Les 3 phases** :

```
DONNÉES ENTRÉE          MAP                SHUFFLE & SORT         REDUCE           SORTIE
─────────────       ──────────────        ──────────────────    ──────────       ────────
"Immeuble A         Mapper 1:             Regroupement          Reducer 1:       "Bureau: 3"
  Bureau  120"  →  (Bureau, 120)  ─┐                           (Bureau,         "Logement: 2"
                   (Bureau, 150)  ─┼─→  Bureau:  [120,150,90]  [120,150,90]) →  "Hôpital: 1"
"Immeuble B         Mapper 2:      │    Logement:[200,180]      → moy=120        ...
  Logement 200" →  (Logement,200) ─┤    Hôpital: [350]
                   (Bureau, 90)   ─┘    ...
"Immeuble C         Mapper 3:
  Hôpital  350" →  (Hôpital, 350)
  Logement 180" →  (Logement, 180)
```

**Concepts importants** :
- **Mapper** : lit une ligne, émet des paires (clé, valeur). Ex : `(type_bâtiment, Site_EUI)`.
- **Combiner** : mini-Reducer qui tourne sur chaque machine avant le transfert réseau. Réduit le trafic réseau de 10x parfois. C'est une optimisation, pas obligatoire.
- **Partitioner** : décide quel Reducer reçoit quelle clé (par défaut : hash de la clé modulo nombre de Reducers).
- **Shuffle & Sort** : phase automatique — Hadoop trie et groupe toutes les valeurs de même clé ensemble.
- **Reducer** : reçoit une clé et la liste de toutes ses valeurs, produit le résultat final.

**Exemple avec notre dataset** — Compter les bâtiments par type :
```
Entrée (une ligne du CSV):
  "2021","Drexel Building","Submitted","K-12 School","...","85.5",...

Map produit:
  ("K-12 School", 1)

Shuffle regroupe:
  ("K-12 School", [1, 1, 1, 1, ...])   ← tous les K-12 du cluster

Reduce calcule:
  ("K-12 School", 3503)
```

---

### 3.3 YARN — Le gestionnaire de ressources

**Analogie** : YARN est comme un chef de chantier. Les ouvriers (MapReduce, Spark) lui demandent des ressources (CPU, RAM), il les alloue sur les machines disponibles, et surveille que tout se passe bien.

```
╔════════════════════════════════════════════════════════╗
║                      YARN                              ║
║                                                        ║
║  ┌─────────────────────────────┐                       ║
║  │    ResourceManager (RM)     │  ← sur hadoop-master  ║
║  │  - Gère les ressources      │    "Qui a des CPU      ║
║  │    globales du cluster      │     disponibles ?"     ║
║  │  - Scheduler : alloue les   │                       ║
║  │    containers               │                       ║
║  └──────────────┬──────────────┘                       ║
║                 │                                      ║
║    ┌────────────┴────────────┐                         ║
║    ▼                         ▼                         ║
║  ┌──────────────┐   ┌──────────────┐                   ║
║  │ NodeManager  │   │ NodeManager  │  ← sur chaque     ║
║  │  Worker 1    │   │  Worker 2    │    worker          ║
║  │              │   │              │    "J'ai 4 CPU,    ║
║  │ [Container]  │   │ [Container]  │     8 Go RAM dispo"║
║  │ [Container]  │   │ [Container]  │                   ║
║  └──────────────┘   └──────────────┘                   ║
║                                                        ║
║  ┌─────────────────────────────┐                       ║
║  │   ApplicationMaster (AM)    │  ← lancé pour chaque  ║
║  │  - Gère UN job MapReduce    │    job                 ║
║  │    ou UNE application Spark │                       ║
║  └─────────────────────────────┘                       ║
╚════════════════════════════════════════════════════════╝
```

**Container** = une bulle d'exécution avec une allocation CPU + RAM garantie. Un Mapper tourne dans un Container, un Reducer aussi.

---

### 3.4 Apache Spark — Le moteur de calcul en mémoire

**Pourquoi Spark est-il jusqu'à 100x plus rapide que MapReduce ?**

MapReduce écrit ses résultats intermédiaires sur disque entre chaque étape. Spark les garde **en mémoire RAM**. La RAM est 100x plus rapide que le disque dur.

```
MapReduce :
  Map → [écriture HDFS] → Shuffle → [écriture HDFS] → Reduce → [écriture HDFS]
  Chaque flèche = aller-retour sur disque = lent !

Spark :
  Transformation1 → Transformation2 → Transformation3 → Action (écriture finale)
  Tout reste en RAM jusqu'à l'action finale → très rapide !
```

**Concepts Spark** :

- **RDD (Resilient Distributed Dataset)** : la brique de base. Collection d'objets distribuée sur le cluster. "Resilient" = se reconstruit automatiquement si une partition est perdue.
- **DataFrame** : RDD + schéma (comme une table SQL). API plus simple et optimisée. C'est ce qu'on utilise en pratique.
- **DAG (Directed Acyclic Graph)** : le plan d'exécution que Spark construit avant de lancer les calculs. Il optimise automatiquement l'ordre des opérations.
- **Lazy evaluation** : Spark n'exécute rien tant qu'on ne demande pas de résultat concret. `df.filter(...)` ne calcule rien → `df.filter(...).count()` déclenche le calcul.
- **Transformations** : opérations qui créent un nouveau DataFrame sans déclencher de calcul — `filter()`, `select()`, `groupBy()`, `join()`.
- **Actions** : opérations qui déclenchent le calcul — `count()`, `show()`, `collect()`, `write()`.

**Analogie pour la Lazy Evaluation** :
> C'est comme planifier un voyage. Vous pouvez écrire toutes les étapes ("aller à la gare", "prendre le train", "changer à Lyon") sans bouger. Ce n'est que quand vous dites "GO !" que vous partez vraiment. Spark fait pareil : il accumule les instructions (transformations), puis optimise le chemin le plus court, puis exécute tout en une seule passe.

---

### 3.5 HBase — La base de données NoSQL orientée colonnes

**Pourquoi HBase ?**
Quand vous avez 1 milliard de lignes et que vous devez accéder à UNE ligne en moins de 10 millisecondes, ni HDFS ni les bases SQL classiques ne peuvent le faire. HBase le peut.

**Le modèle de données HBase** :

HBase est un **tableau multi-dimensionnel trié**. La meilleure façon de le comprendre c'est par exemple :

```
Table : energy_benchmarking
──────────────────────────────────────────────────────────────────────────────
Row Key          │ Column Family: info        │ Column Family: energy
                 │ name      │ type          │ site_eui  │ star_score
─────────────────┼───────────┼───────────────┼───────────┼────────────
"2021_101722"    │ "500 W Monroe" │ "Office"  │ "85.5"    │ "72"
"2021_102345"    │ "Rush Hospital" │ "Hospital" │ "350.2"  │ "45"
"2022_101722"    │ "500 W Monroe" │ "Office"  │ "81.2"    │ "75"
──────────────────────────────────────────────────────────────────────────────
```

**Concepts clés** :
- **Row Key** : l'identifiant unique de la ligne, toujours trié lexicographiquement. Le choix du Row Key est CRITIQUE pour les performances.
- **Column Family** : groupe de colonnes déclaré à la création de la table (comme un namespace). Toutes les colonnes d'une famille sont stockées ensemble sur disque.
- **Column Qualifier** : le nom de la colonne au sein d'une famille. Peut être ajouté à tout moment sans modifier le schéma.
- **Cell** : l'intersection (Row Key, Column Family, Column Qualifier) → contient la valeur + un timestamp de version.
- **Versions** : HBase garde plusieurs versions d'une cellule par défaut. Utile pour l'historique.

**Comparaison SQL vs HBase** :

| SQL (MySQL) | HBase |
|-------------|-------|
| Schéma fixe (ALTER TABLE obligatoire) | Colonnes dynamiques (ajout sans ALTER) |
| JOIN entre tables | Pas de JOIN — tout dans une ligne |
| Indexation sur colonnes | Indexation uniquement sur Row Key |
| Adapté à < 10M lignes | Adapté à > 1 milliard de lignes |
| Requêtes SQL expressives | API scan/get/put bas niveau |

---

### 3.6 Comment ces outils travaillent ensemble

Voici le flux de données complet de notre TP :

```
╔══════════════════════════════════════════════════════════════════════════╗
║                    FLUX DE DONNÉES — NOTRE TP                            ║
║                                                                          ║
║  [CSV local]                                                             ║
║      │                                                                   ║
║      │ docker cp + hdfs dfs -put                                         ║
║      ▼                                                                   ║
║  ┌─────────────────────────────────────────────────────────┐            ║
║  │                     HDFS                                 │            ║
║  │   /user/root/energy/input/Chicago_Energy_Benchmarking.csv│            ║
║  └────────────┬──────────────────────────────┬─────────────┘            ║
║               │                              │                           ║
║               ▼                              ▼                           ║
║  ┌────────────────────────┐    ┌─────────────────────────────┐          ║
║  │    MapReduce (Java)    │    │       Spark (PySpark)        │          ║
║  │                        │    │                              │          ║
║  │  Job 1: comptage par   │    │  Nettoyage → Parquet         │          ║
║  │         type/année     │    │  Analyses SQL                │          ║
║  │  Job 2: moyenne EUI    │    │  Corrélations                │          ║
║  │         par quartier   │    │  Agrégations avancées        │          ║
║  │  Job 3: Top 10 GHG     │    │                              │          ║
║  └────────────┬───────────┘    └──────────────┬──────────────┘          ║
║               │                               │                          ║
║               ▼                               ▼                          ║
║  ┌────────────────────────────────────────────────────────┐             ║
║  │                    HBase                                │             ║
║  │      Table energy_benchmarking (accès rapide)           │             ║
║  └─────────────────────────────┬──────────────────────────┘             ║
║                                │                                         ║
║                                ▼                                         ║
║  ┌────────────────────────────────────────────────────────┐             ║
║  │               Visualisation (Python)                    │             ║
║  │     Bar chart | Heatmap | Scatter | Line chart          │             ║
║  └────────────────────────────────────────────────────────┘             ║
╚══════════════════════════════════════════════════════════════════════════╝
```

---

## 4. Les Design Patterns MapReduce

Les Design Patterns sont des **recettes éprouvées** pour résoudre des problèmes courants avec MapReduce.

### 4.1 Patron de filtrage (Filter Pattern)

**But** : Conserver uniquement les lignes qui satisfont un critère.

**Dans notre cas** : On ne veut que les bâtiments avec `Reporting Status = "Submitted"` ou `"Submitted Data"`. Les lignes "Not Submitted" n'ont pas de données énergétiques.

```
Mapper :
  Si (Reporting Status == "Submitted" OU "Submitted Data")
      émettre la ligne
  Sinon
      ne rien émettre (la ligne est "filtrée")

Reducer :
  Identité (aucun traitement supplémentaire)
```

### 4.2 Patron d'agrégation (Aggregation Pattern)

**But** : Calculer une somme, une moyenne, un comptage sur un groupe de lignes.

**Dans notre cas** : Calculer la consommation moyenne (Site EUI) par Community Area.

```
Mapper :
  Émettre (Community_Area, (Site_EUI, 1))

Combiner (optimisation !) :
  Pour chaque groupe partiel sur une machine :
  Émettre (Community_Area, (somme_locale, count_local))
  → Réduit drastiquement le trafic réseau !

Reducer :
  Reçoit (Community_Area, [(s1,c1), (s2,c2), ...])
  Calcule moyenne = (s1+s2+...) / (c1+c2+...)
```

**Pourquoi le Combiner est important** :
Sans Combiner → chaque ligne du CSV transite par le réseau.
Avec Combiner → seul le résumé (somme + count) par nœud transite → 100x moins de données réseau.

### 4.3 Patron Top-N

**But** : Trouver les N enregistrements avec les valeurs les plus grandes/petites.

**Dans notre cas** : Top 10 des bâtiments les plus polluants (GHG Emissions).

```
Mapper :
  Émettre (GHG_Emissions, Property_Name + "|" + Address)
  (avec une seule clé globale comme "TOP" pour tout regrouper)

Reducer :
  Reçoit toutes les paires, les trie, garde les 10 plus grandes
  Émet les 10 résultats
```

**Astuce** : Pour un Top-N distribué, le Mapper peut déjà faire un Top-N local (en gardant seulement les 10 meilleures valeurs par nœud), ce qui réduit encore le trafic réseau.

---

## Ce qu'il faut retenir

1. **Big Data** = données trop volumineuses/rapides/variées pour les outils classiques → solution : distribution sur un cluster.
2. **HDFS** stocke les données en blocs répliqués → tolérance aux pannes.
3. **MapReduce** traite les données en 3 phases : Map (distribué) → Shuffle (réseau) → Reduce (agrégation).
4. **YARN** alloue les ressources CPU/RAM pour les jobs.
5. **Spark** est comme MapReduce mais 100x plus rapide (calcul en mémoire, DAG optimisé).
6. **HBase** est la base NoSQL pour l'accès rapide ligne par ligne sur des milliards d'enregistrements.
7. Les **Design Patterns** (Filter, Aggregation, Top-N) sont des recettes réutilisables.

---

*Document suivant → [01_ARCHITECTURE_ET_SETUP.md](01_ARCHITECTURE_ET_SETUP.md)*

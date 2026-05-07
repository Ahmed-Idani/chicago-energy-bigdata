# 02 — Comprendre le Dataset Chicago Energy Benchmarking

---

## Qu'est-ce qu'on va faire dans ce document ?

On va disséquer notre dataset en détail : d'où il vient, ce qu'il contient, ses problèmes de qualité, et quelles questions analytiques intéressantes on peut se poser. Cette étape est **indispensable** avant de coder quoi que ce soit.

---

## 1. Qu'est-ce que le Chicago Energy Benchmarking ?

Depuis 2014, la ville de Chicago impose aux bâtiments de **plus de 50 000 pieds carrés** (environ 4 645 m²) de déclarer leur consommation énergétique annuelle. C'est ce qu'on appelle le **benchmarking énergétique**.

**Pourquoi cette obligation ?**
- Permettre aux propriétaires de comparer leur performance à des bâtiments similaires.
- Identifier les bâtiments les plus énergivores pour les inciter à se rénover.
- Permettre à la ville de suivre ses objectifs climatiques (réduction des émissions de CO₂).

**Qui est concerné ?**
- Immeubles résidentiels > 50 000 sq ft
- Bâtiments commerciaux, hôpitaux, écoles, hôtels, bureaux...
- Plus de 3 000 bâtiments par an soumettent des données.

**Source officielle** : Chicago Data Portal — https://data.cityofchicago.org/Environment-Sustainable-Development/Chicago-Energy-Benchmarking/xq83-jr8c

**Notre fichier** : `data/Chicago_Energy_Benchmarking_20260507.csv`
- **28 329 lignes** (enregistrements)
- **30 colonnes**
- **Années couvertes** : 2014 → 2023

---

## 2. Schéma Détaillé des Colonnes

### Colonnes d'Identification

| # | Nom de colonne | Type | Description | Exemple | Manquant |
|---|----------------|------|-------------|---------|----------|
| 0 | `Data Year` | Entier | Année de déclaration des données | `2021` | 0% |
| 1 | `ID` | Entier | Identifiant unique du bâtiment (stable d'une année à l'autre) | `101671` | 0% |
| 2 | `Property Name` | Texte | Nom du bâtiment | `Rush University Medical Center` | 10.5% |
| 3 | `Reporting Status` | Catégorie | Statut de la déclaration | `Submitted` | 0% |
| 4 | `Address` | Texte | Adresse postale | `1620 W HARRISON ST` | 0% |
| 5 | `ZIP Code` | Texte | Code postal | `60612` | 4.7% |
| 29 | `Row_ID` | Texte | Clé composite DataYear-ID | `2021-101671` | 0% |

### Colonnes de Classification du Bâtiment

| # | Nom de colonne | Type | Description | Exemple | Manquant |
|---|----------------|------|-------------|---------|----------|
| 6 | `Chicago Energy Rating` | Décimal | Note énergie Chicago (0-4 étoiles) | `3.5` | 31.5% |
| 7 | `Exempt From Chicago Energy Rating` | Booléen | Exempté de la note ? | `false` | 36.6% |
| 8 | `Community Area` | Texte | Quartier de Chicago | `LOOP` | 1.1% |
| 9 | `Primary Property Type` | Catégorie | Type principal d'usage | `Office` | 15.0% |
| 10 | `Gross Floor Area - Buildings (sq ft)` | Entier | Surface totale en pieds carrés | `65,250` | 7.9% |
| 11 | `Year Built` | Entier | Année de construction | `1965` | 17.8% |
| 12 | `# of Buildings` | Entier | Nombre de bâtiments sur la parcelle | `1` | 15.7% |

### Colonnes de Consommation Énergétique

| # | Nom de colonne | Type | Description | Exemple | Manquant |
|---|----------------|------|-------------|---------|----------|
| 13 | `Water Use (kGal)` | Décimal | Consommation d'eau en milliers de gallons | `1250.5` | **85.7%** |
| 14 | `ENERGY STAR Score` | Entier | Score ENERGY STAR (1-100, 100=meilleur) | `72` | 30.7% |
| 15 | `Electricity Use (kBtu)` | Décimal | Énergie électrique en milliers de BTU | `12,567,890` | 18.8% |
| 16 | `Natural Gas Use (kBtu)` | Décimal | Gaz naturel en milliers de BTU | `4,123,456` | 24.0% |
| 17 | `District Steam Use (kBtu)` | Décimal | Vapeur de district (chauffage urbain) | `890,000` | **79.7%** |
| 18 | `District Chilled Water Use (kBtu)` | Décimal | Eau glacée de district (climatisation) | `450,000` | **79.1%** |
| 19 | `All Other Fuel Use (kBtu)` | Décimal | Autres carburants (fioul, propane...) | `12,000` | **99.7%** |
| 20 | `Site EUI (kBtu/sq ft)` | Décimal | Intensité énergétique sur site | `85.5` | 19.3% |
| 21 | `Source EUI (kBtu/sq ft)` | Décimal | Intensité énergétique à la source | `158.2` | 22.3% |
| 22 | `Weather Normalized Site EUI` | Décimal | EUI normalisé selon la météo | `82.1` | 23.2% |
| 23 | `Weather Normalized Source EUI` | Décimal | EUI source normalisé météo | `154.8` | 28.0% |

> **C'est quoi l'EUI ?** L'EUI (Energy Use Intensity) = consommation totale d'énergie divisée par la surface du bâtiment. Plus c'est bas, plus le bâtiment est efficace. Un bureau typique efficient a un EUI ≈ 50 kBtu/sq ft. Notre dataset a une moyenne de **95.7 kBtu/sq ft**.

### Colonnes d'Émissions de CO₂

| # | Nom de colonne | Type | Description | Exemple | Manquant |
|---|----------------|------|-------------|---------|----------|
| 24 | `Total GHG Emissions (Metric Tons CO2e)` | Décimal | Émissions totales de gaz à effet de serre | `15,316.5` | 23.4% |
| 25 | `GHG Intensity (kg CO2e/sq ft)` | Décimal | Intensité GHG par unité de surface | `4.8` | 23.4% |

### Colonnes de Géolocalisation

| # | Nom de colonne | Type | Description | Exemple | Manquant |
|---|----------------|------|-------------|---------|----------|
| 26 | `Latitude` | Décimal | Latitude géographique | `41.99046` | 0.1% |
| 27 | `Longitude` | Décimal | Longitude géographique | `-87.70621` | 0.1% |
| 28 | `Location` | Texte | Coordonnées combinées | `(41.99, -87.70)` | 0.1% |

---

## 3. Distribution des Données

### Répartition par année

```
Data Year | Nb de lignes | Progression
──────────┼──────────────┼────────────────────────────────
  2014    |      243     | ██
  2015    |    1 521     | ████████████
  2016    |    2 717     | ██████████████████████
  2017    |    2 797     | ██████████████████████
  2018    |    3 430     | ████████████████████████████
  2019    |    3 438     | ████████████████████████████
  2020    |    3 582     | ██████████████████████████████
  2021    |    3 550     | █████████████████████████████
  2022    |    3 613     | ██████████████████████████████
  2023    |    3 438     | ████████████████████████████
```

### Répartition par statut de déclaration

```
Reporting Status  | Nb    | %      | Données disponibles ?
──────────────────┼───────┼────────┼──────────────────────
Submitted         | 17572 | 62.0%  | OUI — données complètes
Submitted Data    |  5621 | 19.8%  | OUI — données complètes
Not Submitted     |  3867 | 13.6%  | NON — aucune donnée énergie
Exempt            |   957 |  3.4%  | Partielle
Not Covered 2024  |   312 |  1.1%  | NON
──────────────────┼───────┼────────┼──────────────────────
TOTAL             | 28329 | 100%   |
```

### Types de propriété les plus fréquents (Top 10)

```
Primary Property Type              | Nb    |
───────────────────────────────────┼───────┤
Multifamily Housing                | 11278 | ██████████████████████████████
(inconnu / manquant)               |  4254 | ███████████
K-12 School                        |  3503 | █████████
Office                             |  3214 | █████████
College/University                 |   796 | ██
Hotel                              |   682 | ██
Retail Store                       |   447 | █
Supermarket/Grocery Store          |   404 | █
Residential                        |   327 | █
Mixed Use Property                 |   309 | █
```

---

## 4. Problèmes de Qualité Identifiés

### Problème 1 — Lignes sans données énergétiques

3 867 lignes ont le statut `"Not Submitted"` et 312 `"Not Covered 2024"` → **ces lignes n'ont aucune donnée énergétique**. Toutes les colonnes de consommation sont vides.

**Solution** : Filtrer et ne garder que `Reporting Status IN ('Submitted', 'Submitted Data')`.

### Problème 2 — Virgules dans les nombres

Certaines colonnes numériques contiennent des virgules comme séparateur de milliers : `"65,250"` au lieu de `65250`. Cela empêche la conversion directe en nombre.

**Colonnes affectées** : `Gross Floor Area`, `Electricity Use`, `Natural Gas Use`, `Total GHG Emissions`, etc.

**Solution** : Remplacer les virgules par rien avant la conversion.
```python
# PySpark
from pyspark.sql.functions import regexp_replace, col
df = df.withColumn("Electricity Use", 
    regexp_replace(col("Electricity Use (kBtu)"), ",", "").cast("double"))
```

### Problème 3 — Colonnes quasi-vides (>80% manquants)

- `Water Use (kGal)` : 85.7% manquant
- `District Steam Use (kBtu)` : 79.7% manquant
- `District Chilled Water Use (kBtu)` : 79.1% manquant
- `All Other Fuel Use (kBtu)` : **99.7% manquant** ← quasiment inutilisable

**Solution** : Ne pas inclure ces colonnes dans les analyses principales. La colonne `All Other Fuel Use` peut être ignorée complètement.

### Problème 4 — Valeurs aberrantes (outliers)

Le Site EUI va de 0.1 à **14 680.6 kBtu/sq ft**. La valeur maximale est anormale (un Data Center consomme énormément). Ces outliers peuvent fausser les moyennes.

**Solution** : Filtrer les valeurs > 1000 kBtu/sq ft pour les analyses de tendances générales, ou utiliser la médiane plutôt que la moyenne.

### Problème 5 — Même bâtiment sur plusieurs années

Le champ `ID` identifie un bâtiment de façon stable sur plusieurs années. Il y a donc potentiellement 10 enregistrements pour le même bâtiment (2014 à 2023).

**Ce n'est pas un problème** — c'est voulu ! Cela permet les analyses temporelles. La clé composite `Row_ID = DataYear_ID` est unique.

### Problème 6 — Types de propriété manquants

15% des lignes n'ont pas de `Primary Property Type`. Ces lignes correspondent souvent aux bâtiments "Not Submitted".

### Problème 7 — Nom de Community Area incohérent

Certaines Community Areas apparaissent en majuscules (`HYDE PARK`) et d'autres en casse normale (`Hyde Park`) → doublon dans les agrégations.

**Solution** : Normaliser en UPPER CASE ou LOWER CASE.

---

## 5. Stratégie de Nettoyage Proposée

```
Données brutes (28 329 lignes)
         │
         ▼  Étape 1 : Filtrer par Reporting Status
Garder uniquement "Submitted" + "Submitted Data"
         │
         ▼  (reste ≈ 23 193 lignes)
         │
         ▼  Étape 2 : Supprimer les virgules dans les nombres
Convertir "65,250" → 65250.0
         │
         ▼  Étape 3 : Normaliser les Community Areas
"Hyde Park" → "HYDE PARK"
         │
         ▼  Étape 4 : Supprimer les colonnes inutiles
Retirer "All Other Fuel Use" (99.7% vide)
         │
         ▼  Étape 5 : Filtrer les outliers EUI extrêmes
Conserver Site EUI entre 0 et 1000 kBtu/sq ft
         │
         ▼  Données propres (≈ 22 000 lignes exploitables)
```

---

## 6. Questions Analytiques Intéressantes

Ce sont les **questions concrètes** auxquelles nos analyses MapReduce, Spark et HBase vont répondre.

### 6.1 Consommation par type de bâtiment

**Question** : Quelle est la consommation moyenne (Site EUI) par type de propriété ?

**Intérêt** : Savoir si les hôpitaux consomment plus que les bureaux, les hôtels plus que les écoles. Permet de définir des benchmarks par catégorie.

**Outil** : MapReduce (Job 2) + Spark SQL

**Résultat attendu** : Les Data Centers et hôpitaux ont les EUI les plus élevés. Les résidences multifamiliales sont en bas.

### 6.2 Quartiers les plus énergivores

**Question** : Quels Community Areas ont les émissions GHG totales les plus élevées ?

**Intérêt** : Cibler les quartiers prioritaires pour les politiques de rénovation.

**Outil** : Spark SQL

**Résultat** : Les quartiers avec des hôpitaux et Data Centers (THE LOOP, NEAR NORTH SIDE) dominent.

### 6.3 Évolution temporelle 2014 → 2023

**Question** : Le Site EUI moyen des bâtiments de Chicago a-t-il baissé au fil des ans ?

**Intérêt** : Mesurer l'impact des politiques d'efficacité énergétique de la ville.

**Outil** : Spark SQL (GROUP BY année)

### 6.4 Top 10 des bâtiments les plus polluants

**Question** : Quels sont les 10 bâtiments émettant le plus de GHG (CO₂ équivalent) ?

**Résultats réels de notre dataset** :
```
1. Digital Lakeside (Data Center)        : 185 162 tCO2e
2. Digital Lakeside (Data Center)        : 173 706 tCO2e
3. (unnamed) Hospital                    : 146 536 tCO2e
4. Rush University Medical Center        : 138 008 tCO2e
5. University of Chicago Medical Center  : 137 221 tCO2e
6. (unnamed) Hospital                    : 135 876 tCO2e
7. Rush University Medical Center        : 134 961 tCO2e
8. Rush University Medical Center        : 129 897 tCO2e
9. Rush University Medical Center        : 127 610 tCO2e
10. Metropolitan Pier and Exposition      : 118 781 tCO2e
```

**Constat** : Les Data Centers et hôpitaux dominent largement le classement.

**Outil** : MapReduce (Job 3) + HBase

### 6.5 Corrélation âge du bâtiment / consommation

**Question** : Les vieux bâtiments (construits avant 1960) consomment-ils plus que les récents ?

**Intérêt** : Prioriser les rénovations des bâtiments anciens.

**Outil** : Spark (corrélation statistique)

**Hypothèse** : Oui, les bâtiments plus anciens ont une moins bonne isolation et des équipements moins efficaces.

### 6.6 Distribution des ENERGY STAR Scores

**Question** : Quelle est la distribution des scores ENERGY STAR ? Y a-t-il beaucoup de bâtiments avec des scores < 20 (très inefficaces) ?

**Intérêt** : Le score ENERGY STAR compare un bâtiment à des bâtiments similaires aux USA. Un score de 50 = dans la moyenne, > 75 = excellent.

**Outil** : Spark (distribution par tranches)

### 6.7 Électricité vs Gaz naturel

**Question** : Quelle est la répartition énergie électrique / gaz naturel par type de bâtiment ?

**Intérêt** : Comprendre le mix énergétique pour orienter les politiques de transition (électrification des usages thermiques).

**Outil** : Spark SQL

---

## Résumé Visuel du Dataset

```
╔══════════════════════════════════════════════════════════════════════╗
║              CHICAGO ENERGY BENCHMARKING — VUE D'ENSEMBLE            ║
║                                                                      ║
║  Période : 2014 → 2023       28 329 enregistrements                 ║
║  30 colonnes                 Image : liliasfaxi/hadoop-cluster       ║
║                                                                      ║
║  ┌─────────────────────────────────────────────────────────────┐    ║
║  │  STATUTS DE DÉCLARATION                                      │    ║
║  │                                                              │    ║
║  │  ██████████████████████████  Submitted        (62.0%)        │    ║
║  │  ████████                    Submitted Data   (19.8%)        │    ║
║  │  █████                       Not Submitted    (13.6%)        │    ║
║  │  █                           Exempt           ( 3.4%)        │    ║
║  │  ▌                           Not Covered 2024 ( 1.1%)        │    ║
║  └─────────────────────────────────────────────────────────────┘    ║
║                                                                      ║
║  Colonnes utilisables :                                              ║
║    ✓ Data Year, ID, Reporting Status, Community Area                 ║
║    ✓ Primary Property Type, Year Built, Gross Floor Area             ║
║    ✓ ENERGY STAR Score, Electricity Use, Natural Gas Use             ║
║    ✓ Site EUI, Source EUI                                            ║
║    ✓ Total GHG Emissions, GHG Intensity                              ║
║    ✓ Latitude, Longitude                                             ║
║                                                                      ║
║  Colonnes à éviter :                                                 ║
║    ✗ Water Use (85.7% vide)                                          ║
║    ✗ All Other Fuel Use (99.7% vide)                                 ║
║    ✗ District Steam/Chilled Water (≈80% vide)                        ║
╚══════════════════════════════════════════════════════════════════════╝
```

---

## Ce qu'il faut retenir

1. Le dataset couvre **28 329 bâtiments** de Chicago entre **2014 et 2023**, mais seulement **≈23 000** ont soumis des données énergétiques réelles.
2. La colonne la plus importante pour mesurer l'efficacité énergétique est le **Site EUI** (moyenne = **95.7 kBtu/sq ft**).
3. Les **Data Centers et hôpitaux** sont de très loin les plus gros émetteurs de GHG.
4. Plusieurs colonnes sont quasi-inutilisables (**Water Use : 85.7%** de valeurs manquantes).
5. Il faut nettoyer les **virgules dans les nombres** (`"65,250"` → `65250`) avant toute analyse.
6. Le **Row_ID = DataYear_ID** est la clé unique — parfait pour la Row Key HBase.

---

*Document précédent → [01_ARCHITECTURE_ET_SETUP.md](01_ARCHITECTURE_ET_SETUP.md)*
*Document suivant → [03_SECTION1_MAPREDUCE.md](03_SECTION1_MAPREDUCE.md)*

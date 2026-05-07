# 03 — Section 1 : Jobs MapReduce en Java

---

## Avant de coder — La théorie qu'il faut comprendre

Ce document est structuré en deux grandes parties. La **Partie Théorie** explique comment MapReduce fonctionne de l'intérieur, pourquoi il a été inventé, et comment il s'intègre dans le cluster. La **Partie Pratique** montre les 3 jobs Java que nous avons écrits. Sans la théorie, le code est incompréhensible. Avec la théorie, le code devient évident.

---

# PARTIE I — THÉORIE

---

## 1. Pourquoi MapReduce a-t-il été inventé ?

### 1.1 Le problème de Google (2003-2004)

En 2003, Google indexait des milliards de pages web. Leurs ingénieurs avaient un problème concret : comment calculer, par exemple, le nombre de fois que le mot "Chicago" apparaît dans 20 milliards de pages web ? Un seul serveur, même très puissant, mettrait des semaines.

Leur solution, décrite dans un article académique de **Jeffrey Dean et Sanjay Ghemawat (2004)** : distribuer le calcul sur des milliers de machines ordinaires, en suivant un modèle simple inspiré de la programmation fonctionnelle.

```
Article original : "MapReduce: Simplified Data Processing on Large Clusters"
                   Google, OSDI 2004
```

Deux ans plus tard, Yahoo! et Doug Cutting ont créé **Hadoop**, une implémentation open-source du même modèle. C'est ce qu'on utilise dans ce TP.

### 1.2 L'idée fondamentale : diviser le travail

Imaginez que vous devez compter les mots dans 1000 livres. Vous avez 100 assistants.

```
Approche naïve (une seule machine) :
  Vous lisez les 1000 livres l'un après l'autre.
  Temps : 1000 heures.

Approche MapReduce (cluster) :
  Vous donnez 10 livres à chaque assistant (MAP).
  Chaque assistant compte les mots dans ses 10 livres.
  Un coordinateur rassemble tous les décomptes (REDUCE).
  Temps : ~10 heures → 100x plus rapide.
```

Le gain est proportionnel au nombre de machines. Avec 1000 machines : 1000x plus rapide.

---

## 2. Le modèle d'exécution MapReduce — les 7 étapes

Beaucoup de cours résument MapReduce en "Map → Reduce". C'est une simplification abusive. En réalité, il y a **7 étapes** dans l'exécution d'un job MapReduce.

```
┌──────────────────────────────────────────────────────────────────────┐
│                    PIPELINE D'EXÉCUTION COMPLET                       │
│                                                                       │
│  1. InputFormat          ← "Comment lire les données ?"               │
│         │                                                             │
│  2. RecordReader         ← "Découper en paires (offset, ligne)"       │
│         │                                                             │
│  3. MAPPER               ← "Transformer chaque ligne en (clé, val)"  │
│         │                                                             │
│  4. Combiner (optionnel) ← "Mini-reduce local avant le réseau"        │
│         │                                                             │
│  5. Partitioner          ← "Quel Reducer reçoit quelle clé ?"         │
│         │                                                             │
│  6. SHUFFLE & SORT       ← "Trier et regrouper par clé sur le réseau" │
│         │                                                             │
│  7. REDUCER              ← "Agréger les valeurs de chaque clé"        │
│         │                                                             │
│  8. OutputFormat         ← "Écrire les résultats dans HDFS"           │
└──────────────────────────────────────────────────────────────────────┘
```

### Étape 1 — InputFormat : comment les données sont découpées

Avant même que le Mapper ne commence, Hadoop doit décider comment diviser le fichier CSV en **splits** (portions) à distribuer sur les machines.

```
Fichier CSV (300 Mo dans HDFS) :
  Bloc HDFS 1 : lignes 1     → 8000    (128 Mo) → Worker 1
  Bloc HDFS 2 : lignes 8001  → 16000   (128 Mo) → Worker 2
  Bloc HDFS 3 : lignes 16001 → 23193   (44 Mo)  → Worker 1

→ 3 Mappers lancés, chacun traite un bloc
```

**Règle d'or** : Hadoop essaie toujours d'envoyer le Mapper sur la machine qui contient déjà les données (principe de **data locality**). Pas de déplacement de données sur le réseau → efficacité maximale.

### Étape 2 — RecordReader : lire ligne par ligne

Le `TextInputFormat` (format par défaut) utilise un `LineRecordReader` qui lit le fichier ligne par ligne et produit des paires :

```
Clé   = LongWritable (position en bytes dans le fichier) → ex: 0, 127, 254...
Valeur = Text (la ligne entière) → "2022,101234,Tour Défense,Submitted,..."
```

C'est pourquoi votre Mapper hérite de `Mapper<LongWritable, Text, ...>` : les deux premiers types génériques correspondent à ce que le RecordReader produit.

### Étape 3 — Le Mapper : une ligne → une ou plusieurs paires

Le Mapper est le seul code que vous écrivez pour cette phase. Sa méthode `map()` est appelée **une fois par ligne** du CSV.

```
Règle fondamentale : le Mapper ne voit QU'UNE ligne à la fois.
Il ne peut pas regarder la ligne précédente ou suivante.
Il ne sait pas combien de lignes il y a au total.
Il ne communique pas avec les autres Mappers.
```

C'est une contrainte forte, mais elle garantit que les Mappers peuvent tourner en parfait parallèle sur toutes les machines du cluster sans coordination.

### Étape 4 — Le Combiner : l'optimisation réseau

Après que tous les Mappers d'une machine ont terminé, les paires (clé, valeur) sont dans la mémoire de cette machine. Avant d'être envoyées sur le réseau vers les Reducers, on peut leur appliquer une première réduction **locale** : c'est le rôle du Combiner.

```
Machine 1 a produit (avant Combiner) :
  ("2022_Office", 1)   ← ligne 150
  ("2022_Office", 1)   ← ligne 892
  ("2022_Office", 1)   ← ligne 1203
  ("2022_Hotel",  1)   ← ligne 455
  ("2022_Hotel",  1)   ← ligne 2100
  ... (3000 paires à envoyer sur le réseau)

Machine 1 après Combiner :
  ("2022_Office", 647)  ← somme locale sur cette machine
  ("2022_Hotel",  89)   ← somme locale sur cette machine
  ... (seulement ~50 paires à envoyer sur le réseau)
```

**Quand peut-on utiliser un Combiner ?**
Uniquement quand l'opération est **commutative** et **associative** :
- Somme : `(a + b) + c = a + (b + c)` ✓ → Combiner valide
- Maximum : `max(max(a,b), c) = max(a, max(b,c))` ✓ → Combiner valide
- Moyenne : `moy(moy(a,b), c) ≠ moy(a,b,c)` ✗ → Combiner **invalide** (faussera le résultat)

Pour la moyenne, on a besoin d'un Combiner dédié qui transporte `(somme, count)` au lieu de la moyenne intermédiaire.

### Étape 5 — Le Partitioner : qui va où ?

Le Partitioner décide vers quel Reducer chaque paire (clé, valeur) doit être envoyée. Le Partitioner par défaut calcule `hash(clé) % numReducers`.

```
numReducers = 2 (par exemple)

hash("2022_Office")  % 2 = 1 → Reducer 1
hash("2022_Hotel")   % 2 = 0 → Reducer 0
hash("2022_School")  % 2 = 1 → Reducer 1

Résultat :
  Reducer 0 reçoit : toutes les clés "2022_Hotel", "2021_Hotel", ...
  Reducer 1 reçoit : toutes les clés "2022_Office", "2022_School", ...
```

**Garantie critique** : toutes les paires avec la même clé vont **obligatoirement** vers le même Reducer. Sans cette garantie, la somme serait partielle et fausse.

### Étape 6 — Shuffle & Sort : la phase réseau

C'est la phase la plus coûteuse en temps. Voici ce qui se passe :

```
Phase de Spill (déversement sur disque) :
  Quand le buffer mémoire du Mapper est plein (80% par défaut),
  les paires sont triées et écrites sur le disque local du Worker.

Phase de Merge (fusion) :
  Les multiples fichiers "spill" sont fusionnés en un seul
  fichier trié par clé.

Phase de Transfer (transfert réseau) :
  Les Reducers tirent (pull) les données depuis les Mappers.
  Chaque Reducer récupère sa partition depuis toutes les machines.

Phase de Sort (tri côté Reducer) :
  Les données reçues depuis tous les Mappers sont triées
  et fusionnées pour que le Reducer reçoive les valeurs
  groupées par clé, dans l'ordre.
```

```
AVANT SHUFFLE :                  APRÈS SHUFFLE :
  Worker1: (A,1)(B,1)(A,1)         Reducer0: (A,[1,1,1]) depuis Worker1+Worker2
  Worker2: (A,1)(C,1)(B,1)         Reducer1: (B,[1,1]) depuis Worker1+Worker2
  Worker3: (B,1)(A,1)(C,1)         Reducer2: (C,[1,1]) depuis Worker2+Worker3
```

### Étape 7 — Le Reducer : une clé → un résultat

Le Reducer reçoit, pour chaque clé, la liste complète de toutes les valeurs associées depuis l'ensemble du cluster. Il peut maintenant calculer le résultat global.

```
Reducer reçoit :
  key   = "2022_Office"
  values = [647, 89, 312, 201, ...]  ← sommes partielles des Combiners

Reducer calcule :
  total = 647 + 89 + 312 + 201 + ... = 3214
  émet ("2022_Office", 3214)
```

### Étape 8 — OutputFormat : écriture dans HDFS

Le résultat est écrit dans HDFS sous forme de fichiers `part-r-00000`, `part-r-00001` (un par Reducer). Le format par défaut est texte tabulé : `clé\tvaleur`.

---

## 3. YARN et MapReduce — Comment les tâches sont orchestrées

Quand vous lancez `hadoop jar energy-job1.jar EnergyDriver ...`, voici ce qui se passe côté infrastructure :

```
┌────────────────────────────────────────────────────────────────┐
│                CYCLE DE VIE D'UN JOB MAPREDUCE                  │
│                                                                  │
│  1. Client → ResourceManager                                    │
│     "Je veux lancer un job MapReduce"                           │
│                                                                  │
│  2. ResourceManager → NodeManager (sur une machine disponible)  │
│     "Lance un Container pour l'ApplicationMaster"               │
│                                                                  │
│  3. ApplicationMaster démarre                                    │
│     "Je suis le chef d'orchestre de CE job"                     │
│                                                                  │
│  4. ApplicationMaster → ResourceManager                         │
│     "J'ai besoin de N Containers Mapper et M Containers Reducer"│
│                                                                  │
│  5. ResourceManager alloue les Containers sur les Workers       │
│     (en privilégiant les Workers qui ont les blocs HDFS)        │
│                                                                  │
│  6. Mappers s'exécutent dans leurs Containers                    │
│     → lisent les données HDFS localement (data locality)        │
│                                                                  │
│  7. Shuffle → Reducers s'exécutent dans leurs Containers        │
│                                                                  │
│  8. ApplicationMaster rapporte la fin au ResourceManager        │
│     "Job terminé avec succès"                                    │
└────────────────────────────────────────────────────────────────┘
```

**Container** = une allocation de ressources garantie (ex: 1 CPU, 1 Go RAM). Un Mapper = un Container. Un Reducer = un Container. Ils s'exécutent en parallèle sur les Workers.

---

## 4. La Tolérance aux Pannes dans MapReduce

C'est l'une des grandes forces de MapReduce : si une machine tombe en panne pendant l'exécution, le job **ne s'arrête pas**.

```
Scénario : Worker 2 tombe en panne pendant le Map

Situation avant la panne :
  Worker 1 : Mapper terminé ✓
  Worker 2 : Mapper en cours → PANNE ✗
  Worker 3 : Mapper terminé ✓

Réaction de l'ApplicationMaster :
  "Worker 2 ne répond plus (heartbeat timeout)"
  "Les blocs HDFS de Worker 2 sont aussi stockés sur Worker 1 (réplication)"
  "Je relance le Mapper sur Worker 1"

Résultat :
  Le job continue normalement, avec un léger délai.
  L'utilisateur ne voit qu'une progression plus lente.
```

Cette tolérance aux pannes est rendue possible par :
1. La **réplication HDFS** (chaque bloc est sur 3 machines) → les données sont toujours accessibles
2. Les **heartbeats** (chaque NodeManager envoie un signal toutes les 3 secondes) → les pannes sont détectées rapidement
3. L'**idempotence** des Mappers (relancer un Mapper donne le même résultat) → relance sans risque

---

## 5. Java pour les débutants — ce qu'il faut savoir

Tu n'as pas besoin de maîtriser Java. Voici les 4 concepts indispensables pour lire nos jobs.

### 5.1 Une classe = un fichier

```
EnergyMapper.java  →  contient  public class EnergyMapper { ... }
EnergyReducer.java →  contient  public class EnergyReducer { ... }
EnergyDriver.java  →  contient  public class EnergyDriver { ... }
```

### 5.2 `extends` = "hérite de"

```java
class EnergyMapper extends Mapper<LongWritable, Text, Text, IntWritable>
```

Cela signifie : "EnergyMapper est un Mapper Hadoop. Il récupère toute la logique d'un Mapper (connexion à YARN, lecture des blocs, etc.) et j'ajoute mon propre comportement dans `map()`."

Les 4 types génériques entre `<>` sont :
```
Mapper<TypeCléEntrée, TypeValEntrée, TypeCléSortie, TypeValSortie>
         LongWritable     Text            Text          IntWritable
         (position)       (ligne CSV)     (clé custom)  (le chiffre 1)
```

### 5.3 `@Override` = "je redéfinis cette méthode"

Hadoop appelle automatiquement `map()` pour chaque ligne. Sans `@Override`, Hadoop appellerait la méthode vide par défaut.

### 5.4 Les types Writable — pourquoi pas `int` et `String` ?

Sur un cluster, les données voyagent sur le réseau. Java doit les **sérialiser** (transformer en bytes). Les types normaux ne sont pas optimisés pour ça. Hadoop fournit ses propres types :

| Type Hadoop | Équivalent Java | Rôle dans nos jobs |
|-------------|-----------------|-------------------|
| `Text` | `String` | Clés composites (`"2022_Office"`) |
| `IntWritable` | `int` | Compteurs (Job 1) |
| `LongWritable` | `long` | Position dans le fichier (entrée) |
| `DoubleWritable` | `double` | Valeurs numériques (EUI, GHG) |

---

## 6. Comment MapReduce "pense" — visualisation

```
Dataset : 23 193 lignes réparties sur les 2 Workers

Worker 1 (blocs 1 et 3) :    Worker 2 (bloc 2) :
  ligne 1  : Office 2022       ligne 8001 : Office 2022
  ligne 2  : Hotel  2022       ligne 8002 : Hotel  2022
  ligne 3  : School 2022       ligne 8003 : School 2022
  ...                          ...

         ↓ MAP                          ↓ MAP
  ("2022_Office", 1)            ("2022_Office", 1)
  ("2022_Hotel",  1)            ("2022_Hotel",  1)
  ("2022_School", 1)            ("2022_School", 1)
  ...                           ...

         ↓ COMBINER (local)             ↓ COMBINER (local)
  ("2022_Office", 2847)         ("2022_Office", 367)
  ("2022_Hotel",  593)          ("2022_Hotel",  89)
  ("2022_School", 1812)         ("2022_School", 1691)

         ↓ ──────── SHUFFLE — réseau ────────── ↓

  Reducer reçoit :
    "2022_Office" → [2847, 367]
    "2022_Hotel"  → [593, 89]
    "2022_School" → [1812, 1691]

         ↓ REDUCE
  "2022_Office"  3214
  "2022_Hotel"   682
  "2022_School"  3503
```

**La règle d'or** :
- Dans `map()` → tu traites **UNE ligne**. Pas de mémoire des lignes précédentes.
- Dans `reduce()` → tu reçois **UNE clé** et **TOUTES ses valeurs**. C'est là qu'on agrège.

---

## 7. Structure d'un job — les 3 fichiers

```
┌─────────────────────────────────────────────────────────────┐
│  XxxMapper.java                                             │
│  Reçoit : une ligne du CSV (Text)                           │
│  Produit : des paires (clé, valeur)                         │
│  Exemple : ("2022_Office", 1)                               │
├─────────────────────────────────────────────────────────────┤
│  XxxReducer.java (et/ou XxxCombiner.java)                   │
│  Reçoit : une clé + toutes ses valeurs                      │
│  Produit : le résultat final                                │
│  Exemple : ("2022_Office", 3214)                            │
├─────────────────────────────────────────────────────────────┤
│  XxxDriver.java                                             │
│  Configure le job : Mapper ? Reducer ? Combiner ?           │
│  Chemins HDFS entrée/sortie ?                               │
│  Nombre de Reducers ?                                       │
└─────────────────────────────────────────────────────────────┘
```

---

# PARTIE II — LES 3 JOBS (PRATIQUE)

---

## Pattern 1 — Le Compteur (Job 1)

### La question
> Combien de bâtiments de chaque type ont soumis leurs données, par année ?

### Pourquoi ce pattern s'appelle "Compteur"

C'est le pattern MapReduce le plus simple. Le Mapper émet `1` pour chaque occurrence. Le Reducer additionne. C'est le "Hello World" de MapReduce.

### Trace d'exécution avec de vraies données

```
Lignes CSV (extraits réels) :
  "2022","101234","Tour Défense","Submitted","...","Office","..."
  "2022","101235","Rush Hospital","Submitted","...","Hospital","..."
  "2022","101236","Lincoln School","Submitted","...","K-12 School","..."
  "2022","101237","Not Submitted","...","Office","..."  ← sera ignoré

Phase MAP :
  Ligne 1 → ("2022_Office",      1)
  Ligne 2 → ("2022_Hospital",    1)
  Ligne 3 → ("2022_K-12 School", 1)
  Ligne 4 → ignorée (status ≠ Submitted)

Phase SHUFFLE — sur tout le dataset (23 193 lignes) :
  "2022_Office"       → [1, 1, 1, 1, ..., 1]   (3214 fois)
  "2022_K-12 School"  → [1, 1, 1, ..., 1]       (3503 fois)

Phase REDUCE :
  "2022_Office"       → 3214
  "2022_K-12 School"  → 3503
```

### Optimisation avec le Combiner

```
Sans Combiner : 23 193 paires ("clé", 1) traversent le réseau
Avec Combiner : ~200 paires ("clé", somme_locale) traversent le réseau
              → 100x moins de données réseau
              → EnergyReducer réutilisé comme Combiner (somme = opération associative)
```

### Le code annoté

**EnergyMapper.java** :

```java
// Les 4 types génériques :
//   LongWritable = position dans le fichier (clé d'entrée, toujours ça)
//   Text         = la ligne entière du CSV (valeur d'entrée)
//   Text         = notre clé de sortie "2022_Office"
//   IntWritable  = notre valeur de sortie : le chiffre 1
public class EnergyMapper extends Mapper<LongWritable, Text, Text, IntWritable> {

    // Créé une fois, réutilisé pour chaque ligne → économise la mémoire
    private static final IntWritable ONE = new IntWritable(1);
    private final Text outKey = new Text();

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();

        // Ignorer la ligne d'en-tête du CSV
        if (line.startsWith("\"Data Year\"") || line.startsWith("Data Year")) return;

        // parseCSV() gère les virgules dans les valeurs entre guillemets
        // ex: "500 W Monroe, Chicago" ne doit pas être découpé en 2 champs
        String[] fields = parseCSV(line);
        if (fields.length < 10) return;

        // Index 0 = Data Year, Index 3 = Reporting Status, Index 9 = Property Type
        String year   = fields[0].trim();
        String status = fields[3].trim();
        String type   = fields[9].trim();

        // Filtrer les non-soumis
        if (!status.equals("Submitted") && !status.equals("Submitted Data")) return;
        if (type.isEmpty()) return;

        // Clé composite : "2022_Office"
        outKey.set(year + "_" + type);
        context.write(outKey, ONE);
    }

    private String[] parseCSV(String line) {
        // Regex : split sur les virgules SAUF celles entre guillemets
        String[] parts = line.split(",(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)");
        for (int i = 0; i < parts.length; i++)
            parts[i] = parts[i].replaceAll("^\"|\"$", "");
        return parts;
    }
}
```

**EnergyReducer.java** :

```java
// Même classe utilisée comme Combiner ET comme Reducer
// Possible car l'addition est associative : (a+b)+c = a+(b+c)
public class EnergyReducer extends Reducer<Text, IntWritable, Text, IntWritable> {

    private final IntWritable result = new IntWritable();

    @Override
    public void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {

        int sum = 0;
        for (IntWritable val : values)
            sum += val.get();  // .get() extrait le int depuis le IntWritable

        result.set(sum);
        context.write(key, result);
    }
}
```

**EnergyDriver.java** :

```java
public class EnergyDriver {
    public static void main(String[] args) throws Exception {

        Job job = Job.getInstance(new Configuration(), "building count by type and year");
        job.setJarByClass(EnergyDriver.class);

        job.setMapperClass(EnergyMapper.class);
        job.setCombinerClass(EnergyReducer.class);  // optimisation réseau
        job.setReducerClass(EnergyReducer.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```

### Résultat attendu dans HDFS

```
2014_K-12 School    2847
2014_Multifamily Housing    4521
2015_K-12 School    2913
...
2022_Office         3214
2022_K-12 School    3503
2022_Hotel          682
```

---

## Pattern 2 — La Moyenne avec Combiner (Job 2)

### La question
> Quelle est la consommation énergétique moyenne (Site EUI) par quartier de Chicago ?

### Pourquoi calculer une moyenne en MapReduce est délicat

En Python : `df.groupby("area")["eui"].mean()` — trivial.

En MapReduce distribué : **le Reducer ne peut pas simplement diviser** parce qu'il ne connaît pas le nombre total de lignes à l'avance. Il reçoit les valeurs au fur et à mesure.

```
Mauvaise approche :
  Mapper émet ("LOOP", 85.5)
  Combiner calcule moy(85.5, 120.3, 200.1) = 135.3 → émet ("LOOP", 135.3)
  Reducer calcule moy(135.3, 192.5) = 163.9  ← FAUX !
  (car les groupes n'avaient pas la même taille)

Bonne approche :
  Mapper émet ("LOOP", "85.5,1")       ← valeur ET compteur
  Combiner accumule somme+count locaux → émet ("LOOP", "405.9,3")
  Reducer accumule tous les (somme,count) → divise somme_totale / count_total → EXACT
```

### Pourquoi un Combiner dédié (pas réutiliser le Reducer)

| | Sortie Mapper | Sortie Combiner | Sortie Reducer |
|--|--|--|--|
| Format valeur | `"85.5,1"` | `"405.9,3"` | `"135.30 kBtu/sq ft  (3 buildings)"` |
| Signification | une mesure + son compteur | somme partielle + count | résultat final formaté |

Le Reducer produit une chaîne humainement lisible — on ne peut pas la réutiliser comme entrée d'un autre Combiner. Il faut donc un `AvgEUICombiner` séparé.

### Trace d'exécution avec de vraies données

```
Machine 1 (3000 lignes) :
  LOOP      → ("LOOP", "85.5,1")
  LOOP      → ("LOOP", "120.3,1")
  LOOP      → ("LOOP", "200.1,1")
  HYDE PARK → ("HYDE PARK", "95.0,1")

  ↓ COMBINER (local machine 1)
  ("LOOP",      "405.9,3")   ← 85.5+120.3+200.1, count=3
  ("HYDE PARK", "95.0,1")

Machine 2 (3000 autres lignes) :
  LOOP      → ("LOOP", "310.0,1"), ("LOOP", "75.0,1")

  ↓ COMBINER (local machine 2)
  ("LOOP", "385.0,2")

↓ SHUFFLE

Reducer reçoit : ("LOOP", ["405.9,3", "385.0,2", ...])

↓ REDUCER
  somme  = 405.9 + 385.0 + ...
  count  = 3 + 2 + ...
  moy    = somme / count

→ ("LOOP", "125.40 kBtu/sq ft  (892 buildings)")
```

### Le code annoté

**AvgEUIMapper.java** :

```java
public class AvgEUIMapper extends Mapper<LongWritable, Text, Text, Text> {

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String[] fields = parseCSV(value.toString().trim());
        if (fields.length < 21) return;

        String status = fields[3].trim();
        String area   = fields[8].trim().toUpperCase();   // "hyde park" → "HYDE PARK"
        String euiStr = fields[20].trim().replace(",", ""); // "1,250.5" → "1250.5"

        if (!status.equals("Submitted") && !status.equals("Submitted Data")) return;
        if (area.isEmpty() || euiStr.isEmpty()) return;

        double eui = Double.parseDouble(euiStr);
        if (eui <= 0 || eui > 2000) return;  // filtrer valeurs aberrantes

        // On transporte la valeur ET le compteur ensemble
        // C'est le seul moyen de passer deux nombres dans un Text
        context.write(new Text(area), new Text(eui + ",1"));
    }
}
```

**AvgEUICombiner.java** :

```java
// Pré-agrégation locale — réduit drastiquement le trafic réseau
public class AvgEUICombiner extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        double sum = 0.0;
        int count  = 0;
        for (Text val : values) {
            String[] parts = val.toString().split(",");
            sum   += Double.parseDouble(parts[0]);
            count += Integer.parseInt(parts[1]);
        }
        context.write(key, new Text(sum + "," + count));
    }
}
```

**AvgEUIReducer.java** :

```java
public class AvgEUIReducer extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        double sum = 0.0;
        int count  = 0;
        for (Text val : values) {
            String[] parts = val.toString().split(",");
            sum   += Double.parseDouble(parts[0]);
            count += Integer.parseInt(parts[1]);
        }
        if (count == 0) return;

        // Ici on a la somme TOTALE et le count TOTAL → la division est exacte
        context.write(key, new Text(
            String.format("%.2f kBtu/sq ft  (%d buildings)", sum / count, count)
        ));
    }
}
```

### Résultat attendu

```
DOUGLAS      248.30 kBtu/sq ft  (331 buildings)
HERMOSA      359.10 kBtu/sq ft  (45 buildings)
HYDE PARK    142.20 kBtu/sq ft  (745 buildings)
THE LOOP     125.40 kBtu/sq ft  (892 buildings)
```

---

## Pattern 3 — Le Top-N (Job 3)

### La question
> Quels sont les 10 bâtiments qui émettent le plus de GHG (CO₂ équivalent) ?

### Pourquoi le Top-N est un problème distribué difficile

En Python : `df.nlargest(10, "ghg")` — trivial.

En MapReduce : chaque machine ne voit qu'une fraction des lignes. La machine 1 pense que son meilleur bâtiment est le Top-1 global, mais la machine 2 a peut-être un bâtiment encore meilleur.

```
Solution : chaque machine garde ses 10 meilleurs locaux (via TreeMap)
           puis UN SEUL Reducer fait le classement global

Machine 1 → 10 candidats locaux
Machine 2 → 10 candidats locaux
Machine 3 → 10 candidats locaux

Reducer unique ← 30 candidats → retient les 10 meilleurs → Top-10 global
```

**Pourquoi `numReduceTasks(1)` est obligatoire** : avec 2 Reducers, chacun verrait 15 candidats et produirait un "Top-10" partiel — il n'y aurait pas de classement global cohérent.

### Comment fonctionne le TreeMap

```java
TreeMap<Double, String>
// Trie automatiquement par clé en ordre croissant

État du TreeMap après 5 insertions :
  50000.0 → "Rush Hospital"
  92000.0 → "Marriott"
  120000.0 → "Rush Univ. Medical"
  138000.0 → "Rush Med Center"
  185162.0 → "Digital Lakeside"

Si on insère 48000.0 → "New Building" :
  50000.0 → "Rush Hospital"       ← pollFirstEntry() → supprimé !
  → TreeMap ne dépasse jamais N=10 éléments
  → Il ne contient que les N plus GRANDS
```

### Le concept `cleanup()`

```
Pour chaque ligne du CSV :
    map() est appelé    → on met à jour le TreeMap local
                          RIEN n'est émis vers le réseau

À la FIN de toutes les lignes :
    cleanup() est appelé → on vide le TreeMap local
                           et on émet les N candidats vers le Reducer
```

Le `cleanup()` est une méthode de Mapper appelée **une seule fois** à la fin. C'est le seul endroit où on émet, pour éviter de saturer le réseau avec des émissions à chaque ligne.

### Le code annoté

**TopNMapper.java** :

```java
public class TopNMapper extends Mapper<LongWritable, Text, Text, Text> {

    private static final int N = 10;
    // TreeMap trié par GHG croissant → on supprime le plus petit si dépassement
    private final TreeMap<Double, String> localTop = new TreeMap<>();

    @Override
    public void map(LongWritable key, Text value, Context context) {
        String[] fields = parseCSV(value.toString().trim());
        if (fields.length < 25) return;

        String status = fields[3].trim();
        if (!status.equals("Submitted") && !status.equals("Submitted Data")) return;

        String ghgStr = fields[24].trim().replace(",", "");
        if (ghgStr.isEmpty()) return;

        double ghg = Double.parseDouble(ghgStr);
        if (ghg <= 0) return;

        // Stocker les infos du bâtiment, indexées par sa valeur GHG
        localTop.put(ghg, fields[0] + "|" + fields[2] + "|" + fields[4] + "|" + fields[9]);

        // Si on dépasse N, supprimer le PLUS PETIT (premier de la map triée croissant)
        if (localTop.size() > N)
            localTop.pollFirstEntry();
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // Appelé une seule fois à la fin de toutes les lignes
        // Toutes les paires ont la même clé → forcent un seul Reducer
        Text globalKey = new Text("TOP_N");
        for (Map.Entry<Double, String> e : localTop.entrySet())
            context.write(globalKey, new Text(e.getKey() + "|" + e.getValue()));
    }
}
```

**TopNReducer.java** :

```java
public class TopNReducer extends Reducer<Text, Text, Text, Text> {

    private static final int N = 10;

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        // Reconstruire un TreeMap global avec tous les candidats des Mappers
        TreeMap<Double, String> globalTop = new TreeMap<>();
        for (Text val : values) {
            String[] parts = val.toString().split("\\|", 2);
            double ghg = Double.parseDouble(parts[0]);
            globalTop.put(ghg, parts[1]);
            if (globalTop.size() > N) globalTop.pollFirstEntry();
        }

        // descendingMap() → ordre décroissant (plus grand GHG en premier)
        int rank = 1;
        for (Map.Entry<Double, String> e : globalTop.descendingMap().entrySet()) {
            String[] info = e.getValue().split("\\|");
            String annee  = info.length > 0 ? info[0] : "";
            String nom    = info.length > 1 ? info[1] : "";
            String type   = info.length > 3 ? info[3] : "";
            context.write(
                new Text(String.format("Rank %2d | %10.0f tCO2e | %-35s | %-25s | %s",
                    rank++, e.getKey(), nom, type, annee)),
                new Text("")
            );
        }
    }
}
```

**TopNDriver.java** :

```java
public class TopNDriver {
    public static void main(String[] args) throws Exception {
        Job job = Job.getInstance(new Configuration(), "top 10 GHG emitters");
        job.setJarByClass(TopNDriver.class);
        job.setMapperClass(TopNMapper.class);
        job.setReducerClass(TopNReducer.class);

        // Un seul Reducer : obligatoire pour avoir un classement global cohérent
        job.setNumReduceTasks(1);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
```

### Résultat attendu

```
Rank  1 |    185162 tCO2e | Digital Lakeside                    | Data Center              | 2022
Rank  2 |    173706 tCO2e | Digital Lakeside                    | Data Center              | 2021
Rank  3 |    146536 tCO2e | (unnamed)                           | Hospital                 | 2019
Rank  4 |    138008 tCO2e | Rush University Medical Center      | Hospital                 | 2022
Rank  5 |    137221 tCO2e | University of Chicago Medical Ctr   | Hospital                 | 2022
```

---

## 8. Compilation et Exécution

```bash
# Copier les fichiers dans le conteneur
docker cp mapreduce/ hadoop-master:/root/mapreduce/

# Compiler et exécuter les 3 jobs
bash /root/mapreduce/compile_and_run.sh

# Lire les résultats
hdfs dfs -cat /user/root/energy/output_job1/part-r-00000
hdfs dfs -cat /user/root/energy/output_job2/part-r-00000 | sort -t$'\t' -k2 -rn
hdfs dfs -cat /user/root/energy/output_job3/part-r-00000
```

Pendant l'exécution, http://localhost:8088 → "Applications" montre en temps réel le nombre de Mappers/Reducers actifs et le pourcentage de progression.

---

# PARTIE III — CONNEXION AU PIPELINE

---

## 9. Comment MapReduce s'intègre dans le pipeline complet

Les jobs MapReduce sont la **première étape de traitement** dans notre pipeline. Voici comment les données circulent :

```
┌──────────────────────────────────────────────────────────────────┐
│                 POSITION DE MAPREDUCE DANS LE PIPELINE            │
│                                                                   │
│  [CSV local]                                                      │
│     │                                                             │
│     │  docker cp + hdfs dfs -put                                  │
│     ▼                                                             │
│  [HDFS] /user/root/energy/input/Chicago_Energy_Benchmarking.csv   │
│     │                                                             │
│     │  hadoop jar energy-job1.jar EnergyDriver                    │
│     │  hadoop jar energy-job2.jar AvgEUIDriver                    │
│     │  hadoop jar energy-job3.jar TopNDriver                      │
│     ▼                                                             │
│  [HDFS] /user/root/energy/output_job1/   ← comptages par type    │
│  [HDFS] /user/root/energy/output_job2/   ← EUI moyen par quartier│
│  [HDFS] /user/root/energy/output_job3/   ← Top 10 pollueurs       │
│     │                                                             │
│     │  Ces fichiers sont des preuves pédagogiques.                │
│     │  Spark, lui, relit le CSV original pour construire           │
│     │  une analyse plus riche avec le DataFrame API.              │
│     ▼                                                             │
│  [Spark] lit /user/root/energy/input/Chicago_Energy_Benchmarking  │
│          → nettoie → sauvegarde en Parquet                        │
│          → analyses SQL avancées + ML                             │
└──────────────────────────────────────────────────────────────────┘
```

### Pourquoi Spark relit le CSV et ne repart pas des sorties MapReduce ?

Très bonne question. Les sorties MapReduce (Job 1, 2, 3) sont des **résumés agrégés** — elles ont perdu le détail par bâtiment. Spark, lui, a besoin de toutes les colonnes et de toutes les lignes pour faire ses analyses avancées (Random Forest, correlations, Window Functions). Il repart donc du CSV source sur HDFS.

Les deux approches sont **complémentaires** :
- MapReduce = démonstration du paradigme distribué Java bas-niveau
- Spark = analyses riches et ML sur les données complètes

### Ce que MapReduce apporte que Spark ne montre pas

| Concept | MapReduce (ce TP) | Spark |
|---|---|---|
| Contrôle bas-niveau | ✓ (on voit chaque étape) | ✗ (abstrait par Catalyst) |
| Gestion manuelle du Shuffle | ✓ (Combiner explicite) | ✗ (automatique) |
| Compréhension du Partitioner | ✓ | ✗ |
| Tolérance aux pannes visible | ✓ (relance Mapper) | ✗ (DAG lineage, invisible) |
| Vitesse | Lent (disk I/O) | 10-100x plus rapide |
| Expressivité | Verbeux (Java) | Concis (Python) |

---

## Récapitulatif des 3 patterns

| | Job 1 — Compteur | Job 2 — Moyenne | Job 3 — Top-N |
|--|--|--|--|
| **Question** | Nb bâtiments par type/année ? | EUI moyen par quartier ? | 10 plus gros émetteurs GHG ? |
| **Mapper émet** | `(type_année, 1)` | `(quartier, "eui,1")` | Rien dans `map()`, tout dans `cleanup()` |
| **Combiner** | Oui — même classe que Reducer | Oui — classe dédiée | Non |
| **Reducer** | Somme les 1 | Divise somme/count | Classement TreeMap global |
| **Nb Reducers** | Défaut | Défaut | **1 obligatoire** |
| **Optimisation clé** | Commutativité de la somme | Transporter (somme,count) | TreeMap local dans Mapper |

---

## Ce qu'il faut retenir

1. MapReduce a été inventé par Google en 2004 pour résoudre le problème du calcul distribué à grande échelle.
2. Un job a **7 étapes** : InputFormat → RecordReader → Mapper → Combiner → Partitioner → Shuffle&Sort → Reducer → OutputFormat.
3. Le **Mapper** traite une ligne à la fois — sans mémoire des autres lignes.
4. Le **Combiner** est une optimisation réseau : il réduit les données avant le Shuffle.
5. Le **Shuffle** est la phase réseau coûteuse — minimiser les données qu'on y envoie est crucial.
6. Pour une **moyenne**, il faut transporter `(somme, count)` ensemble — diviser trop tôt donne un résultat faux.
7. Pour un **Top-N**, un seul Reducer est obligatoire pour avoir un classement global cohérent.
8. La **tolérance aux pannes** est assurée par la réplication HDFS + relance automatique des tâches.
9. Les sorties MapReduce (HDFS) servent de **démonstration pédagogique** — Spark repart du CSV source pour ses analyses.

---

*Document précédent → [02_COMPRENDRE_LE_DATASET.md](02_COMPRENDRE_LE_DATASET.md)*
*Document suivant → [04_SECTION2_SPARK.md](04_SECTION2_SPARK.md)*

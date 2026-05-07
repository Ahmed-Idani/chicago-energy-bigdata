#!/bin/bash
# query_data.sh — Exemples de requêtes HBase
# Usage : bash query_data.sh

echo "=== REQUÊTES HBASE ENERGY BENCHMARKING ==="

hbase shell << 'HBASE_COMMANDS'

# ── 1. Compter les lignes ────────────────────────────────────────────────────
count 'energy_benchmarking', {INTERVAL => 5000}

# ── 2. Lire une ligne complète ───────────────────────────────────────────────
get 'energy_benchmarking', '2022_101722'

# ── 3. Lire une colonne spécifique ──────────────────────────────────────────
get 'energy_benchmarking', '2022_101722', 'energy:site_eui'

# ── 4. Scanner les 5 premières lignes ───────────────────────────────────────
scan 'energy_benchmarking', {LIMIT => 5}

# ── 5. Scanner uniquement la column family 'energy' ─────────────────────────
scan 'energy_benchmarking', {COLUMNS => ['energy'], LIMIT => 10}

# ── 6. Scanner tous les bâtiments de l'année 2022 ───────────────────────────
scan 'energy_benchmarking', {
    STARTROW => '2022_',
    STOPROW  => '2023_',
    LIMIT    => 20
}

# ── 7. Scanner les 10 premières lignes avec info + energy ───────────────────
scan 'energy_benchmarking', {
    COLUMNS => ['info:name', 'info:type', 'energy:site_eui', 'energy:star_score'],
    LIMIT   => 10
}

# ── 8. Filtrer les bâtiments avec site_eui > 300 ────────────────────────────
scan 'energy_benchmarking', {
    FILTER => "SingleColumnValueFilter('energy', 'site_eui', >, 'binary:300.0')",
    LIMIT  => 10
}

# ── 9. Filtrer par type de propriété ────────────────────────────────────────
scan 'energy_benchmarking', {
    FILTER => "SingleColumnValueFilter('info', 'type', =, 'binary:Office')",
    LIMIT  => 10
}

# ── 10. Statistiques de la table ─────────────────────────────────────────────
status
list

exit
HBASE_COMMANDS

#!/bin/bash
# create_table.sh — Création de la table HBase energy_benchmarking
# À exécuter depuis le conteneur hadoop-master
# Usage : bash create_table.sh

echo "Création de la table HBase energy_benchmarking..."

# Passer les commandes au shell HBase via un heredoc
hbase shell << 'HBASE_COMMANDS'

# Supprimer la table si elle existe déjà
disable 'energy_benchmarking' 2>/dev/null
drop 'energy_benchmarking' 2>/dev/null

# Créer la table avec 4 column families
create 'energy_benchmarking',
    {NAME => 'info',      VERSIONS => 1},
    {NAME => 'energy',    VERSIONS => 1},
    {NAME => 'emissions', VERSIONS => 1},
    {NAME => 'location',  VERSIONS => 1}

# Vérifier la création
describe 'energy_benchmarking'

# Insérer un exemple de test
put 'energy_benchmarking', '2022_101722', 'info:name',        '500 W Monroe'
put 'energy_benchmarking', '2022_101722', 'info:type',        'Office'
put 'energy_benchmarking', '2022_101722', 'info:zip_code',    '60661'
put 'energy_benchmarking', '2022_101722', 'info:year_built',  '1985'
put 'energy_benchmarking', '2022_101722', 'info:community',   'THE LOOP'
put 'energy_benchmarking', '2022_101722', 'energy:site_eui',  '85.5'
put 'energy_benchmarking', '2022_101722', 'energy:star_score','72'
put 'energy_benchmarking', '2022_101722', 'energy:elec_kbtu', '12500000'
put 'energy_benchmarking', '2022_101722', 'energy:gas_kbtu',  '4300000'
put 'energy_benchmarking', '2022_101722', 'emissions:ghg_total',     '15316.5'
put 'energy_benchmarking', '2022_101722', 'emissions:ghg_intensity', '4.8'
put 'energy_benchmarking', '2022_101722', 'location:lat', '41.876543'
put 'energy_benchmarking', '2022_101722', 'location:lon', '-87.623456'

# Lire la ligne insérée
get 'energy_benchmarking', '2022_101722'

exit
HBASE_COMMANDS

echo "Table HBase créée et testée avec succès !"

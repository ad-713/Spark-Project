#!/bin/bash

# Create data directory
mkdir -p data/csv_dumps

# Header for the CSV
HEADER="id;id_fantoir;numero;rep;nom_voie;code_postal;code_insee;nom_commune;code_insee_ancienne_commune;nom_ancienne_commune;x;y;lon;lat;type_position;alias;nom_ld;libelle_acheminement;nom_afnor;source_position;source_nom_voie;certification_commune;cad_parcelles"

# Initial addresses
for n in $(seq 1 50); do
    day=$(date -d "2025-01-01 +$n days" +%Y-%m-%d)
    FILE="data/csv_dumps/dump-$day.csv"
    echo "$HEADER" > "$FILE"
    
    # Generate 100 base addresses
    for i in $(seq 1 100); do
        echo "id-$i;fantoir-$i;$i;;Street $i;75001;75001;Paris;;;1.0;2.0;2.35;48.85;flow;;;Paris;Street $i;GPS;OSM;1;P1" >> "$FILE"
    done
    
    # Add churn: some new, some modified, some removed in next iterations
    # On day n, we add address id-new-$n
    echo "id-new-$n;fantoir-new-$n;$n;;New Street $n;92000;92000;Nanterre;;;3.0;4.0;2.20;48.90;flow;;;Nanterre;New Street $n;GPS;OSM;1;P2" >> "$FILE"

    # Modify id-1 on even days
    if (( n % 2 == 0 )); then
       sed -i "s/Street 1;75001/Street 1 Modified;75001/" "$FILE"
    fi
    
    # Remove id-50 after day 25
    if [ $n -gt 25 ]; then
       sed -i "/id-50;/d" "$FILE"
    fi
done

echo "Mock data generated in data/csv_dumps/"

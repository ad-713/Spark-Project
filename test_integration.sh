#!/bin/bash

# Cleanup previous runs
rm -rf bal.db bal_latest data/dumps temp_dumps

echo "Starting integration test..."

for n in $(seq 1 50); do 
    day=$(date -d "2025-01-01 +$n days" +%Y-%m-%d)
    echo "Processing day $n: $day"
    ./run_daily_file_integration.sh "$day" "data/csv_dumps/dump-$day.csv"
    ./run_report.sh
done

echo "Recomputing dump for 2025-01-24..."
mkdir -p temp_dumps/dumpA
./recompute_and_extract_dump_at_date.sh "2025-01-24" "temp_dumps/dumpA"

echo "Recomputing dump for 2025-02-10..."
mkdir -p temp_dumps/dumpB
./recompute_and_extract_dump_at_date.sh "2025-02-10" "temp_dumps/dumpB"

echo "Comparing dumpA and dumpB..."
./compute_diff_between_files.sh "temp_dumps/dumpA" "temp_dumps/dumpB"

echo "Integration test finished."

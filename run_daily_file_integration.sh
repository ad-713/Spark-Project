#!/bin/bash
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <csv_path> <date>"
    exit 1
fi
mvn exec:java -Dexec.mainClass="fr.esilv.spark.SparkMain" -Dexec.args="dailyIntegration $1 $2"

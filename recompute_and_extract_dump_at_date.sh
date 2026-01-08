#!/bin/bash
if [ "$#" -ne 1 ]; then
    echo "Usage: $0 <date>"
    exit 1
fi
mvn exec:java -Dexec.mainClass="fr.esilv.spark.SparkMain" -Dexec.args="recompute $1"

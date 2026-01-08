#!/bin/bash
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <pathA> <pathB>"
    exit 1
fi
mvn exec:java -Dexec.mainClass="fr.esilv.spark.SparkMain" -Dexec.args="computeDiff $1 $2"

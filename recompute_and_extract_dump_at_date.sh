#!/bin/bash
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <date> <outputDir>"
    exit 1
fi
JAR_PATH=$(ls target/spark-project-1.0-SNAPSHOT.jar 2>/dev/null)
if [ -z "$JAR_PATH" ]; then
    echo "Error: Jar not found."
    exit 1
fi
spark-submit --class fr.esilv.spark.SparkMain "$JAR_PATH" recompute "$1" "$2"

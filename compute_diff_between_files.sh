#!/bin/bash
if [ "$#" -ne 2 ]; then
    echo "Usage: $0 <parquetDir1> <parquetDir2>"
    exit 1
fi
JAR_PATH=$(ls target/spark-project-1.0-SNAPSHOT.jar 2>/dev/null)
if [ -z "$JAR_PATH" ]; then
    echo "Error: Jar not found."
    exit 1
fi
spark-submit --class fr.esilv.spark.SparkMain "$JAR_PATH" computeDiff "$1" "$2"

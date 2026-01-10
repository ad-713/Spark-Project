# Spark BAL Addresses Project

This project implements an automated solution using Apache Spark to efficiently store and manage French BAL (Base Adresse Locale) files with long-term retention (>= 30 years). Instead of saving full daily dumps, it stores only incremental differences (Insertions, Updates, Deletions) to optimize storage space.

## Table of Contents
- [Architecture](#architecture)
- [Storage Strategy](#storage-strategy)
- [Prerequisites](#prerequisites)
- [Building the Project](#building-the-project)
- [Usage](#usage)
  - [1. Daily Integration](#1-daily-integration)
  - [2. Daily Report](#2-daily-report)
  - [3. Recompute Dump at Date](#3-recompute-dump-at-date)
  - [4. Diff Between Files](#4-diff-between-files)
- [Testing](#testing)

## Architecture

The project is built with Java and Spark, using Maven for dependency management. It processes daily CSV dumps of French addresses and manages two main storage areas:
- `bal.db/bal_diff`: A Hive-like structure (Parquet files) partitioned by day, containing only the changes (diffs).
- `bal_latest`: A Parquet dataset representing the most recent state of all addresses.

## Storage Strategy

To handle 30+ years of daily dumps without exploding storage (estimated at 21 Peta for naive storage), this solution:
1. Compares the new daily CSV with the `bal_latest` data.
2. Identifies:
   - **INS**: New addresses inserted.
   - **UPD**: Addresses with modified attributes.
   - **DEL**: Addresses removed from the source.
3. Saves these differences in a partitioned Parquet table `bal.db/bal_diff/day=YYYY-MM-DD/`.
4. Updates `bal_latest` to reflect the new state.

## Prerequisites
- Java 17
- Maven 3.x
- Apache Spark 3.5.x
- A Unix-like environment (or Git Bash on Windows) for shell scripts.

## Building the Project

Compile the project and create the shaded JAR using Maven:

```bash
mvn clean install
```

The resulting JAR will be located at [`target/spark-project-1.0-SNAPSHOT.jar`](target/spark-project-1.0-SNAPSHOT.jar).

## Usage

The project provides 4 batch shell scripts for daily operations.

### 1. Daily Integration
Integrates a daily CSV dump by calculating differences and updating the latest state.

```bash
./run_daily_file_integration.sh ${date} ${csvFile}
```
- **Example**: `./run_daily_file_integration.sh 2025-01-02 c:/data/dump-2025-01-02.csv`

### 2. Daily Report
Prints aggregate statistics on the latest data, such as the total number of addresses per department.

```bash
./run_report.sh
```

### 3. Recompute Dump at Date
Reconstructs the full address dump as it was at a specific requested date by replaying diffs.

```bash
./recompute_and_extract_dump_at_date.sh ${date} ${outputDir}
```
- **Example**: `./recompute_and_extract_dump_at_date.sh 2025-01-24 c:/temp/dumpA`

### 4. Diff Between Files
Computes differences between two Parquet datasets.

```bash
./compute_diff_between_files.sh ${parquetDir1} ${parquetDir2}
```
- **Example**: `./compute_diff_between_files.sh c:/temp/dumpA c:/temp/dumpB`

## Testing

An integration test script is provided to simulate 50 days of data integration and verify recomputation/diff features.

```bash
./test_integration.sh
```

### Stored Data Structure after Test
After running the integration loop, your workspace will contain:
- `bal.db/bal_diff/day=.../`: One Parquet file per day.
- `bal_latest/`: The current state in Parquet format.

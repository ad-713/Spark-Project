# Spark Project Architecture & Plan

## 1. Overview
This project is a Spark application written in Java to manage French address data (`adresses-france.csv`). It handles daily updates by computing differences (diffs) between the current state and new data, allows generating reports, reconstructing the dataset at a specific date, and comparing arbitrary files.

## 2. Data Schema
Based on the provided rules, the CSV schema is:

| Column Name | Type |
|---|---|
| id | String |
| id_fantoir | String |
| numero | String |
| rep | String |
| nom_voie | String |
| code_postal | String |
| code_insee | String |
| nom_commune | String |
| code_insee_ancienne_commune | String |
| nom_ancienne_commune | String |
| x | Double |
| y | Double |
| lon | Double |
| lat | Double |
| type_position | String |
| alias | String |
| nom_ld | String |
| libelle_acheminement | String |
| nom_afnor | String |
| source_position | String |
| source_nom_voie | String |
| certification_commune | String |
| cad_parcelles | String |

*Note: Spark `StructType` will be used to enforce this schema.*

## 3. Storage Strategy
We will use **Parquet** for internal storage due to its performance and schema preservation.

*   **Latest State**: `data/latest` (Parquet) - Represents the current full dataset.
*   **Diffs**: `data/diffs/YYYY-MM-DD` (Parquet) - Contains records that were Added, Removed, or Modified on that date.
    *   Schema for Diff: Inherits Address Schema + `diff_type` (String: "ADD", "REMOVE", "MODIFIED").

## 4. Features & Logic

### 4.1. Daily Integration (`dailyIntegration`)
*   **Input**: A new CSV file (e.g., `adresses-france-2026-01-09.csv`) and the target date.
*   **Process**:
    1.  Load New CSV ($N$).
    2.  Load Existing Latest Parquet ($L$). (If empty, $L = \emptyset$).
    3.  **Compute Diff**:
        *   **Added**: Rows in $N$ with IDs not in $L$.
        *   **Removed**: Rows in $L$ with IDs not in $N$.
        *   **Modified**: Rows with same ID but different content.
    4.  Save Diff to `data/diffs/<DATE>`.
    5.  Overwrite `data/latest` with $N$.

```mermaid
graph TD
    A[New CSV File] -->|Read| B(Spark DataFrame N)
    C[data/latest Parquet] -->|Read| D(Spark DataFrame L)
    B --> E{Diff Logic}
    D --> E
    E -->|Output| F[Diff DataFrame]
    F -->|Write| G[data/diffs/YYYY-MM-DD]
    B -->|Overwrite| C
```

### 4.2. Report (`report`)
*   **Input**: `data/latest`
*   **Process**:
    1.  Load `data/latest`.
    2.  Aggregate data (e.g., Count of addresses per `code_postal` or `nom_commune`).
*   **Output**: Print stats to console or save to text file.

### 4.3. Recompute (`recompute`)
*   **Input**: Target Date ($T$).
*   **Logic**:
    *   This usually requires a baseline.
    *   *Strategy A (Reverse)*: Start from `latest` and apply diffs in reverse until $T$.
    *   *Strategy B (Forward)*: Start from an empty state and apply all diffs from day 1 up to $T$.
    *   *Selected Strategy*: **Forward Replay**. We assume we have diff history. If we don't have a baseline, we assume the first diff was the initial load (all "ADDED").
    *   *Algorithm*:
        1.  Identify all diff folders `<= T`.
        2.  Load them.
        3.  Apply changes sequentially:
            *   `ADD`: Insert record.
            *   `REMOVE`: Delete record by ID.
            *   `MODIFIED`: Update record by ID.
    *   *Output*: Save reconstructed state to `data/dumps/<DATE>`.

### 4.4. Generic Diff (`computeDiff`)
*   **Input**: File Path A, File Path B.
*   **Process**:
    1.  Load A and B.
    2.  Find A - B (Rows in A not in B).
    3.  Find B - A (Rows in B not in A).
*   **Output**: Show/Save discrepancies.

## 5. Technical Stack
*   **Language**: Java 17
*   **Build Tool**: Maven
*   **Framework**: Apache Spark 3.5.0 (or similar stable version)
*   **Testing**: JUnit 5

## 6. Execution Plan

### Step 1: Project Setup
*   Create `pom.xml`.
*   Create directory structure.

### Step 2: Implementation
*   `SparkMain.java`: Entry point handling CLI arguments.
*   `AddressSchema.java`: Singleton for StructType.
*   `DiffUtils.java`: Logic for comparing DataFrames.
*   `JobRunner.java`: Service class handling the 4 features.

### Step 3: Scripts
*   `run_daily_file_integration.sh`
*   `run_report.sh`
*   `recompute_and_extract_dump_at_date.sh`
*   `compute_diff_between_files.sh`

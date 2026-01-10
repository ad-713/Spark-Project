# Implementation Plan - Spark BAL Address Project

## 1. Project Configuration (`pom.xml`)
- Ensure `spark-sql` and `spark-core` dependencies (version 3.5.0 or compatible).
- Configure `maven-shade-plugin` or `maven-assembly-plugin` to create a fat JAR (uber-jar) containing dependencies if necessary, or rely on provided Spark environment. *Self-correction: `spark-submit` usually provides Spark libs, so `provided` scope is best.*

## 2. Java Implementation (`SparkMain.java`)

### Structure
Entry point processing `args[0]` to switch between modes.

### Feature 1: `dailyIntegration`
- **Args**: `date` (String YYYY-MM-DD), `csvPath` (String)
- **Inputs**:
  - `csvFile`: Read with `AddressSchema`.
  - `bal_latest`: Read parquet from `bal_latest/`. If missing, treat as empty.
- **Logic**:
  - `df_new` = load CSV.
  - `df_old` = load `bal_latest`.
  - **Diff Calculation**:
    - `added`: Rows in `new` not in `old` (by ID). Status = "INS".
    - `removed`: Rows in `old` not in `new` (by ID). Status = "DEL".
    - `modified`: Rows in both (by ID) but content differs. Status = "UPD". (Take content from `new`).
    - Union all changes.
    - Add column `day` = literal(`date`).
  - **Storage**:
    - Write diff to `bal.db/bal_diff` format `parquet`, partitionBy `day`, mode `append`.
    - Write `df_new` to `bal_latest/` format `parquet`, mode `overwrite`.

### Feature 2: `report`
- **Args**: None.
- **Input**: `bal_latest/`
- **Logic**:
  - Load parquet.
  - Extract `department` from `code_postal` (first 2 chars).
  - Aggregate: Count per department.
  - Print Top 20 departments.
  - Print total count.

### Feature 3: `recompute`
- **Args**: `date` (YYYY-MM-DD), `outputDir` (String)
- **Input**: `bal.db/bal_diff`
- **Logic**:
  - Read `bal.db/bal_diff`.
  - Filter `day <= date`.
  - **Reconstruction Strategy (Windowing)**:
    - Group by `id`.
    - Window spec: `PartitionBy(id) OrderBy(day DESC)`.
    - Rank 1 = latest change for this ID as of `date`.
    - Filter `rank == 1`.
    - Filter `status != 'DEL'` (If latest action was delete, address doesn't exist).
  - **Output**:
    - Write result to `outputDir` (parquet).

### Feature 4: `computeDiff`
- **Args**: `dir1`, `dir2`
- **Logic**:
  - Read Parquet dir1, dir2.
  - Generic diff (A-B and B-A).
  - Print statistics (Count only in A, Count only in B, Count differing).

## 3. Shell Scripts
All scripts must use `spark-submit`.

- `run_daily_file_integration.sh ${date} ${csvFile}`
  - `spark-submit --class fr.esilv.spark.SparkMain target/project.jar dailyIntegration ${date} ${csvFile}`
- `run_report.sh`
  - `spark-submit --class fr.esilv.spark.SparkMain target/project.jar report`
- `recompute_and_extract_dump_at_date.sh ${date} ${outputDir}`
  - `spark-submit ... recompute ${date} ${outputDir}`
- `compute_diff_between_files.sh ${dir1} ${dir2}`
  - `spark-submit ... computeDiff ${dir1} ${dir2}`

## 4. Testing Strategy (`test_integration.sh`)
- **Setup**: Create a local dir for testing.
- **Mock Data**: Create a simple python or bash script to generate 50 CSVs with slight changes (simulating churn).
- **Execution**:
  - Run the loop provided in the prompt.
  - Assert existence of `bal.db/bal_diff/day=...`
  - Assert `bal_latest` exists.

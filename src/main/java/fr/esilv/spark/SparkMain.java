package fr.esilv.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.SparkSession;
import java.io.File;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Comparator;

public class SparkMain {

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: SparkMain <command> [args]");
            System.err.println("Commands: dailyIntegration, report, recompute, computeDiff");
            System.exit(1);
        }

        String command = args[0];

        SparkSession spark = SparkSession.builder()
                .appName("Spark BAL Address Project")
                .master("local[*]")
                .getOrCreate();

        try {
            switch (command) {
                case "dailyIntegration":
                    if (args.length < 3) {
                        System.err.println("Usage: SparkMain dailyIntegration <csvPath> <date>");
                        System.exit(1);
                    }
                    dailyIntegration(spark, args[1], args[2]);
                    break;
                case "report":
                    report(spark);
                    break;
                case "recompute":
                    if (args.length < 2) {
                        System.err.println("Usage: SparkMain recompute <date>");
                        System.exit(1);
                    }
                    recompute(spark, args[1]);
                    break;
                case "computeDiff":
                    if (args.length < 3) {
                        System.err.println("Usage: SparkMain computeDiff <pathA> <pathB>");
                        System.exit(1);
                    }
                    computeDiff(spark, args[1], args[2]);
                    break;
                default:
                    System.err.println("Unknown command: " + command);
                    System.exit(1);
            }
        } finally {
            spark.stop();
        }
    }

    private static void dailyIntegration(SparkSession spark, String csvPath, String date) {
        System.out.println("Processing daily integration for date: " + date);
        
        // Load new data
        Dataset<Row> newData = spark.read()
                .option("header", "true")
                .option("delimiter", ";")
                .schema(AddressSchema.getAddressSchema())
                .csv(csvPath);

        // Load latest data (if exists)
        String latestPath = "data/latest";
        Dataset<Row> latestData;
        if (new File(latestPath).exists() && new File(latestPath).list().length > 0) {
            latestData = spark.read().parquet(latestPath);
        } else {
            latestData = spark.createDataFrame(java.util.Collections.emptyList(), AddressSchema.getAddressSchema());
        }

        // Compute Diffs
        // Added: in newData but not in latestData
        Dataset<Row> added = newData.join(latestData, newData.col("id").equalTo(latestData.col("id")), "left_anti")
                .withColumn("diff_type", functions.lit("ADD"));

        // Removed: in latestData but not in newData
        Dataset<Row> removed = latestData.join(newData, latestData.col("id").equalTo(newData.col("id")), "left_anti")
                .withColumn("diff_type", functions.lit("REMOVE"));

        // Modified: same ID but different content (this is a simplification, ideally check all columns)
        // For simplicity, we compare the entire row. We use hash or join on all columns except ID.
        Dataset<Row> modified = newData.join(latestData, "id")
                .where(newData.col("nom_voie").notEqual(latestData.col("nom_voie")) // simplified check
                        .or(newData.col("numero").notEqual(latestData.col("numero")))
                        .or(newData.col("code_postal").notEqual(latestData.col("code_postal"))))
                .select(newData.col("*"))
                .withColumn("diff_type", functions.lit("MODIFIED"));

        // Combine diffs
        Dataset<Row> allDiffs = added.unionByName(removed, true).unionByName(modified, true);

        // Save Diffs
        String diffPath = "data/diffs/" + date;
        allDiffs.write().mode("overwrite").parquet(diffPath);

        // Update Latest
        newData.write().mode("overwrite").parquet(latestPath);
        
        System.out.println("Daily integration completed.");
    }

    private static void report(SparkSession spark) {
        System.out.println("Generating report...");
        String latestPath = "data/latest";
        if (!(new File(latestPath).exists())) {
            System.err.println("No latest data found.");
            return;
        }

        Dataset<Row> latestData = spark.read().parquet(latestPath);
        
        System.out.println("Total addresses: " + latestData.count());
        
        System.out.println("Top 10 cities by address count:");
        latestData.groupBy("nom_commune")
                .count()
                .orderBy(functions.desc("count"))
                .show(10);
                
        System.out.println("Addresses by type of position:");
        latestData.groupBy("type_position")
                .count()
                .show();
    }

    private static void recompute(SparkSession spark, String targetDate) {
        System.out.println("Recomputing state for date: " + targetDate);
        
        File diffsDir = new File("data/diffs");
        if (!diffsDir.exists()) {
            System.err.println("No diffs history found.");
            return;
        }

        String[] diffDates = diffsDir.list();
        if (diffDates == null) return;
        
        Arrays.sort(diffDates);

        Dataset<Row> state = spark.createDataFrame(java.util.Collections.emptyList(), AddressSchema.getAddressSchema());

        for (String date : diffDates) {
            if (date.compareTo(targetDate) > 0) break;
            
            Dataset<Row> diff = spark.read().parquet("data/diffs/" + date);
            
            Dataset<Row> added = diff.filter(functions.col("diff_type").equalTo("ADD")).drop("diff_type");
            Dataset<Row> removed = diff.filter(functions.col("diff_type").equalTo("REMOVE")).drop("diff_type");
            Dataset<Row> modified = diff.filter(functions.col("diff_type").equalTo("MODIFIED")).drop("diff_type");

            // Apply: State = (State - Removed - Modified_Old) + Added + Modified_New
            // Since our 'modified' in diff is the NEW version:
            state = state.join(removed, state.col("id").equalTo(removed.col("id")), "left_anti");
            state = state.join(modified, state.col("id").equalTo(modified.col("id")), "left_anti");
            state = state.unionByName(added).unionByName(modified);
        }

        String outputPath = "data/dumps/" + targetDate;
        state.write().mode("overwrite").parquet(outputPath);
        System.out.println("Recomputed state saved to: " + outputPath);
    }

    private static void computeDiff(SparkSession spark, String pathA, String pathB) {
        System.out.println("Computing diff between " + pathA + " and " + pathB);
        
        Dataset<Row> dfA = spark.read().option("header", "true").option("delimiter", ";").schema(AddressSchema.getAddressSchema()).csv(pathA);
        Dataset<Row> dfB = spark.read().option("header", "true").option("delimiter", ";").schema(AddressSchema.getAddressSchema()).csv(pathB);

        Dataset<Row> onlyInA = dfA.except(dfB);
        Dataset<Row> onlyInB = dfB.except(dfA);

        System.out.println("Rows only in A: " + onlyInA.count());
        onlyInA.show(5);
        
        System.out.println("Rows only in B: " + onlyInB.count());
        onlyInB.show(5);
    }
}

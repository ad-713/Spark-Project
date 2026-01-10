package fr.esilv.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import java.io.File;

public class SparkMain {

    private static final String DIFF_PATH = "bal.db/bal_diff";
    private static final String LATEST_PATH = "bal_latest";

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: SparkMain <command> [args]");
            System.err.println("Commands: dailyIntegration, report, recompute, computeDiff");
            System.exit(1);
        }

        String command = args[0];

        SparkSession spark = SparkSession.builder()
                .appName("Spark BAL Address Project")
                .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
                .master("local[*]")
                .getOrCreate();

        try {
            switch (command) {
                case "dailyIntegration":
                    if (args.length < 3) {
                        System.err.println("Usage: SparkMain dailyIntegration <date> <csvPath>");
                        System.exit(1);
                    }
                    dailyIntegration(spark, args[1], args[2]);
                    break;
                case "report":
                    report(spark);
                    break;
                case "recompute":
                    if (args.length < 3) {
                        System.err.println("Usage: SparkMain recompute <date> <outputDir>");
                        System.exit(1);
                    }
                    recompute(spark, args[1], args[2]);
                    break;
                case "computeDiff":
                    if (args.length < 3) {
                        System.err.println("Usage: SparkMain computeDiff <path1> <path2>");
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

    private static void dailyIntegration(SparkSession spark, String date, String csvPath) {
        System.out.println("Processing daily integration for date: " + date);
        
        Dataset<Row> newData = spark.read()
                .option("header", "true")
                .option("delimiter", ";")
                .schema(AddressSchema.getAddressSchema())
                .csv(csvPath)
                .drop("day"); // ensure no collision if exists

        Dataset<Row> latestData;
        if (new File(LATEST_PATH).exists()) {
            latestData = spark.read().parquet(LATEST_PATH);
        } else {
            latestData = spark.createDataFrame(java.util.Collections.emptyList(), AddressSchema.getAddressSchema());
        }

        // Diff calculation
        // ADDED
        Dataset<Row> added = newData.join(latestData, newData.col("id").equalTo(latestData.col("id")), "left_anti")
                .withColumn("diff_status", functions.lit("INS"));

        // REMOVED
        Dataset<Row> removed = latestData.join(newData, latestData.col("id").equalTo(newData.col("id")), "left_anti")
                .withColumn("diff_status", functions.lit("DEL"));

        // UPDATED
        // We join on ID and then check if any other column changed. 
        // A simple way is to use hash or just compare relevant columns.
        // For efficiency in this project, we'll compare the whole row except diff_status.
        Dataset<Row> modified = newData.join(latestData, "id")
                .where(newData.col("nom_voie").notEqual(latestData.col("nom_voie"))
                        .or(newData.col("numero").notEqual(latestData.col("numero")))
                        .or(newData.col("code_postal").notEqual(latestData.col("code_postal")))
                        .or(newData.col("nom_commune").notEqual(latestData.col("nom_commune")))
                        .or(newData.col("lon").notEqual(latestData.col("lon")))
                        .or(newData.col("lat").notEqual(latestData.col("lat"))))
                .select(newData.col("*"))
                .withColumn("diff_status", functions.lit("UPD"));

        Dataset<Row> allDiffs = added.unionByName(removed, true).unionByName(modified, true)
                .withColumn("day", functions.lit(date));

        // Save Diffs partitioned by day
        allDiffs.write().mode("append").partitionBy("day").parquet(DIFF_PATH);

        // Update Latest
        newData.write().mode("overwrite").parquet(LATEST_PATH);
        
        System.out.println("Integration completed. Saved to " + DIFF_PATH + "/day=" + date);
    }

    private static void report(SparkSession spark) {
        System.out.println("Latest Data Report:");
        if (!new File(LATEST_PATH).exists()) {
            System.out.println("No data available.");
            return;
        }

        Dataset<Row> latest = spark.read().parquet(LATEST_PATH);
        long total = latest.count();
        System.out.println("Total addresses: " + total);

        latest.withColumn("dept", functions.substring(functions.col("code_postal"), 0, 2))
                .groupBy("dept")
                .count()
                .orderBy(functions.desc("count"))
                .show(20);
    }

    private static void recompute(SparkSession spark, String date, String outputDir) {
        System.out.println("Recomputing dump as-of " + date + " into " + outputDir);
        
        if (!new File(DIFF_PATH).exists()) {
            System.err.println("No diff data found.");
            return;
        }

        Dataset<Row> diffs = spark.read().parquet(DIFF_PATH)
                .filter(functions.col("day").leq(date));

        // Use window function to get the latest status for each ID
        WindowSpec window = Window.partitionBy("id").orderBy(functions.col("day").desc());

        Dataset<Row> reconstructed = diffs.withColumn("rank", functions.row_number().over(window))
                .filter(functions.col("rank").equalTo(1))
                .filter(functions.col("diff_status").notEqual("DEL"))
                .drop("rank", "diff_status", "day");

        reconstructed.write().mode("overwrite").parquet(outputDir);
        System.out.println("Recompute finished. Count: " + reconstructed.count());
    }

    private static void computeDiff(SparkSession spark, String path1, String path2) {
        System.out.println("Computing diff between " + path1 + " and " + path2);
        
        Dataset<Row> df1 = spark.read().parquet(path1);
        Dataset<Row> df2 = spark.read().parquet(path2);

        long count1 = df1.count();
        long count2 = df2.count();

        Dataset<Row> onlyIn1 = df1.except(df2);
        Dataset<Row> onlyIn2 = df2.except(df1);

        System.out.println("Dataset 1 count: " + count1);
        System.out.println("Dataset 2 count: " + count2);
        System.out.println("Rows only in 1: " + onlyIn1.count());
        System.out.println("Rows only in 2: " + onlyIn2.count());
        
        if (onlyIn1.count() > 0) {
            System.out.println("Sample rows only in 1:");
            onlyIn1.show(5);
        }
    }
}

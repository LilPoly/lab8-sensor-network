package com.example;

import static org.apache.spark.sql.functions.col;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import scala.Tuple2;

/**
 * Індекс слів (RDD) та пошук за метаданими (Spark SQL).
 * Формат рядка даних: посилання|метадані через кому|текст сторінки
 * Аргументи: слово_для_пошуку значення_метаданих
 */
public class App {

    public static void main(String[] args) {
        String word = args[0].toLowerCase();
        String meta = args[1].toLowerCase();

        SparkSession spark = SparkSession.builder().appName("lab9").getOrCreate();
        JavaSparkContext sc = new JavaSparkContext(spark.sparkContext());
        sc.setLogLevel("WARN");

        JavaRDD<String[]> pages = sc.textFile("data/pages.txt")
                .filter(line -> !line.trim().isEmpty())
                .map(line -> line.split("\\|", 3));

        // 1. Індекс: слово -> список посилань
        JavaPairRDD<String, List<String>> index = pages
                .flatMapToPair(page -> Arrays.stream(page[2].toLowerCase().split("[^\\p{L}\\p{N}]+"))
                        .filter(w -> !w.isEmpty())
                        .map(w -> new Tuple2<>(w, page[0]))
                        .iterator())
                .groupByKey()
                .mapValues(links -> {
                    TreeSet<String> unique = new TreeSet<>();
                    links.forEach(unique::add);
                    List<String> result = new ArrayList<>(unique);
                    return result;
                })
                .sortByKey()
                .cache();

        System.out.println("=== Завдання 1: індекс слів ===");
        index.collect().forEach(pair -> System.out.println(pair._1() + " -> " + pair._2()));
        index.saveAsTextFile("output/task1");

        // 2. Тимчасова таблиця: значення метаданих, посилання
        JavaRDD<Row> rows = pages.flatMap(page -> Arrays.stream(page[1].split(","))
                .map(m -> RowFactory.create(m.trim().toLowerCase(), page[0]))
                .iterator());
        StructType schema = new StructType()
                .add("metadata", DataTypes.StringType)
                .add("link", DataTypes.StringType);
        spark.createDataFrame(rows, schema).createOrReplaceTempView("metadata_links");

        System.out.println("=== Завдання 2: таблиця metadata_links ===");
        Dataset<Row> table = spark.sql("SELECT metadata, link FROM metadata_links ORDER BY metadata, link");
        table.show(100, false);
        table.write().option("header", true).csv("output/task2");

        // 3. Пошук за словом
        System.out.println("=== Завдання 3: пошук слова \"" + word + "\" ===");
        List<List<String>> found = index.lookup(word);
        List<String> links = found.isEmpty() ? new ArrayList<>() : found.get(0);
        System.out.println(links.isEmpty() ? "Нічого не знайдено" : String.join("\n", links));
        sc.parallelize(links, 1).saveAsTextFile("output/task3");

        // 4. Пошук за метаданими
        System.out.println("=== Завдання 4: пошук за метаданими \"" + meta + "\" ===");
        Dataset<Row> result = spark.table("metadata_links")
                .where(col("metadata").equalTo(meta))
                .orderBy("link");
        result.show(100, false);
        result.write().option("header", true).csv("output/task4");

        spark.stop();
    }
}

package com.example;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Кластеризація точок (x,y) методом k-середніх.
 * Map: визначає найближчий центр. Combine: додає координати.
 * Reduce: обчислює новий центр. Кожна ітерація - окреме MapReduce-завдання.
 * Аргументи: вхідні_дані вихідний_каталог k макс_ітерацій
 */
public class KMeans {

    private static final String CENTERS = "kmeans.centers";
    private static final double EPS = 0.001;

    static double[] parsePoint(String line) {
        String[] p = line.split(",");
        return new double[] {Double.parseDouble(p[0].trim()), Double.parseDouble(p[1].trim())};
    }

    static String encode(List<double[]> centers) {
        StringBuilder sb = new StringBuilder();
        for (double[] c : centers) {
            sb.append(c[0]).append(',').append(c[1]).append(';');
        }
        return sb.toString();
    }

    static List<double[]> decode(String s) {
        List<double[]> centers = new ArrayList<>();
        for (String part : s.split(";")) {
            centers.add(parsePoint(part));
        }
        return centers;
    }

    static int nearest(double[] p, List<double[]> centers) {
        int best = 0;
        double bestDist = Double.MAX_VALUE;
        for (int i = 0; i < centers.size(); i++) {
            double dx = p[0] - centers.get(i)[0];
            double dy = p[1] - centers.get(i)[1];
            double dist = dx * dx + dy * dy;
            if (dist < bestDist) {
                bestDist = dist;
                best = i;
            }
        }
        return best;
    }

    /** Значення: "сумаX,сумаY,кількість". */
    public static class AssignMapper extends Mapper<LongWritable, Text, IntWritable, Text> {
        private List<double[]> centers;

        @Override
        protected void setup(Context context) {
            centers = decode(context.getConfiguration().get(CENTERS));
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            if (value.toString().trim().isEmpty()) {
                return;
            }
            double[] p = parsePoint(value.toString());
            context.write(new IntWritable(nearest(p, centers)), new Text(p[0] + "," + p[1] + ",1"));
        }
    }

    static double[] sum(Iterable<Text> values) {
        double[] total = new double[3];
        for (Text value : values) {
            String[] p = value.toString().split(",");
            for (int i = 0; i < 3; i++) {
                total[i] += Double.parseDouble(p[i]);
            }
        }
        return total;
    }

    public static class SumCombiner extends Reducer<IntWritable, Text, IntWritable, Text> {
        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            double[] t = sum(values);
            context.write(key, new Text(t[0] + "," + t[1] + "," + t[2]));
        }
    }

    public static class CenterReducer extends Reducer<IntWritable, Text, IntWritable, Text> {
        @Override
        protected void reduce(IntWritable key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            double[] t = sum(values);
            context.write(key, new Text((t[0] / t[2]) + "," + (t[1] / t[2])));
        }
    }

    /** Фінальний крок: підписуємо кожну точку номером кластера. */
    public static class LabelMapper extends Mapper<LongWritable, Text, IntWritable, Text> {
        private List<double[]> centers;

        @Override
        protected void setup(Context context) {
            centers = decode(context.getConfiguration().get(CENTERS));
        }

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            if (value.toString().trim().isEmpty()) {
                return;
            }
            context.write(new IntWritable(nearest(parsePoint(value.toString()), centers) + 1), value);
        }
    }

    private static BufferedReader open(FileSystem fs, Path path) throws IOException {
        return new BufferedReader(new InputStreamReader(fs.open(path), StandardCharsets.UTF_8));
    }

    public static void main(String[] args) throws Exception {
        Path input = new Path(args[0]);
        String output = args[1];
        int k = Integer.parseInt(args[2]);
        int maxIterations = Integer.parseInt(args[3]);

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(conf);

        // Початкові центри: перші k різних точок файлу
        List<double[]> centers = new ArrayList<>();
        try (BufferedReader reader = open(fs, input)) {
            String line;
            while (centers.size() < k && (line = reader.readLine()) != null) {
                if (line.trim().isEmpty()) {
                    continue;
                }
                double[] p = parsePoint(line);
                boolean duplicate = false;
                for (double[] c : centers) {
                    duplicate |= c[0] == p[0] && c[1] == p[1];
                }
                if (!duplicate) {
                    centers.add(p);
                }
            }
        }
        if (centers.size() < k) {
            throw new IllegalArgumentException("Різних точок менше, ніж k");
        }

        for (int iteration = 1; iteration <= maxIterations; iteration++) {
            conf.set(CENTERS, encode(centers));
            Path out = new Path(output + "/iter" + iteration);
            Job job = Job.getInstance(conf, "kmeans-iter-" + iteration);
            job.setJarByClass(KMeans.class);
            job.setMapperClass(AssignMapper.class);
            job.setCombinerClass(SumCombiner.class);
            job.setReducerClass(CenterReducer.class);
            job.setOutputKeyClass(IntWritable.class);
            job.setOutputValueClass(Text.class);
            FileInputFormat.addInputPath(job, input);
            FileOutputFormat.setOutputPath(job, out);
            if (!job.waitForCompletion(true)) {
                System.exit(1);
            }

            // Порожній кластер зберігає попередній центр
            List<double[]> updated = new ArrayList<>(centers);
            try (BufferedReader reader = open(fs, new Path(out, "part-r-00000"))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    String[] parts = line.split("\t");
                    updated.set(Integer.parseInt(parts[0]), parsePoint(parts[1]));
                }
            }

            double shift = 0;
            for (int i = 0; i < k; i++) {
                shift = Math.max(shift, Math.hypot(updated.get(i)[0] - centers.get(i)[0],
                        updated.get(i)[1] - centers.get(i)[1]));
            }
            centers = updated;
            System.out.println("Ітерація " + iteration + ": максимальний зсув центрів = " + shift);
            if (shift < EPS) {
                break;
            }
        }

        conf.set(CENTERS, encode(centers));
        Job job = Job.getInstance(conf, "kmeans-label");
        job.setJarByClass(KMeans.class);
        job.setMapperClass(LabelMapper.class);
        job.setOutputKeyClass(IntWritable.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, input);
        FileOutputFormat.setOutputPath(job, new Path(output + "/clusters"));
        if (!job.waitForCompletion(true)) {
            System.exit(1);
        }

        System.out.println("=== Кінцеві центри кластерів ===");
        for (int i = 0; i < k; i++) {
            System.out.printf("Кластер %d: (%.3f, %.3f)%n", i + 1, centers.get(i)[0], centers.get(i)[1]);
        }
    }
}

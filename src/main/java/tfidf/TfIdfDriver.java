package tfidf;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.FileOutputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class TfIdfDriver {

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Penggunaan: TfIdfDriver <hdfs_input_dir> <hdfs_output_dir>");
            System.exit(1);
        }

        Path inputPath = new Path(args[0]);
        Path outputBase = new Path(args[1]);

        Path job1Out = new Path(outputBase, "job1_wordcount");
        Path job2Out = new Path(outputBase, "job2_doctotal");
        Path job3Out = new Path(outputBase, "job3_tfidf");

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(conf);

        // Hapus folder output lama di HDFS jika sudah ada
        if (fs.exists(outputBase)) {
            fs.delete(outputBase, true);
        }

        // Hitung otomatis jumlah dokumen (N) di direktori input HDFS
        int totalDocs = 0;
        for (FileStatus status : fs.listStatus(inputPath)) {
            if (status.isFile()) {
                totalDocs++;
            }
        }
        conf.set("total.documents", String.valueOf(totalDocs));
        System.out.println("Total dokumen N adalah : " + totalDocs);

        // JOB 1: WordCount per dokumen
        Job job1 = Job.getInstance(conf, "TF-IDF Job 1 - WordCount");
        job1.setJarByClass(TfIdfDriver.class);
        job1.setMapperClass(Job1WordCount.WordCountMapper.class);
        job1.setReducerClass(Job1WordCount.WordCountReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job1, inputPath);
        FileOutputFormat.setOutputPath(job1, job1Out);

        if (!job1.waitForCompletion(true)) {
            System.err.println("Job 1 gagal dimuat");
            System.exit(1);
        }

        // JOB 2: Total Kata Per Dokumen (TF)
        Job job2 = Job.getInstance(conf, "TF-IDF Job 2 - DocTotal");
        job2.setJarByClass(TfIdfDriver.class);
        job2.setMapperClass(Job2DocTotal.DocTotalMapper.class);
        job2.setReducerClass(Job2DocTotal.DocTotalReducer.class);
        job2.setOutputKeyClass(Text.class);
        job2.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job2, job1Out);
        FileOutputFormat.setOutputPath(job2, job2Out);

        if (!job2.waitForCompletion(true)) {
            System.err.println("Job 2 gagal dimuat");
            System.exit(1);
        }

        // JOB 3: Total skor akhir TF-IDF
        Job job3 = Job.getInstance(conf, "TF-IDF Job 3 - Final TF-IDF");
        job3.setJarByClass(TfIdfDriver.class);
        job3.setMapperClass(Job3TfIdf.TfIdfMapper.class);
        job3.setReducerClass(Job3TfIdf.TfIdfReducer.class);
        job3.setOutputKeyClass(Text.class);
        job3.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job3, job2Out);
        FileOutputFormat.setOutputPath(job3, job3Out);

        if (!job3.waitForCompletion(true)) {
            System.err.println("Job 3 gagal dimuat");
            System.exit(1);
        }

        // EKSPOR HASIL AKHIR KE CSV
        String csvFileName = "hasil_tfidf.csv";
        exportToCsv(fs, job3Out, csvFileName);
        System.out.println("Selesai! Hasil TF-IDF otomatis tersimpan ke: " + csvFileName);
    }

    private static void exportToCsv(FileSystem fs, Path job3Out, String localFilePath) throws Exception {
        try (BufferedWriter writer = new BufferedWriter(
                new OutputStreamWriter(new FileOutputStream(localFilePath), StandardCharsets.UTF_8))) {

            writer.write("kata,dokumen,skor_tfidf");
            writer.newLine();

            for (FileStatus status : fs.listStatus(job3Out)) {
                String fileName = status.getPath().getName();
                if (status.isFile() && fileName.startsWith("part-r-")) {
                    try (BufferedReader reader = new BufferedReader(
                            new InputStreamReader(fs.open(status.getPath()), StandardCharsets.UTF_8))) {
                        String line;
                        while ((line = reader.readLine()) != null) {
                            String[] parts = line.split("\\t", 2);
                            if (parts.length == 2) {
                                int atIndex = parts[0].lastIndexOf('@');
                                if (atIndex > 0) {
                                    String kata = parts[0].substring(0, atIndex);
                                    String dokumen = parts[0].substring(atIndex + 1);
                                    String skor = parts[1].trim();
                                    writer.write(kata + "," + dokumen + "," + skor);
                                    writer.newLine();
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
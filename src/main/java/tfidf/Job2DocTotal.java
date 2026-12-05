
package tfidf;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class Job2DocTotal {

    // MAPPER: Mengelompokkan kata berdasarkan nama dokumen
    public static class DocTotalMapper
            extends Mapper<LongWritable, Text, Text, Text> {

        private final Text documentKey = new Text();
        private final Text wordCountValue = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            String line = value.toString();

            if (line.trim().isEmpty()) {
                return;
            }

            // Format input: kata@dokumen TAB jumlah
            String[] fields = line.split("\\t", 2);

            if (fields.length != 2) {
                throw new IOException(
                    "Format input Job 1 tidak valid: " + line
                );
            }

            String wordDocument = fields[0].trim();
            String countText = fields[1].trim();

            int atIndex = wordDocument.lastIndexOf('@');

            if (atIndex <= 0 || atIndex == wordDocument.length() - 1) {
                throw new IOException(
                    "Format kata@dokumen tidak valid: " + wordDocument
                );
            }

            long count;

            try {
                count = Long.parseLong(countText);
            } catch (NumberFormatException e) {
                throw new IOException(
                    "Jumlah kata tidak valid: " + countText, e
                );
            }

            if (count < 0) {
                throw new IOException("Jumlah kata tidak boleh negatif");
            }

            // Mengambil nama dokumen
            String documentName = wordDocument.substring(atIndex + 1);

            // Key = nama dokumen
            // Value = kata@dokumen TAB jumlah
            documentKey.set(documentName);
            wordCountValue.set(wordDocument + "\t" + count);

            context.write(documentKey, wordCountValue);
        }
    }

    // REDUCER: Menghitung total kata setiap dokumen
    public static class DocTotalReducer
            extends Reducer<Text, Text, Text, Text> {

        private static class WordCountEntry {

            private final String wordDocument;
            private final long count;

            private WordCountEntry(String wordDocument, long count) {
                this.wordDocument = wordDocument;
                this.count = count;
            }
        }

        private final Text outputKey = new Text();
        private final Text outputValue = new Text();

        @Override
        protected void reduce(
                Text documentKey,
                Iterable<Text> values,
                Context context)
                throws IOException, InterruptedException {

            List<WordCountEntry> entries =
                    new ArrayList<WordCountEntry>();

            long totalWords = 0L;

            // Menghitung seluruh frekuensi kata dalam dokumen
            for (Text value : values) {

                String[] fields = value.toString().split("\\t", 2);

                if (fields.length != 2) {
                    throw new IOException(
                        "Format data internal tidak valid"
                    );
                }

                String wordDocument = fields[0];
                long count;

                try {
                    count = Long.parseLong(fields[1]);
                } catch (NumberFormatException e) {
                    throw new IOException(
                        "Jumlah kata tidak valid", e
                    );
                }

                if (count < 0) {
                    throw new IOException(
                        "Jumlah kata tidak boleh negatif"
                    );
                }

                entries.add(
                    new WordCountEntry(wordDocument, count)
                );

                try {
                    totalWords = Math.addExact(totalWords, count);
                } catch (ArithmeticException e) {
                    throw new IOException(
                        "Total kata terlalu besar", e
                    );
                }
            }

            // Menghindari pembagian dengan nol
            if (totalWords == 0L) {
                return;
            }

            // Output: kata@dokumen TAB jumlah/total_kata
            for (WordCountEntry entry : entries) {

                outputKey.set(entry.wordDocument);

                outputValue.set(
                    entry.count + "/" + totalWords
                );

                context.write(outputKey, outputValue);
            }
        }
    }

    // Konfigurasi Job 2 untuk dipanggil oleh TfIdfDriver
    public static Job createJob(
            Configuration conf,
            Path inputPath,
            Path outputPath) throws IOException {

        Job job = Job.getInstance(
            conf,
            "TF-IDF Job 2 - Document Total"
        );

        job.setJarByClass(Job2DocTotal.class);

        job.setMapperClass(DocTotalMapper.class);
        job.setReducerClass(DocTotalReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        job.setInputFormatClass(TextInputFormat.class);
        job.setOutputFormatClass(TextOutputFormat.class);

        FileInputFormat.addInputPath(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);

        return job;
    }

    // Menjalankan Job 2 secara mandiri
    public static void main(String[] args) throws Exception {

        if (args.length != 2) {
            System.err.println(
                "Usage: Job2DocTotal <input-job1> <output-job2>"
            );
            System.exit(2);
        }

        Configuration conf = new Configuration();

        Job job = createJob(
            conf,
            new Path(args[0]),
            new Path(args[1])
        );

        System.exit(
            job.waitForCompletion(true) ? 0 : 1
        );
    }
}

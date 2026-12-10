package tfidf;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class Job3TfIdf {

    // MAPPER
    public static class TfIdfMapper
            extends Mapper<Object, Text, Text, Text> {

        private final Text word = new Text();
        private final Text documentTf = new Text();

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            // Format input: kata@dokumen [TAB] jumlah/total
            String line = value.toString();
            String[] parts = line.split("\\t", -1);

            if (parts.length != 2) {
                throw new IOException("Format input Job 3 tidak valid: " + line);
            }

            String wordDocument = parts[0].trim();
            String tf = parts[1].trim();

            // Pisahkan kata dan nama dokumen
            int separator = wordDocument.lastIndexOf("@");

            if (separator <= 0 || separator == wordDocument.length() - 1) {
                throw new IOException("Key kata@dokumen tidak valid: " + wordDocument);
            }

            String term = wordDocument.substring(0, separator);
            String document = wordDocument.substring(separator + 1);

            String[] fraction = tf.split("/", -1);
            if (fraction.length != 2) {
                throw new IOException("Format TF harus jumlah/total: " + tf);
            }

            long count;
            long documentTotal;
            try {
                count = Long.parseLong(fraction[0]);
                documentTotal = Long.parseLong(fraction[1]);
            } catch (NumberFormatException e) {
                throw new IOException("Nilai TF bukan bilangan bulat: " + tf, e);
            }
            if (count <= 0 || documentTotal <= 0 || count > documentTotal) {
                throw new IOException("Nilai TF di luar rentang yang valid: " + tf);
            }

            // Kirim kata sebagai key
            // Kirim dokumen dan nilai TF sebagai value
            word.set(term);
            documentTf.set(document + "@" + ((double) count / documentTotal));

            context.write(word, documentTf);
        }
    }

    // REDUCER
    public static class TfIdfReducer
            extends Reducer<Text, Text, Text, Text> {

        private final Text outputKey = new Text();
        private final Text outputValue = new Text();
        private int totalDocuments;

        @Override
        protected void setup(Context context) throws IOException, InterruptedException {
            String configuredTotal = context.getConfiguration().get("total.documents", "3");
            try {
                totalDocuments = Integer.parseInt(configuredTotal);
            } catch (NumberFormatException e) {
                throw new IOException("total.documents harus berupa bilangan bulat", e);
            }
            if (totalDocuments <= 0) {
                throw new IOException("Total dokumen harus lebih dari 0");
            }
        }

        @Override
        protected void reduce(Text key, Iterable<Text> values,
                              Context context)
                throws IOException, InterruptedException {

            // Menyimpan dokumen dan TF
            Map<String, Double> documentTf = new HashMap<>();

            // Mengambil data dari Mapper
            for (Text value : values) {

                String data = value.toString();

                int separator = data.lastIndexOf("@");

                if (separator <= 0 || separator == data.length() - 1) {
                    throw new IOException("Value dokumen@TF tidak valid: " + data);
                }

                String document = data.substring(0, separator);
                double tf;
                try {
                    tf = Double.parseDouble(data.substring(separator + 1));
                } catch (NumberFormatException e) {
                    throw new IOException("Nilai TF bukan angka: " + data, e);
                }
                if (Double.isNaN(tf) || Double.isInfinite(tf) || tf <= 0 || tf > 1) {
                    throw new IOException("Nilai TF di luar rentang yang valid: " + data);
                }
                if (documentTf.put(document, tf) != null) {
                    throw new IOException("Kata dan dokumen duplikat pada input Job 3: "
                            + key + "@" + document);
                }
            }

            // DF = jumlah dokumen berbeda yang mengandung kata
            int df = documentTf.size();
            if (df > totalDocuments) {
                throw new IOException("DF (" + df + ") melebihi total dokumen ("
                        + totalDocuments + ") untuk kata: " + key);
            }

            // IDF = log10(N / DF)
            double idf = Math.log10(
                    (double) totalDocuments / df
            );

            // TF-IDF = TF * IDF
            for (Map.Entry<String, Double> entry : documentTf.entrySet()) {

                String document = entry.getKey();
                double tf = entry.getValue();

                double tfidf = tf * idf;

                // Format output: kata@dokumen [TAB] skor
                outputKey.set(key.toString() + "@" + document);

                outputValue.set(
                        String.format(Locale.US, "%.4f", tfidf)
                );

                context.write(outputKey, outputValue);
            }
        }
    }

    // JOB CONFIGURATION
    public static boolean runJob(
            Configuration conf,
            String input,
            String output
    ) throws Exception {

        Job job = Job.getInstance(conf, "Job 3 - TF-IDF");

        job.setJarByClass(Job3TfIdf.class);

        job.setMapperClass(TfIdfMapper.class);
        job.setReducerClass(TfIdfReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);

        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(input));
        FileOutputFormat.setOutputPath(job, new Path(output));

        return job.waitForCompletion(true);
    }
}

error id: file:///D:/Dok/BigData/hadoop-tfidf/src/main/java/tfidf/Job3TfIdf.java:java/io/IOException#
file:///D:/Dok/BigData/hadoop-tfidf/src/main/java/tfidf/Job3TfIdf.java
empty definition using pc, found symbol in pc: java/io/IOException#
empty definition using semanticdb
empty definition using fallback
non-local guesses:

offset: 40
uri: file:///D:/Dok/BigData/hadoop-tfidf/src/main/java/tfidf/Job3TfIdf.java
text:
```scala

package tfidf;

import java.io.IOExc@@eption;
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

        private Text word = new Text();
        private Text documentTf = new Text();

        @Override
        protected void map(Object key, Text value, Context context)
                throws IOException, InterruptedException {

            // Format input: kata@dokumen [TAB] jumlah/total
            String line = value.toString();

            String[] parts = line.split("\\t");

            if (parts.length != 2) {
                return;
            }

            String wordDocument = parts[0].trim();
            String tf = parts[1].trim();

            // Pisahkan kata dan nama dokumen
            int separator = wordDocument.lastIndexOf("@");

            if (separator == -1) {
                return;
            }

            String term = wordDocument.substring(0, separator);
            String document = wordDocument.substring(separator + 1);

            if (term.isEmpty() || document.isEmpty()) {
                return;
            }

            // Kirim kata sebagai key
            // Kirim dokumen dan TF sebagai value
            word.set(term);
            documentTf.set(document + "@" + tf);

            context.write(word, documentTf);
        }
    }

    // REDUCER
    public static class TfIdfReducer
            extends Reducer<Text, Text, Text, Text> {

        private Text outputKey = new Text();
        private Text outputValue = new Text();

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

                if (separator == -1) {
                    continue;
                }

                String document = data.substring(0, separator);
                String tfFraction = data.substring(separator + 1);

                try {
                    String[] fraction = tfFraction.split("/");

                    double numerator = Double.parseDouble(fraction[0]);
                    double denominator = Double.parseDouble(fraction[1]);

                    if (denominator <= 0) {
                        continue;
                    }

                    double tf = numerator / denominator;

                    documentTf.put(document, tf);

                } catch (NumberFormatException | ArrayIndexOutOfBoundsException e) {
                    continue;
                }
            }

            // DF = jumlah dokumen berbeda yang mengandung kata
            int df = documentTf.size();

            if (df == 0) {
                return;
            }

            // Mengambil total dokumen dari konfigurasi Hadoop
            Configuration conf = context.getConfiguration();

            int totalDocuments = Integer.parseInt(
                    conf.get("total.documents", "3")
            );

            if (totalDocuments <= 0) {
                throw new IOException("Total dokumen harus lebih dari 0");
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

```


#### Short summary: 

empty definition using pc, found symbol in pc: java/io/IOException#
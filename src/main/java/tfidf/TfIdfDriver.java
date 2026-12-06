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
    
    public static void main (String []args) throws Exception {
        if (args.length != 2) {
            System.err.println("Penggunaan: TfIdfDriver <hdfs_input_dir> <hdfs_output_dir>");
            System.exit(1);
        }

        Path inputPath = new Path (args[0]);    //Input
        Path outputBase = new Path (args[1]);   //Output base

        // Object untuk pemanggilan output berdasarkan masing masing job
        Path job1Out = new Path (outputBase, "job1_wordcount");
        Path job2Out = new Path (outputBase, "job2_doctotal");
        Path job3Out = new Path (outputBase, "job3_tfidf");

        Configuration conf = new Configuration();
        FileSystem fs = FileSystem.get(conf);

        // Jika directory output lama masih tersedia maka akan dihapus
        if (fs.exists(outputBase)) {
            fs.delete(outputBase, true);
        }

        // Menghitung total dokumen N secara otomatis dari folder input dataset
        int totalDocs = 0;
        for (FileStatus status : fs.listStatus(inputPath)) {
            if (status.isFile()) {
                totalDocs ++;
            }
        }
        conf.set("total.documents", String.valueOf(totalDocs)); //Menyimpan total dokumen N
        System.out.println("Total dokumen N adalah : " + totalDocs);

        // ===================================================================
        //                  JOB 1: WordCount per dokumen
        // ===================================================================
        Job job1 = Job.getInstance(conf, "TF-IDF Job 1 - WordCount");
        job1.setJarByClass(TfIdfDriver.class);
        job1.setMapperClass(job1WordCount.WordCountMapper.class);
        job1.setReducerClass(job1WordCount.WordCountReducer.class);
        job1.setOutputKeyClass(Text.class);
        job1.setOutputValueClass(IntWritable.class);
        FileInputFormat.addInputPath(job1, inputPath);
        FileOutputFormat.setOuputPath(job1, job1Out);

        if (!job1.waitForCompletion(true)) {
            System.err.println("Job 1 gagal dimuat");
            System.exit(1);
        }

        // ===================================================================
        //                  JOB 2: Total Kata Per Dokumen TF
        // ===================================================================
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
        }

        // ===================================================================
        //                  JOB 2: Total Kata Per Dokumen TF
        // ===================================================================
        Job job3 = Job.getInstance(conf, "TF-IDF Job 3 - Final TF-IDF");
        job3.setJarByClass(TfIdfDriver.class);
        job3.setMapperClass(Job3TfIdf.TfIdfMapper.class);
        job3.setReducerClass(Job3TfIdf.TfIdfReducer.class);
        job3.setOutputKeyClass(Text.class);
        job3.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job3, job2Out);
        FileOutputFormat.setOutputPath(job3, job3Out);

        System.exit(job3.waitForCompletion(true) ? 0 : 1);
    }
}
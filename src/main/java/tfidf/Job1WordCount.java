package tfidf;

import java.io.IOException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.StringTokenizer;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

public class Job1WordCount {

    // Daftar kata hubung & kata umum (stopwords) khusus Bahasa Indonesia
    private static final Set<String> STOPWORDS = new HashSet<>(Arrays.asList(
            "ada", "adalah", "adanya", "adapun", "agak", "agar", "akan", "akankah",
            "akhir", "aku", "amat", "anda", "antar", "antara", "apa", "apabila",
            "apakah", "apalagi", "atau", "ataukah", "ataupun", "bagai", "bagaikan",
            "bagaimana", "bagi", "bahkan", "bahwa", "baik", "bakal", "banyak",
            "bapak", "baru", "bawah", "beberapa", "begini", "begitu", "belum",
            "benar", "berapa", "bersama", "bisa", "boleh", "bukan", "cara", "cukup",
            "dalam", "dan", "dapat", "dari", "daripada", "datang", "demi", "demikian",
            "dengan", "depan", "di", "dia", "diantara", "diberi", "dibuat", "didapat",
            "digunakan", "dilakukan", "dimana", "diminta", "dipakai", "diperlukan",
            "disebut", "disini", "ditambah", "ditanya", "ditujukan", "dua", "dulu",
            "empat", "enggak", "entah", "guna", "gunakan", "hal", "hampir", "hanya",
            "harus", "hendak", "hingga", "ia", "ialah", "ibu", "ikut", "ingat", "ini",
            "itu", "jadi", "jangan", "jauh", "jelas", "jika", "jikalau", "juga",
            "jumlah", "justru", "kala", "kalau", "kali", "kami", "kamu", "kan",
            "kapan", "karena", "kasus", "kata", "ke", "keadaan", "kecil", "kedua",
            "keluar", "kembali", "kemudian", "kenapa", "kepada", "kini", "kira",
            "kita", "kok", "kurang", "lagi", "lain", "lainnya", "lalu", "lama",
            "lanjut", "lebih", "lewat", "lima", "luar", "macam", "maka", "makin",
            "malah", "mampu", "mana", "manakala", "masa", "masalah", "masih",
            "masing", "mau", "maupun", "melainkan", "melakukan", "melalui", "melihat",
            "memang", "memberi", "membuat", "memerlukan", "memiliki", "mempunyai",
            "menjadi", "menuju", "menurut", "mereka", "merupakan", "meski", "meskipun",
            "minta", "misal", "misalnya", "mulai", "mungkin", "nah", "naik", "namun",
            "nanti", "nyata", "oleh", "orang", "pada", "padahal", "paling", "panjang",
            "pantas", "para", "pasti", "per", "percuma", "perlu", "pernah", "persoalan",
            "pertama", "pihak", "pula", "pun", "punya", "rasa", "rasanya", "rata",
            "rupanya", "saat", "saja", "saling", "sama", "sambil", "sampai", "sana",
            "sangat", "satu", "saya", "sebab", "sebagai", "sebagaimana", "sebagian",
            "sebaiknya", "sebaliknya", "sebanyak", "sebelum", "sebelumnya", "sebenarnya",
            "sebesar", "sebuah", "sebut", "secara", "sedang", "sedangkan", "sedikit",
            "segala", "segera", "seharusnya", "sehingga", "sejak", "sejauh", "sekali",
            "sekalian", "sekaligus", "sekalipun", "sekarang", "sekitar", "sela",
            "selain", "selaku", "selalu", "selama", "seluruh", "semakin", "sementara",
            "semua", "semula", "sendiri", "seolah", "seorang", "sepanjang", "seperti",
            "sering", "serta", "sesaat", "sesama", "sesuatu", "sesudah", "setelah",
            "setempat", "setiap", "setidaknya", "sewaktu", "siapa", "sini", "situ",
            "soal", "suatu", "sudah", "supaya", "tadi", "tahu", "tahun", "tak",
            "tambah", "tampak", "tanpa", "tanya", "tapi", "telah", "tempat", "tengah",
            "tentang", "tentu", "terakhir", "terbanyak", "terdahulu", "terdapat",
            "terdiri", "terhadap", "terjadi", "terlalu", "terlebih", "terlihat",
            "termasuk", "ternyata", "tersampaikan", "tersebut", "tertentu", "tertuju",
            "terus", "terutama", "tetap", "tetapi", "tiap", "tiba", "tidak", "tiga",
            "tinggi", "toh", "turut", "umum", "umumnya", "untuk", "usai", "waduh",
            "wah", "wahai", "waktu", "walau", "walaupun", "wong", "yaitu", "yakni", "yang"
    ));

    public static class WordCountMapper extends Mapper<LongWritable, Text, Text, IntWritable> {
        private final static IntWritable one = new IntWritable(1);
        private Text wordDocKey = new Text();

        @Override
        public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
            FileSplit fileSplit = (FileSplit) context.getInputSplit();
            String fileName = fileSplit.getPath().getName();

            String line = value.toString().toLowerCase().replaceAll("[^a-z\\s]", " ");
            StringTokenizer tokenizer = new StringTokenizer(line);

            while (tokenizer.hasMoreTokens()) {
                String word = tokenizer.nextToken();
                if (word.length() > 1 && !STOPWORDS.contains(word)) {
                    wordDocKey.set(word + "@" + fileName);
                    context.write(wordDocKey, one);
                }
            }
        }
    }

    public static class WordCountReducer extends Reducer<Text, IntWritable, Text, IntWritable> {
        private IntWritable result = new IntWritable();

        @Override
        public void reduce(Text key, Iterable<IntWritable> values, Context context)
                throws IOException, InterruptedException {
            int sum = 0;
            for (IntWritable val : values) {
                sum += val.get();
            }
            result.set(sum);
            context.write(key, result);
        }
    }
}
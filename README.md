berikut pembagian tugas dan alur kerja untuk proyek Hadoop MapReduce (TF-IDF) kita menggunakan Java dan GitHub:
1. Setup Awal di Laptop Masing-Masing
    2. Buka proyek di IntelliJ IDEA, pastikan SDK diset ke Java 8, lalu tambahkan library .jar dari instalasi Hadoop lokal kalian (hadoop-common dan hadoop-mapreduce-client-core) lewat menu Project Structure > Libraries.

Aturan Git dan GitHub (Wajib Diikuti)
1. Dilarang push langsung ke master. Buat branch baru sesuai bagian masing-masing (git checkout -b nama-branch).
2. Jangan commit folder .idea/, build/, atau file .iml. Pastikan hanya file .java, .sh, .txt, atau .md yang di-push.

Pembagian Tugas
Samuel (branch: feat/job1-wordcount)
File: src/main/java/tfidf/Job1WordCount.java dan dataset uji coba di data/*.txt 
Tugas: Menghitung frekuensi kemunculan tiap kata per dokumen.

Wilstone (branch: feat/job2-doctotal)
 File: src/main/java/tfidf/Job2DocTotal.java
Tugas: Mengelompokkan data berdasarkan nama dokumen untuk menghitung total seluruh kata dalam dokumen tersebut (komponen TF).

Ege (branch: feat/job3-tfidf)
File: src/main/java/tfidf/Job3TfIdf.java
Tugas: Menghitung di berapa banyak dokumen sebuah kata muncul (DF), menghitung nilai IDF = log10(N / DF), lalu mengalikannya dengan nilai TF. ambil total dokumen N dari context.getConfiguration().get("total.documents", "3").

Wisik (branch: feat/driver-scripts)
File: src/main/java/tfidf/TfIdfDriver.java, scripts/run_tfidf.sh, dan README.md
Tugas: Membuat class main untuk merangkai eksekusi berurutan (Job 1 -> Job 2 -> Job 3), membuat skrip .sh untuk compile .jar dan menjalankan Hadoop otomatis, serta menulis panduan di README.md.

Format Data Antar-Job (Key [Tab] Value)
Agar kode kita semua langsung nyambung saat digabungkan, pastikan format output tiap job persis seperti ini:
1. Output Job 1 -> Input Job 2: kata@nama_dokumen [Tab] jumlah (contoh: hadoop@doc1.txt [Tab] 1)
2. Output Job 2 -> Input Job 3: kata@nama_dokumen [Tab] jumlah/total_kata_dok (contoh: hadoop@doc1.txt [Tab] 1/6)
3. Output Job 3 (Hasil Akhir): kata@nama_dokumen [Tab] skor_tfidf (contoh: hadoop@doc1.txt [Tab] 0.0293)

Kalau bagian masing-masing sudah selesai dan bebas error merah di IntelliJ, silakan push ke branch masing-masing dahulu ya
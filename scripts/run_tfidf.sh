set -e

# Inisialisasi path project, build sementara (hasil kompilasi), dan lokasi file JAR output
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$PROJECT_DIR/build"
JAR_FILE="$BUILD_DIR/tfidf.jar"

HDFS_INPUT="/tfidf/input" # Path input dataset
HDFS_OUTPUT="/tfidf/output" # Path output

echo "=== [1/6] Menyiapkan folder build ==="
rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR"

echo "=== [2/6] Compile source code Java (Java 8) ==="
javac -source 8 -target 8 -classpath "$(hadoop classpath)" \
  -d "$BUILD_DIR" \
  "$PROJECT_DIR"/src/main/java/tfidf/*.java # Merujuk seluruh file .java utk compile

echo "=== [3/6] Membuat file JAR ==="
jar -cvf "$JAR_FILE" -C "$BUILD_DIR" . # Simpan isi folder build menjadi JAR

echo "=== [4/6] Upload dataset ke HDFS ==="
hdfs dfs -rm -r -f "$HDFS_INPUT" "$HDFS_OUTPUT"
hdfs dfs -mkdir -p "$HDFS_INPUT"
hdfs dfs -put "$PROJECT_DIR"/data/*.txt "$HDFS_INPUT"/ # Unggah seluruh file dari folder lokal ke directory hadoop

echo "=== [5/6] Menjalankan Hadoop MapReduce TF-IDF ==="
hadoop jar "$JAR_FILE" tfidf.TfIdfDriver "$HDFS_INPUT" "$HDFS_OUTPUT" # Menjalankan file JAR menggunakan kelas main

echo "=== [6/6] Hasil Akhir TF-IDF ==="
hdfs dfs -cat "$HDFS_OUTPUT/job3_tfidf/part-r-00000" # Menampilkan hasil akhir TF-IDF 
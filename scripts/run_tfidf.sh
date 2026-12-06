#!/bin/bash
set -e

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$PROJECT_DIR/build"
JAR_FILE="$BUILD_DIR/tfidf.jar"

HDFS_INPUT="/tfidf/input"
HDFS_OUTPUT="/tfidf/output"

echo "=== [1/6] Menyiapkan folder build ==="
rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR"

echo "=== [2/6] Compile source code Java (Java 8) ==="
javac -source 8 -target 8 -classpath "$(hadoop classpath)" \
  -d "$BUILD_DIR" \
  "$PROJECT_DIR"/src/main/java/tfidf/*.java

echo "=== [3/6] Membuat file JAR ==="
jar -cvf "$JAR_FILE" -C "$BUILD_DIR" .

echo "=== [4/6] Upload dataset ke HDFS ==="
hdfs dfs -rm -r -f "$HDFS_INPUT" "$HDFS_OUTPUT"
hdfs dfs -mkdir -p "$HDFS_INPUT"
hdfs dfs -put "$PROJECT_DIR"/data/*.txt "$HDFS_INPUT"/

echo "=== [5/6] Menjalankan Hadoop MapReduce TF-IDF ==="
hadoop jar "$JAR_FILE" tfidf.TfIdfDriver "$HDFS_INPUT" "$HDFS_OUTPUT"

echo "=== [6/6] Hasil Akhir TF-IDF ==="
hdfs dfs -cat "$HDFS_OUTPUT/job3_tfidf/part-r-00000"
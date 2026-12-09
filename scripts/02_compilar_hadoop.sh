#!/usr/bin/env bash
set -euo pipefail

rm -rf hadoop/build
mkdir -p hadoop/build

echo "=== Compilando classes Java MapReduce ==="
javac -encoding UTF-8 -cp "$(hadoop classpath)" -d hadoop/build hadoop/src/main/java/ippd/*.java

echo "=== Empacotando hadoop/logs-mr.jar ==="
jar -cvf hadoop/logs-mr.jar -C hadoop/build .

echo "Compilação concluída: hadoop/logs-mr.jar"

#!/usr/bin/env bash
set -euo pipefail

JAR="hadoop/logs-mr.jar"
ENTRADA="/dados/logs/logs_exemplo.csv"

echo "=== Limpando saídas anteriores no HDFS ==="
hdfs dfs -rm -r -f /dados/saida_validacao || true
hdfs dfs -mkdir -p /dados/saida_validacao/hadoop

echo "=== Executando Hadoop MapReduce (Q1 a Q4) ==="
hadoop jar "$JAR" ippd.Q1TotalAcessos "$ENTRADA" /dados/saida_validacao/hadoop/Q1
hadoop jar "$JAR" ippd.Q2AcessosPorIP "$ENTRADA" /dados/saida_validacao/hadoop/Q2
hadoop jar "$JAR" ippd.Q3AcessosPorStatus "$ENTRADA" /dados/saida_validacao/hadoop/Q3
hadoop jar "$JAR" ippd.Q4BytesPorRecurso "$ENTRADA" /dados/saida_validacao/hadoop/Q4

echo "=== Executando Spark (Q1 a Q5) ==="
spark-submit spark/consultas_spark.py \
  --entrada "$ENTRADA" \
  --saida /dados/saida_validacao/spark \
  --consulta all

rm -rf /tmp/validacao
mkdir -p /tmp/validacao
hdfs dfs -get /dados/saida_validacao/hadoop /tmp/validacao/hadoop
hdfs dfs -get /dados/saida_validacao/spark /tmp/validacao/spark

echo "=== Validando Hadoop ==="
python3 scripts/validar_resultados.py \
  --esperados resultados_esperados.txt \
  --dir-saida /tmp/validacao/hadoop \
  --consultas Q1,Q2,Q3,Q4

echo "=== Validando Spark ==="
python3 scripts/validar_resultados.py \
  --esperados resultados_esperados.txt \
  --dir-saida /tmp/validacao/spark \
  --consultas Q1,Q2,Q3,Q4,Q5

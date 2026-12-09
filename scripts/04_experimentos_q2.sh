#!/usr/bin/env bash
set -euo pipefail

JAR="hadoop/logs-mr.jar"
CSV_OUT="resultados_experimentos.csv"
REPETICOES=3

echo "experimento,framework,volume,paralelismo,exec1_s,exec2_s,exec3_s,mediana_s" > "$CSV_OUT"

medir_comando() {
  local inicio fim
  inicio=$(python3 -c "import time; print(time.perf_counter())")
  "$@" > /dev/null 2>&1
  fim=$(python3 -c "import time; print(time.perf_counter())")
  python3 -c "print(f'{$fim - $inicio:.3f}')"
}

calcular_mediana() {
  python3 -c "import statistics; vals = [float(x) for x in '$*'.split()]; print(f'{statistics.median(vals):.3f}')"
}

echo "=== Experimento 1: Volume de dados (Q2) ==="
for VOL in "10k:/dados/logs/logs_10k.csv" "1m:/dados/logs/logs_1m.csv" "10m:/dados/logs/logs_10m.csv"; do
  NOME="${VOL%%:*}"
  ARQ="${VOL#*:}"

  # Hadoop
  tempos_h=()
  for i in $(seq 1 $REPETICOES); do
    hdfs dfs -rm -r -f "/dados/bench/hadoop_${NOME}" > /dev/null 2>&1 || true
    t=$(medir_comando hadoop jar "$JAR" ippd.Q2AcessosPorIP "$ARQ" "/dados/bench/hadoop_${NOME}")
    tempos_h+=("$t")
    echo "Hadoop | volume=$NOME | exec=$i | ${t}s"
  done
  med_h=$(calcular_mediana "${tempos_h[@]}")
  echo "volume,Hadoop,$NOME,padrao,${tempos_h[0]},${tempos_h[1]},${tempos_h[2]},$med_h" >> "$CSV_OUT"

  # Spark
  tempos_s=()
  for i in $(seq 1 $REPETICOES); do
    hdfs dfs -rm -r -f "/dados/bench/spark_${NOME}" > /dev/null 2>&1 || true
    t=$(medir_comando spark-submit spark/consultas_spark.py --entrada "$ARQ" --saida "/dados/bench/spark_${NOME}" --consulta Q2)
    tempos_s+=("$t")
    echo "Spark  | volume=$NOME | exec=$i | ${t}s"
  done
  med_s=$(calcular_mediana "${tempos_s[@]}")
  echo "volume,Spark,$NOME,padrao,${tempos_s[0]},${tempos_s[1]},${tempos_s[2]},$med_s" >> "$CSV_OUT"
done

echo "=== Experimento 2: Variação de paralelismo (1, 2, 4) em 10m ==="
ARQ_PAR="/dados/logs/logs_10m.csv"
for P in 1 2 4; do
  # Hadoop: varia número de reducers (-Dmapreduce.job.reduces=$P)
  tempos_h=()
  for i in $(seq 1 $REPETICOES); do
    hdfs dfs -rm -r -f "/dados/bench/hadoop_p${P}" > /dev/null 2>&1 || true
    t=$(medir_comando hadoop jar "$JAR" ippd.Q2AcessosPorIP -Dmapreduce.job.reduces="$P" "$ARQ_PAR" "/dados/bench/hadoop_p${P}")
    tempos_h+=("$t")
    echo "Hadoop | paralelismo=$P | exec=$i | ${t}s"
  done
  med_h=$(calcular_mediana "${tempos_h[@]}")
  echo "paralelismo,Hadoop,10m,$P,${tempos_h[0]},${tempos_h[1]},${tempos_h[2]},$med_h" >> "$CSV_OUT"

  # Spark: varia núcleos em modo local (--master local[$P])
  tempos_s=()
  for i in $(seq 1 $REPETICOES); do
    hdfs dfs -rm -r -f "/dados/bench/spark_p${P}" > /dev/null 2>&1 || true
    t=$(medir_comando spark-submit --master "local[$P]" spark/consultas_spark.py --entrada "$ARQ_PAR" --saida "/dados/bench/spark_p${P}" --consulta Q2)
    tempos_s+=("$t")
    echo "Spark  | paralelismo=$P | exec=$i | ${t}s"
  done
  med_s=$(calcular_mediana "${tempos_s[@]}")
  echo "paralelismo,Spark,10m,$P,${tempos_s[0]},${tempos_s[1]},${tempos_s[2]},$med_s" >> "$CSV_OUT"
done

echo "Resultados salvos em $CSV_OUT"

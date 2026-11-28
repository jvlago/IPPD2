#!/usr/bin/env bash
set -euo pipefail

mkdir -p dados

echo "=== Gerando bases experimentais em dados/ ==="
python3 gerar_logs.py --registros 10000 --saida dados/logs_10k.csv
python3 gerar_logs.py --registros 1000000 --saida dados/logs_1m.csv
python3 gerar_logs.py --registros 10000000 --saida dados/logs_10m.csv

echo "=== Enviando arquivos para o HDFS (/dados/logs) ==="
hdfs dfs -mkdir -p /dados/logs
hdfs dfs -put -f logs_exemplo.csv /dados/logs/
hdfs dfs -put -f dados/logs_10k.csv /dados/logs/
hdfs dfs -put -f dados/logs_1m.csv /dados/logs/
hdfs dfs -put -f dados/logs_10m.csv /dados/logs/

hdfs dfs -ls -h /dados/logs

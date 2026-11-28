#!/usr/bin/env bash
set -euo pipefail

ARQUIVO="entrega_ippd.tgz"

tar -czvf "$ARQUIVO" \
  --exclude="dados" \
  --exclude="hadoop/build" \
  --exclude="hadoop/*.jar" \
  --exclude="__pycache__" \
  --exclude=".git" \
  --exclude="$ARQUIVO" \
  README.md \
  relatorio.md \
  gerar_logs.py \
  logs_exemplo.csv \
  resultados_esperados.txt \
  hadoop \
  spark \
  scripts \
  $( [ -f resultados_experimentos.csv ] && echo "resultados_experimentos.csv" )

echo "Pacote de entrega gerado: $ARQUIVO"

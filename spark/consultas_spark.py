#!/usr/bin/env python3
"""
Consultas analíticas (Q1 a Q5) sobre logs de acesso HTTP usando PySpark DataFrames.
Lê arquivos CSV do HDFS e grava os resultados no HDFS sem cabeçalho (chave,valor).
"""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

LOG_SCHEMA = StructType([
    StructField("timestamp", StringType(), nullable=False),
    StructField("ip", StringType(), nullable=False),
    StructField("recurso", StringType(), nullable=False),
    StructField("status", IntegerType(), nullable=False),
    StructField("bytes", LongType(), nullable=False),
])


def ler_logs(spark: SparkSession, entrada: str):
    """Lê os logs CSV do HDFS ignorando o cabeçalho e usando esquema explícito."""
    return spark.read.csv(entrada, header=True, schema=LOG_SCHEMA)


def executar_q1(spark: SparkSession, df, saida_dir: str):
    """Q1: Quantidade total de acessos."""
    total = df.count()
    res_df = spark.createDataFrame([(total,)], ["total"])
    res_df.coalesce(1).write.mode("overwrite").csv(f"{saida_dir}/Q1", header=False)
    return total


def executar_q2(df, saida_dir: str):
    """Q2: Quantidade de acessos por IP."""
    res_df = df.groupBy("ip").agg(F.count("*").alias("acessos"))
    res_df.write.mode("overwrite").csv(f"{saida_dir}/Q2", header=False)


def executar_q3(df, saida_dir: str):
    """Q3: Quantidade de acessos por status HTTP."""
    res_df = df.groupBy("status").agg(F.count("*").alias("acessos"))
    res_df.write.mode("overwrite").csv(f"{saida_dir}/Q3", header=False)


def executar_q4(df, saida_dir: str):
    """Q4: Soma dos bytes transferidos por recurso."""
    res_df = df.groupBy("recurso").agg(F.sum("bytes").alias("total_bytes"))
    res_df.write.mode("overwrite").csv(f"{saida_dir}/Q4", header=False)


def executar_q5(df, saida_dir: str):
    """Q5: Dez recursos mais acessados (contagem desc, recurso asc)."""
    res_df = (
        df.groupBy("recurso")
        .agg(F.count("*").cast("long").alias("acessos"))
        .orderBy(F.desc("acessos"), F.asc("recurso"))
        .limit(10)
    )
    res_df.coalesce(1).write.mode("overwrite").csv(f"{saida_dir}/Q5", header=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entrada", required=True, help="Caminho de entrada no HDFS")
    parser.add_argument("--saida", required=True, help="Diretório base de saída no HDFS")
    parser.add_argument(
        "--consulta",
        default="all",
        choices=["Q1", "Q2", "Q3", "Q4", "Q5", "all"],
        help="Consulta a executar (padrão: all)",
    )
    parser.add_argument(
        "--master",
        default=None,
        help="Master do Spark opcional (ex: local[2]); se omitido, usa o de spark-submit",
    )
    args = parser.parse_args()

    builder = SparkSession.builder.appName(f"IPPD - Logs Spark ({args.consulta})")
    if args.master:
        builder = builder.master(args.master)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try:
        df = ler_logs(spark, args.entrada)

        if args.consulta in ("Q1", "all"):
            executar_q1(spark, df, args.saida)
        if args.consulta in ("Q2", "all"):
            executar_q2(df, args.saida)
        if args.consulta in ("Q3", "all"):
            executar_q3(df, args.saida)
        if args.consulta in ("Q4", "all"):
            executar_q4(df, args.saida)
        if args.consulta in ("Q5", "all"):
            executar_q5(df, args.saida)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

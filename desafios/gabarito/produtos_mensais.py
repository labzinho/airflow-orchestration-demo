"""Gabarito do Desafio 2: agrega os pedidos de um mes por produto. Uso: spark-submit produtos_mensais.py AAAA-MM"""
import sys

from pyspark.sql import SparkSession, functions as F

ano_mes = sys.argv[1]
DATALAKE = "/home/barbosa/project/datalake"

spark = (SparkSession.builder
         .appName(f"produtos_mensais_{ano_mes}")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

pedidos = (spark.read
           .option("header", True)
           .option("sep", ";")
           .option("inferSchema", True)
           .csv(f"{DATALAKE}/raw/pedidos/ano_mes={ano_mes}"))

vendas_produto = (pedidos
                  .groupBy(F.col("PRODUTO").alias("produto"))
                  .agg(F.count("*").alias("pedidos"),
                       F.sum("QUANTIDADE").alias("unidades"),
                       F.round(F.sum(F.col("VALOR_UNITARIO") * F.col("QUANTIDADE")), 2).alias("faturamento"))
                  .withColumn("ano_mes", F.lit(ano_mes)))

(vendas_produto.coalesce(1)
 .write.mode("overwrite")
 .partitionBy("ano_mes")
 .parquet(f"{DATALAKE}/curated/vendas_produto"))

print(f"[produtos_mensais] {ano_mes}: {vendas_produto.count()} produtos")
spark.stop()

"""
silver_to_gold.py
Pipeline Silver → Gold para dados do SIH/DATASUS.

Responsabilidades:
  - Agrega indicadores epidemiológicos por município/UF/período
  - Calcula taxa de ICSAP, mortalidade, custo médio e permanência
  - Prepara tabela pronta para cruzamento com IDH do IBGE
  - Gera tabela de série temporal por CID para análise de tendências
"""

import sys
import logging
import os
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import FloatType

# ─── Logging ────────────────────────────────────────────────────────────────
os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("logs/silver_to_gold.log")
    ]
)
log = logging.getLogger(__name__)


def create_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("tcc-sus-silver-to-gold") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()


def read_silver(spark: SparkSession, path: str) -> DataFrame:
    log.info(f"Lendo Silver: {path}")
    try:
        df = spark.read.parquet(path)
        log.info(f"Silver carregado — {df.count():,} registros")
        return df
    except Exception as e:
        log.error(f"Falha ao ler Silver: {e}")
        raise


def build_gold_municipio(df: DataFrame) -> DataFrame:
    """
    Tabela Gold principal — indicadores por município e período.
    Essa é a tabela que será cruzada com IDH do IBGE.
    """
    log.info("Construindo Gold: indicadores por município...")

    return df.groupBy("cod_municipio", "uf", "ano", "mes").agg(

        # Volume
        F.count("id_aih").alias("total_internacoes"),
        F.sum("is_icsap").alias("total_icsap"),
        F.sum("is_obito").alias("total_obitos"),
        F.sum("teve_uti").alias("total_uti"),

        # Taxas
        F.round(
            F.sum("is_icsap") / F.count("id_aih") * 100, 2
        ).alias("taxa_icsap_pct"),

        F.round(
            F.sum("is_obito") / F.count("id_aih") * 100, 2
        ).alias("taxa_mortalidade_pct"),

        F.round(
            F.sum("teve_uti") / F.count("id_aih") * 100, 2
        ).alias("taxa_uti_pct"),

        # Custos
        F.round(F.sum("val_total"),    2).alias("custo_total"),
        F.round(F.avg("val_total"),    2).alias("custo_medio"),
        F.round(F.median("val_total"), 2).alias("custo_mediano"),

        # Permanência
        F.round(F.avg("dias_perm"),    1).alias("permanencia_media"),
        F.round(F.median("dias_perm"), 1).alias("permanencia_mediana"),
        F.max("dias_perm").alias("permanencia_maxima"),

    ).orderBy("cod_municipio", "ano", "mes")


def build_gold_cid_serie(df: DataFrame) -> DataFrame:
    """
    Série temporal por CID — para análise de tendência de doenças.
    Permite ver evolução mensal de cada doença ao longo dos anos.
    """
    log.info("Construindo Gold: série temporal por CID...")

    return df.groupBy("cid_categoria", "ano", "mes", "uf").agg(
        F.count("id_aih").alias("total_casos"),
        F.sum("is_obito").alias("total_obitos"),
        F.round(F.avg("val_total"), 2).alias("custo_medio"),
        F.round(F.avg("dias_perm"), 1).alias("permanencia_media"),
        F.sum("is_icsap").alias("total_icsap"),
    ).orderBy("cid_categoria", "ano", "mes")


def build_gold_perfil_demografico(df: DataFrame) -> DataFrame:
    """
    Perfil demográfico por município — faixa etária e sexo.
    Útil para entender quem está sendo internado em cada região.
    """
    log.info("Construindo Gold: perfil demográfico...")

    return df.groupBy(
        "cod_municipio", "ano", "faixa_etaria", "sexo_desc"
    ).agg(
        F.count("id_aih").alias("total_internacoes"),
        F.sum("is_icsap").alias("total_icsap"),
        F.sum("is_obito").alias("total_obitos"),
        F.round(F.avg("val_total"), 2).alias("custo_medio"),
    ).orderBy("cod_municipio", "faixa_etaria", "sexo_desc")


def save_gold(df: DataFrame, path: str, name: str):
    log.info(f"Salvando Gold '{name}' em: {path}")
    try:
        df.write.mode("overwrite").parquet(path)
        count = df.count()
        log.info(f"Gold '{name}' salvo — {count:,} registros")
        return count
    except Exception as e:
        log.error(f"Falha ao salvar Gold '{name}': {e}")
        raise


def print_gold_summary(df_mun: DataFrame, df_cid: DataFrame):
    """Preview dos resultados Gold — insights para o TCC."""

    print("\n" + "="*60)
    print("        GOLD — INDICADORES POR MUNICÍPIO")
    print("="*60)

    print("\n Top 10 municípios por taxa de ICSAP (mín. 100 internações):")
    df_mun.filter(F.col("total_internacoes") >= 100) \
        .orderBy(F.col("taxa_icsap_pct").desc()) \
        .select("cod_municipio", "total_internacoes",
                "total_icsap", "taxa_icsap_pct",
                "taxa_mortalidade_pct", "custo_medio") \
        .show(10, truncate=False)

    print("\n Top 10 municípios por taxa de mortalidade (mín. 100 internações):")
    df_mun.filter(F.col("total_internacoes") >= 100) \
        .orderBy(F.col("taxa_mortalidade_pct").desc()) \
        .select("cod_municipio", "total_internacoes",
                "total_obitos", "taxa_mortalidade_pct",
                "taxa_icsap_pct") \
        .show(10, truncate=False)

    print("\n Top 10 CIDs mais frequentes com mortalidade:")
    df_cid.filter(F.col("total_obitos") > 0) \
        .orderBy(F.col("total_casos").desc()) \
        .select("cid_categoria", "total_casos",
                "total_obitos", "custo_medio",
                "permanencia_media", "total_icsap") \
        .show(10, truncate=False)

    print("\n Resumo geral SP Jan/2023:")
    df_mun.agg(
        F.sum("total_internacoes").alias("total_internacoes"),
        F.sum("total_icsap").alias("total_icsap"),
        F.sum("total_obitos").alias("total_obitos"),
        F.round(F.sum("custo_total"), 2).alias("custo_total_sus"),
        F.round(F.avg("taxa_icsap_pct"), 2).alias("taxa_icsap_media"),
        F.round(F.avg("taxa_mortalidade_pct"), 2).alias("taxa_mort_media"),
    ).show(truncate=False)


def main():
    log.info("=== Iniciando pipeline Silver → Gold ===")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    silver_path = "/home/lucaslino/tcc-sus-pipeline/data/silver/sih"
    gold_base   = "/home/lucaslino/tcc-sus-pipeline/data/gold"

    df_silver = read_silver(spark, silver_path)

    # Constrói as três tabelas Gold
    df_municipio   = build_gold_municipio(df_silver)
    df_cid_serie   = build_gold_cid_serie(df_silver)
    df_demografico = build_gold_perfil_demografico(df_silver)

    # Preview
    print_gold_summary(df_municipio, df_cid_serie)

    # Salva
    save_gold(df_municipio,   f"{gold_base}/indicadores_municipio", "indicadores_municipio")
    save_gold(df_cid_serie,   f"{gold_base}/serie_temporal_cid",    "serie_temporal_cid")
    save_gold(df_demografico, f"{gold_base}/perfil_demografico",    "perfil_demografico")

    log.info("=== Pipeline Gold concluído com sucesso ===")
    spark.stop()


if __name__ == "__main__":
    main()

"""
silver_to_gold.py  
Pipeline Silver → Gold — todos os estados Brasil 2023
"""

import sys, logging, os
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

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


def create_spark_session():
    return SparkSession.builder \
        .appName("tcc-sus-silver-to-gold") \
        .master("local[*]") \
        .config("spark.driver.memory", "6g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .getOrCreate()


def read_silver(spark, path):
    log.info(f"Lendo Silver: {path}")
    df = spark.read.parquet(path)
    log.info(f"Silver carregado — {df.count():,} registros")
    return df


def build_gold_municipio(df):
    log.info("Construindo Gold: indicadores por município...")
    return df.groupBy("cod_municipio", "uf", "ano", "mes").agg(
        F.count("id_aih").alias("total_internacoes"),
        F.sum("is_icsap").alias("total_icsap"),
        F.sum("is_obito").alias("total_obitos"),
        F.sum("teve_uti").alias("total_uti"),
        F.round(F.sum("is_icsap")  / F.count("id_aih") * 100, 2).alias("taxa_icsap_pct"),
        F.round(F.sum("is_obito") / F.count("id_aih") * 100, 2).alias("taxa_mortalidade_pct"),
        F.round(F.sum("teve_uti") / F.count("id_aih") * 100, 2).alias("taxa_uti_pct"),
        F.round(F.sum("val_total"),    2).alias("custo_total"),
        F.round(F.avg("val_total"),    2).alias("custo_medio"),
        F.round(F.median("val_total"), 2).alias("custo_mediano"),
        F.round(F.avg("dias_perm"),    1).alias("permanencia_media"),
        F.round(F.median("dias_perm"), 1).alias("permanencia_mediana"),
        F.max("dias_perm").alias("permanencia_maxima"),
    ).orderBy("cod_municipio", "ano", "mes")


def build_gold_cid_serie(df):
    log.info("Construindo Gold: série temporal por CID...")
    return df.groupBy("cid_categoria", "ano", "mes", "uf").agg(
        F.count("id_aih").alias("total_casos"),
        F.sum("is_obito").alias("total_obitos"),
        F.round(F.avg("val_total"), 2).alias("custo_medio"),
        F.round(F.avg("dias_perm"), 1).alias("permanencia_media"),
        F.sum("is_icsap").alias("total_icsap"),
    ).orderBy("cid_categoria", "ano", "mes")


def build_gold_perfil_demografico(df):
    log.info("Construindo Gold: perfil demográfico...")
    return df.groupBy("cod_municipio", "ano", "faixa_etaria", "sexo_desc").agg(
        F.count("id_aih").alias("total_internacoes"),
        F.sum("is_icsap").alias("total_icsap"),
        F.sum("is_obito").alias("total_obitos"),
        F.round(F.avg("val_total"), 2).alias("custo_medio"),
    ).orderBy("cod_municipio", "faixa_etaria")


def build_gold_resumo_estado(df):
    """Nova tabela — resumo anual por estado para análise nacional."""
    log.info("Construindo Gold: resumo por estado...")
    return df.groupBy("uf", "ano").agg(
        F.count("id_aih").alias("total_internacoes"),
        F.sum("is_icsap").alias("total_icsap"),
        F.sum("is_obito").alias("total_obitos"),
        F.round(F.sum("is_icsap")  / F.count("id_aih") * 100, 2).alias("taxa_icsap_pct"),
        F.round(F.sum("is_obito") / F.count("id_aih") * 100, 2).alias("taxa_mortalidade_pct"),
        F.round(F.sum("val_total"),  2).alias("custo_total"),
        F.round(F.avg("val_total"),  2).alias("custo_medio"),
        F.round(F.avg("dias_perm"),  1).alias("permanencia_media"),
    ).orderBy("taxa_icsap_pct", ascending=False)


def save_gold(df, path, name):
    log.info(f"Salvando Gold '{name}'...")
    df.write.mode("overwrite").parquet(path)
    count = df.count()
    log.info(f"Gold '{name}' salvo — {count:,} registros")
    return count


def print_resumo_nacional(df_estado, ano=2023):
    print("\n" + "="*60)
    print(f"   RESUMO NACIONAL — BRASIL {ano}")
    print("="*60)
    print("\n📊 Taxa ICSAP por estado (ranking):")
    df_estado.select(
        "uf", "total_internacoes", "total_icsap",
        "taxa_icsap_pct", "taxa_mortalidade_pct", "custo_medio"
    ).orderBy(F.col("taxa_icsap_pct").desc()).show(27, truncate=False)


def main():
    import sys
    ANO         = int(sys.argv[1]) if len(sys.argv) > 1 else 2023
    log.info(f"=== Iniciando pipeline Silver → Gold (Brasil {ANO}) ===")
    SILVER_PATH = os.path.expanduser(f"~/Projects/tcc-sus-pipeline/data/silver/sih/{ANO}")
    GOLD_BASE   = os.path.expanduser(f"~/Projects/tcc-sus-pipeline/data/gold/{ANO}")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    df = read_silver(spark, SILVER_PATH)

    df_municipio   = build_gold_municipio(df)
    df_cid         = build_gold_cid_serie(df)
    df_demografico = build_gold_perfil_demografico(df)
    df_estado      = build_gold_resumo_estado(df)

    print_resumo_nacional(df_estado, ANO)

    save_gold(df_municipio,   f"{GOLD_BASE}/indicadores_municipio",  "indicadores_municipio")
    save_gold(df_cid,         f"{GOLD_BASE}/serie_temporal_cid",     "serie_temporal_cid")
    save_gold(df_demografico, f"{GOLD_BASE}/perfil_demografico",     "perfil_demografico")
    save_gold(df_estado,      f"{GOLD_BASE}/resumo_estado",          "resumo_estado")

    log.info("=== Pipeline Gold concluído ===")
    spark.stop()


if __name__ == "__main__":
    main()

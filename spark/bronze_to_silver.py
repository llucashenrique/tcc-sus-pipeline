"""
bronze_to_silver.py
Pipeline Bronze → Silver para dados do SIH/DATASUS.
Processa todos os estados e anos disponíveis automaticamente.
"""

import sys
import logging
import os
import glob
import json
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType

os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("logs/bronze_to_silver.log")
    ]
)
log = logging.getLogger(__name__)

ICSAP_CIDS = {
    'A33','A34','A35','A36','A37','A80','B06','B16','B26','G00','A17',
    'A00','A01','A02','A03','A04','A05','A06','A07','A08','A09',
    'D50',
    'E40','E41','E42','E43','E50','E51','E52','E53','E54','E55',
    'E56','E58','E60','E61','E63','E64',
    'H66','J00','J01','J02','J03','J06','J31',
    'J13','J14','J18',
    'J45','J46',
    'J20','J21',
    'I10','I11',
    'I20',
    'I50','J81',
    'I63','I64','I65','I66','I67','I69',
    'E10','E11','E12','E13','E14',
    'G40','G41',
    'N10','N11','N12','N30','N34','N39',
    'A46','L01','L02','L03','L04',
    'N70','N71','N72','N73','N75','N76',
    'K25','K26','K27','K28',
}

DATA_MIN      = "2018-01-01"
DATA_MAX      = datetime.today().strftime("%Y-%m-%d")
IDADE_MAX     = 130
DIAS_PERM_MAX = 365


def create_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("tcc-sus-bronze-to-silver") \
        .master("local[*]") \
        .config("spark.driver.memory", "6g") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()


def descobrir_todos_arquivos(pysus_path: str, ano: int) -> list:
    """Descobre todos os arquivos Bronze disponíveis para o ano."""
    ano_curto = str(ano)[2:]
    padrao    = os.path.join(pysus_path, f"RD??{ano_curto}??.parquet")
    arquivos  = sorted(glob.glob(padrao))

    estados = {}
    for arq in arquivos:
        estado = os.path.basename(arq)[2:4]
        estados[estado] = estados.get(estado, 0) + 1

    log.info(f"Arquivos Bronze encontrados para {ano}: {len(arquivos)}")
    for estado, qtd in sorted(estados.items()):
        status = "completo" if qtd == 12 else f"parcial ({qtd}/12)"
        log.info(f"  {estado}: {qtd} meses — {status}")

    return arquivos


def cast_types(df: DataFrame) -> DataFrame:
    return df \
        .withColumn("val_total",     F.col("VAL_TOT").cast(FloatType())) \
        .withColumn("dias_perm",     F.col("DIAS_PERM").cast(IntegerType())) \
        .withColumn("morte",         F.col("MORTE").cast(IntegerType())) \
        .withColumn("idade",         F.col("IDADE").cast(IntegerType())) \
        .withColumn("sexo",          F.col("SEXO").cast(IntegerType())) \
        .withColumn("val_uti",       F.col("VAL_UTI").cast(FloatType())) \
        .withColumn("ano",           F.col("ANO_CMPT").cast(IntegerType())) \
        .withColumn("mes",           F.col("MES_CMPT").cast(IntegerType())) \
        .withColumn("cod_municipio", F.col("MUNIC_RES").cast(IntegerType())) \
        .withColumn("dt_inter",      F.to_date(F.col("DT_INTER"), "yyyyMMdd")) \
        .withColumn("dt_saida",      F.to_date(F.col("DT_SAIDA"), "yyyyMMdd"))


def clean_data(df: DataFrame) -> tuple:
    log.info("Aplicando limpeza...")
    total_original = df.count()
    metricas = {"total_original": total_original}

    df = df.dropDuplicates(["N_AIH"])
    metricas["removidos_duplicatas"] = total_original - df.count()

    antes = df.count()
    df = df.filter(
        F.col("DIAG_PRINC").isNotNull() &
        (F.trim(F.col("DIAG_PRINC")) != "") &
        (F.trim(F.col("DIAG_PRINC")) != "0000")
    )
    metricas["removidos_sem_cid"] = antes - df.count()

    antes = df.count()
    df = df.filter(
        F.col("cod_municipio").isNotNull() &
        (F.col("cod_municipio") > 0)
    )
    metricas["removidos_sem_municipio"] = antes - df.count()

    antes = df.count()
    df = df.filter(F.col("idade").between(0, IDADE_MAX))
    metricas["removidos_idade_invalida"] = antes - df.count()

    antes = df.count()
    df = df.filter(F.col("dias_perm").between(0, DIAS_PERM_MAX))
    metricas["removidos_dias_invalidos"] = antes - df.count()

    antes = df.count()
    df = df.filter(
        F.col("dt_inter").isNotNull() &
        F.col("dt_saida").isNotNull() &
        (F.col("dt_saida") >= F.col("dt_inter")) &
        (F.col("dt_inter") >= F.lit(DATA_MIN)) &
        (F.col("dt_inter") <= F.lit(DATA_MAX))
    )
    metricas["removidos_datas_invalidas"] = antes - df.count()

    df = df.withColumn("val_total",
        F.when(F.col("val_total").isNull(), 0.0)
         .when(F.col("val_total") > 1_000_000, None)
         .otherwise(F.col("val_total"))
    )
    df = df.withColumn("morte",
        F.when(F.col("morte").isNull(), 0).otherwise(F.col("morte"))
    )

    metricas["total_apos_limpeza"] = df.count()
    metricas["percentual_retido"]  = round(
        metricas["total_apos_limpeza"] / total_original * 100, 2
    )
    return df, metricas


def enrich_data(df: DataFrame) -> DataFrame:
    # Deriva UF corretamente a partir dos 2 primeiros dígitos do código do município
    uf_map = {
        "11":"RO","12":"AC","13":"AM","14":"RR","15":"PA","16":"AP","17":"TO",
        "21":"MA","22":"PI","23":"CE","24":"RN","25":"PB","26":"PE","27":"AL",
        "28":"SE","29":"BA","31":"MG","32":"ES","33":"RJ","35":"SP",
        "41":"PR","42":"SC","43":"RS","50":"MS","51":"MT","52":"GO","53":"DF"
    }
    mapping_expr = F.create_map([F.lit(x) for kv in uf_map.items() for x in kv])
    df = df.withColumn("uf_sigla",
        mapping_expr[F.substring(F.col("cod_municipio").cast("string"), 1, 2)]
    )

    df = df.withColumn("sexo_desc",
        F.when(F.col("sexo") == 1, "Masculino")
         .when(F.col("sexo") == 3, "Feminino")
         .otherwise("Ignorado"))

    df = df.withColumn("faixa_etaria",
        F.when(F.col("idade") <  5,  "00-04")
         .when(F.col("idade") < 15,  "05-14")
         .when(F.col("idade") < 40,  "15-39")
         .when(F.col("idade") < 60,  "40-59")
         .when(F.col("idade") < 75,  "60-74")
         .when(F.col("idade") >= 75, "75+")
         .otherwise("Ignorado"))

    df = df.withColumn("cid_categoria",
        F.upper(F.regexp_replace(
            F.substring(F.col("DIAG_PRINC"), 1, 3), "[^A-Z0-9]", ""
        )))

    df = df.withColumn("is_icsap",
        F.when(F.col("cid_categoria").isin(list(ICSAP_CIDS)), 1).otherwise(0))

    df = df.withColumn("is_obito",
        F.when(F.col("morte") == 1, 1).otherwise(0))

    df = df.withColumn("teve_uti",
        F.when(F.col("val_uti") > 0, 1).otherwise(0))

    return df


def select_silver_columns(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("N_AIH").alias("id_aih"),
        F.col("CNES").alias("cod_hospital"),
        F.col("cod_municipio"),
        F.col("uf_sigla").alias("uf"),
        F.col("dt_inter"),
        F.col("dt_saida"),
        F.col("ano"),
        F.col("mes"),
        F.col("idade"),
        F.col("faixa_etaria"),
        F.col("sexo_desc"),
        F.col("DIAG_PRINC").alias("cid_princ"),
        F.col("cid_categoria"),
        F.col("dias_perm"),
        F.col("is_obito"),
        F.col("val_total"),
        F.col("val_uti"),
        F.col("is_icsap"),
        F.col("teve_uti"),
        F.col("RACA_COR").alias("raca_cor"),
        F.col("COMPLEX").alias("complexidade"),
        F.col("FINANC").alias("tipo_financiamento"),
    )


def print_quality_report(metricas: dict):
    print("\n" + "="*55)
    print("         RELATÓRIO DE QUALIDADE — SILVER")
    print("="*55)
    print(f"  Registros originais        : {metricas['total_original']:>10,}")
    print(f"  Removidos (duplicatas)     : {metricas['removidos_duplicatas']:>10,}")
    print(f"  Removidos (sem CID)        : {metricas['removidos_sem_cid']:>10,}")
    print(f"  Removidos (sem município)  : {metricas['removidos_sem_municipio']:>10,}")
    print(f"  Removidos (idade inválida) : {metricas['removidos_idade_invalida']:>10,}")
    print(f"  Removidos (dias inválidos) : {metricas['removidos_dias_invalidos']:>10,}")
    print(f"  Removidos (datas inválidas): {metricas['removidos_datas_invalidas']:>10,}")
    print("-"*55)
    print(f"  Registros retidos          : {metricas['total_apos_limpeza']:>10,}")
    print(f"  Taxa de retenção           : {metricas['percentual_retido']:>9}%")
    print("="*55 + "\n")

    with open("logs/quality_report.json", "w") as f:
        json.dump({
            "timestamp": datetime.now().isoformat(),
            "metricas": metricas
        }, f, indent=2)


def main():
    log.info("=== Iniciando pipeline Bronze → Silver (todos os estados) ===")

    import sys
    ANO         = int(sys.argv[1]) if len(sys.argv) > 1 else 2023
    PYSUS_PATH  = os.path.expanduser("~/pysus")
    SILVER_PATH = os.path.expanduser(
        f"~/Projects/tcc-sus-pipeline/data/silver/sih/{ANO}"
    )

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    arquivos = descobrir_todos_arquivos(PYSUS_PATH, ANO)
    if not arquivos:
        log.error("Nenhum arquivo Bronze encontrado!")
        sys.exit(1)

    log.info(f"Lendo {len(arquivos)} arquivo(s)...")
    df = spark.read.parquet(*arquivos)
    log.info(f"Bronze carregado — {df.count():,} registros")

    df = cast_types(df)
    df, metricas = clean_data(df)
    df = enrich_data(df)
    df = select_silver_columns(df)

    print_quality_report(metricas)

    # Preview por estado
    print("📊 Registros por estado (Silver):")
    df.groupBy("uf").count() \
        .orderBy(F.col("count").desc()) \
        .show(30, truncate=False)

    print("📊 Distribuição ICSAP:")
    df.groupBy("is_icsap").count() \
        .withColumn("pct", F.round(F.col("count") / df.count() * 100, 2)) \
        .orderBy("is_icsap").show()

    log.info(f"Salvando Silver em: {SILVER_PATH}")
    # Reduz para 54 partições antes de salvar (2 por estado)
    # Evita gerar dezenas de milhares de arquivos pequenos
    df.coalesce(54).write \
        .mode("overwrite") \
        .partitionBy("uf") \
        .parquet(SILVER_PATH)

    log.info("=== Pipeline Bronze → Silver concluído ===")
    spark.stop()


if __name__ == "__main__":
    main()

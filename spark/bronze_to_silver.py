"""
bronze_to_silver.py
Pipeline de transformação Bronze → Silver para dados do SIH/DATASUS.

Responsabilidades:
  - Conversão de tipos
  - Limpeza e validação de dados
  - Decodificação de códigos (CID-10, sexo, faixa etária)
  - Flag ICSAP (Internações Sensíveis à Atenção Primária)
  - Relatório de qualidade dos dados

Fonte: SIH/DATASUS — Sistema de Informações Hospitalares
Portaria ICSAP: MS nº 221/2008
"""

import sys
import logging
from datetime import datetime
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, FloatType

# ─── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("logs/bronze_to_silver.log")
    ]
)
log = logging.getLogger(__name__)

# ─── Lista ICSAP — Portaria MS nº 221/2008 ──────────────────────────────────
ICSAP_CIDS = {
    # Doenças preveníveis por imunização
    'A33','A34','A35','A36','A37','A80','B06','B16','B26','G00','A17',
    # Gastroenterites
    'A00','A01','A02','A03','A04','A05','A06','A07','A08','A09',
    # Anemia
    'D50',
    # Deficiências nutricionais
    'E40','E41','E42','E43','E50','E51','E52','E53','E54','E55',
    'E56','E58','E60','E61','E63','E64',
    # Infecções ouvido/nariz/garganta
    'H66','J00','J01','J02','J03','J06','J31',
    # Pneumonias bacterianas
    'J13','J14','J18',
    # Asma
    'J45','J46',
    # Doenças pulmonares
    'J20','J21',
    # Hipertensão
    'I10','I11',
    # Angina
    'I20',
    # Insuficiência cardíaca
    'I50','J81',
    # Doenças cerebrovasculares
    'I63','I64','I65','I66','I67','I69',
    # Diabetes
    'E10','E11','E12','E13','E14',
    # Epilepsias
    'G40','G41',
    # Infecção rim e trato urinário
    'N10','N11','N12','N30','N34','N39',
    # Infecção da pele
    'A46','L01','L02','L03','L04',
    # Doenças inflamatórias pélvicas femininas
    'N70','N71','N72','N73','N75','N76',
    # Úlcera gastrointestinal
    'K25','K26','K27','K28',
}

# ─── Regras de validação ────────────────────────────────────────────────────
IDADE_MIN        = 0
IDADE_MAX        = 130
DIAS_PERM_MAX    = 365
VAL_TOT_MAX      = 1_000_000   # R$ 1 milhão — outlier extremo
DATA_MIN         = "2018-01-01"
DATA_MAX         = datetime.today().strftime("%Y-%m-%d")


def create_spark_session() -> SparkSession:
    return SparkSession.builder \
        .appName("tcc-sus-bronze-to-silver") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()


def read_bronze(spark: SparkSession, path: str) -> DataFrame:
    log.info(f"Lendo Bronze: {path}")
    try:
        df = spark.read.parquet(path)
        log.info(f"Bronze carregado — {df.count():,} registros, {len(df.columns)} colunas")
        return df
    except Exception as e:
        log.error(f"Falha ao ler Bronze: {e}")
        raise


def cast_types(df: DataFrame) -> DataFrame:
    """Converte tipos — todos os campos chegam como string do DATASUS."""
    log.info("Convertendo tipos...")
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


def clean_data(df: DataFrame) -> tuple[DataFrame, dict]:
    """
    Aplica regras de limpeza e retorna o DataFrame limpo
    junto com um dicionário de métricas para o relatório de qualidade.
    """
    log.info("Aplicando limpeza de dados...")
    total_original = df.count()
    metricas = {"total_original": total_original}

    # 1. Remove duplicatas exatas (mesmo N_AIH)
    df = df.dropDuplicates(["N_AIH"])
    metricas["removidos_duplicatas"] = total_original - df.count()
    log.info(f"  Duplicatas removidas: {metricas['removidos_duplicatas']:,}")

    # 2. Remove registros sem diagnóstico principal — inutilizáveis
    antes = df.count()
    df = df.filter(
        F.col("DIAG_PRINC").isNotNull() &
        (F.trim(F.col("DIAG_PRINC")) != "") &
        (F.trim(F.col("DIAG_PRINC")) != "0000")
    )
    metricas["removidos_sem_cid"] = antes - df.count()
    log.info(f"  Sem CID principal: {metricas['removidos_sem_cid']:,}")

    # 3. Remove registros sem município de residência
    antes = df.count()
    df = df.filter(
        F.col("cod_municipio").isNotNull() &
        (F.col("cod_municipio") > 0)
    )
    metricas["removidos_sem_municipio"] = antes - df.count()
    log.info(f"  Sem município: {metricas['removidos_sem_municipio']:,}")

    # 4. Valida idade (0–130 anos)
    antes = df.count()
    df = df.filter(
        F.col("idade").isNotNull() &
        F.col("idade").between(IDADE_MIN, IDADE_MAX)
    )
    metricas["removidos_idade_invalida"] = antes - df.count()
    log.info(f"  Idade inválida: {metricas['removidos_idade_invalida']:,}")

    # 5. Valida dias de permanência (0–365)
    antes = df.count()
    df = df.filter(
        F.col("dias_perm").isNotNull() &
        F.col("dias_perm").between(0, DIAS_PERM_MAX)
    )
    metricas["removidos_dias_invalidos"] = antes - df.count()
    log.info(f"  Dias permanência inválidos: {metricas['removidos_dias_invalidos']:,}")

    # 6. Valida datas (data saída >= data entrada, e dentro do range razoável)
    antes = df.count()
    df = df.filter(
        F.col("dt_inter").isNotNull() &
        F.col("dt_saida").isNotNull() &
        (F.col("dt_saida") >= F.col("dt_inter")) &
        (F.col("dt_inter") >= F.lit("2018-01-01")) &
        (F.col("dt_inter") <= F.lit(DATA_MAX))
    )
    metricas["removidos_datas_invalidas"] = antes - df.count()
    log.info(f"  Datas inválidas: {metricas['removidos_datas_invalidas']:,}")

    # 7. Trata val_total nulo → 0 (pode ser internação sem custo registrado)
    df = df.withColumn("val_total",
        F.when(F.col("val_total").isNull(), 0.0)
         .when(F.col("val_total") > VAL_TOT_MAX, None)  # outlier extremo → null
         .otherwise(F.col("val_total"))
    )

    # 8. Trata morte nulo → 0
    df = df.withColumn("morte",
        F.when(F.col("morte").isNull(), 0).otherwise(F.col("morte"))
    )

    metricas["total_apos_limpeza"] = df.count()
    metricas["percentual_retido"] = round(
        metricas["total_apos_limpeza"] / total_original * 100, 2
    )
    log.info(
        f"  Limpeza concluída: {metricas['total_apos_limpeza']:,} registros retidos "
        f"({metricas['percentual_retido']}%)"
    )
    return df, metricas


def enrich_data(df: DataFrame) -> DataFrame:
    """Enriquece com colunas derivadas e decodificações."""
    log.info("Enriquecendo dados...")

    # Sexo legível
    df = df.withColumn("sexo_desc",
        F.when(F.col("sexo") == 1, "Masculino")
         .when(F.col("sexo") == 3, "Feminino")
         .otherwise("Ignorado"))

    # Faixa etária (padrão epidemiológico MS)
    df = df.withColumn("faixa_etaria",
        F.when(F.col("idade") <  5,  "00-04")
         .when(F.col("idade") < 15,  "05-14")
         .when(F.col("idade") < 40,  "15-39")
         .when(F.col("idade") < 60,  "40-59")
         .when(F.col("idade") < 75,  "60-74")
         .when(F.col("idade") >= 75, "75+")
         .otherwise("Ignorado"))

    # CID normalizado — 3 primeiros caracteres = categoria CID-10
    df = df.withColumn("cid_categoria",
        F.upper(F.regexp_replace(
            F.substring(F.col("DIAG_PRINC"), 1, 3),
            "[^A-Z0-9]", ""   # remove caracteres inválidos
        ))
    )

    # Flag ICSAP — coração analítico do TCC
    df = df.withColumn("is_icsap",
        F.when(F.col("cid_categoria").isin(list(ICSAP_CIDS)), 1)
         .otherwise(0))

    # Flag de óbito explícita
    df = df.withColumn("is_obito",
        F.when(F.col("morte") == 1, 1).otherwise(0))

    # Flag UTI
    df = df.withColumn("teve_uti",
        F.when(F.col("val_uti") > 0, 1).otherwise(0))

    return df


def select_silver_columns(df: DataFrame) -> DataFrame:
    """Seleciona e renomeia apenas as colunas relevantes para o Silver."""
    return df.select(
        F.col("N_AIH").alias("id_aih"),
        F.col("CNES").alias("cod_hospital"),
        F.col("cod_municipio"),
        F.col("UF_ZI").alias("uf"),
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
    """Imprime relatório de qualidade — vai para o capítulo de metodologia."""
    print("\n" + "="*55)
    print("         RELATÓRIO DE QUALIDADE — SILVER")
    print("="*55)
    print(f"  Registros originais      : {metricas['total_original']:>10,}")
    print(f"  Removidos (duplicatas)   : {metricas['removidos_duplicatas']:>10,}")
    print(f"  Removidos (sem CID)      : {metricas['removidos_sem_cid']:>10,}")
    print(f"  Removidos (sem município): {metricas['removidos_sem_municipio']:>10,}")
    print(f"  Removidos (idade inválida): {metricas['removidos_idade_invalida']:>10,}")
    print(f"  Removidos (dias inválidos): {metricas['removidos_dias_invalidos']:>10,}")
    print(f"  Removidos (datas inválidas): {metricas['removidos_datas_invalidas']:>10,}")
    print("-"*55)
    print(f"  Registros retidos        : {metricas['total_apos_limpeza']:>10,}")
    print(f"  Taxa de retenção         : {metricas['percentual_retido']:>9}%")
    print("="*55 + "\n")

    # Salva relatório em JSON para o TCC
    import json, os
    os.makedirs("logs", exist_ok=True)
    relatorio = {
        "timestamp": datetime.now().isoformat(),
        "metricas": metricas
    }
    with open("logs/quality_report.json", "w") as f:
        json.dump(relatorio, f, indent=2, ensure_ascii=False)
    log.info("Relatório de qualidade salvo em logs/quality_report.json")


def save_silver(df: DataFrame, path: str):
    log.info(f"Salvando Silver em: {path}")
    try:
        df.write \
            .mode("overwrite") \
            .partitionBy("ano", "mes", "uf") \
            .parquet(path)
        log.info("Silver salvo com sucesso!")
    except Exception as e:
        log.error(f"Falha ao salvar Silver: {e}")
        raise


def main():
    import os
    os.makedirs("logs", exist_ok=True)

    log.info("=== Iniciando pipeline Bronze → Silver ===")
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    bronze_path = "/home/lucaslino/pysus/RDSP2301.parquet"
    silver_path = "/home/lucaslino/tcc-sus-pipeline/data/silver/sih"

    # Pipeline
    df = read_bronze(spark, bronze_path)
    df = cast_types(df)
    df, metricas = clean_data(df)
    df = enrich_data(df)
    df = select_silver_columns(df)

    # Relatório de qualidade
    print_quality_report(metricas)

    # Amostra dos dados finais
    print(" Amostra Silver:")
    df.show(5, truncate=True)

    print("\n Distribuição ICSAP:")
    df.groupBy("is_icsap").count() \
        .withColumn("pct", F.round(F.col("count") / df.count() * 100, 2)) \
        .orderBy("is_icsap") \
        .show()

    print("\n Top 10 CIDs:")
    df.groupBy("cid_categoria", "is_icsap").count() \
        .orderBy(F.col("count").desc()) \
        .show(10)

    # Salva
    save_silver(df, silver_path)

    log.info("=== Pipeline concluído com sucesso ===")
    spark.stop()


if __name__ == "__main__":
    main()
# (esse bloco já está no arquivo — só precisamos ajustar a regra de datas)

"""
dag_pipeline_sus.py
DAG principal do pipeline SIH/DATASUS

Fluxo:
    ingestao_sih → bronze_to_silver → silver_to_gold → join_ibge → visualizacoes

Ambientes suportados:
    - local: lê/escreve em disco local
    - gcp:   lê/escreve em GCS, processa no Dataproc, carrega no BigQuery
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.models import Variable

# ── Configurações padrão ─────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "tcc-sus",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── Parâmetros do pipeline ────────────────────────────────────────────────────
# No GCP esses valores virão de Airflow Variables ou do Cloud Composer
AMBIENTE     = Variable.get("AMBIENTE", default_var="local")  # local | gcp
ESTADOS      = Variable.get("ESTADOS",  default_var="SP,RJ,MG,RS,PR,BA,CE,PE,GO,SC").split(",")
ANOS         = [int(a) for a in Variable.get("ANOS", default_var="2023").split(",")]
MESES        = list(range(1, 13))

# Caminhos — local vs GCP
if AMBIENTE == "gcp":
    BRONZE_PATH = Variable.get("GCS_BRONZE", default_var="gs://tcc-sus-bronze/sih")
    SILVER_PATH = Variable.get("GCS_SILVER", default_var="gs://tcc-sus-silver/sih")
    GOLD_PATH   = Variable.get("GCS_GOLD",   default_var="gs://tcc-sus-gold")
    BQ_DATASET  = Variable.get("BQ_DATASET", default_var="tcc_sus_gold")
    GCP_PROJECT = Variable.get("GCP_PROJECT", default_var="tcc-sus-pipeline")
    GCP_REGION  = Variable.get("GCP_REGION",  default_var="us-central1")
else:
    BASE        = "/opt/airflow"
    BRONZE_PATH = f"{BASE}/data/bronze"
    SILVER_PATH = f"{BASE}/data/silver/sih"
    GOLD_PATH   = f"{BASE}/data/gold"
    BQ_DATASET  = None
    GCP_PROJECT = None
    GCP_REGION  = None

PYSUS_CACHE = "/root/pysus"


# ── Tasks ────────────────────────────────────────────────────────────────────

def ingestao_sih(**context):
    """
    Baixa dados do SIH/DATASUS via pysus.
    Local : salva em ~/pysus/ (cache automático do pysus)
    GCP   : baixa e sobe direto para GCS Bronze
    """
    from pysus.online_data import SIH
    import logging
    import os

    log = logging.getLogger(__name__)
    baixados = []
    pulados  = []
    erros    = []

    for estado in ESTADOS:
        for ano in ANOS:
            for mes in MESES:
                nome = f"RD{estado}{str(ano)[2:]}{mes:02d}.parquet"
                cache = os.path.join(PYSUS_CACHE, nome)

                if os.path.exists(cache):
                    pulados.append(nome)
                    log.info(f"Pulando {nome} — já existe em cache")
                    continue

                log.info(f"Baixando {estado}/{ano}/{mes:02d}...")
                try:
                    parquet_set = SIH.download(
                        states=[estado], years=[ano],
                        months=[mes], groups=["RD"]
                    )

                    # Se GCP: sobe para GCS Bronze
                    if AMBIENTE == "gcp":
                        destino = f"{BRONZE_PATH}/{estado}/{ano}/{mes:02d}/"
                        os.system(f"gsutil -m cp -r {parquet_set.path} {destino}")
                        log.info(f"Subido para GCS: {destino}")

                    baixados.append(nome)
                except Exception as e:
                    log.error(f"Erro {estado}/{ano}/{mes:02d}: {e}")
                    erros.append(nome)

    log.info(f"Ingestão concluída — baixados: {len(baixados)}, pulados: {len(pulados)}, erros: {len(erros)}")

    if erros:
        raise Exception(f"Erros na ingestão: {erros}")

    context["ti"].xcom_push(key="arquivos_baixados", value=baixados)
    context["ti"].xcom_push(key="total_pulados",     value=len(pulados))
    return len(baixados)


def bronze_to_silver(**context):
    """
    Transforma Bronze → Silver.
    Local : roda PySpark local
    GCP   : submete job para Dataproc
    """
    import logging
    import subprocess
    import os

    log = logging.getLogger(__name__)

    if AMBIENTE == "gcp":
        # Submete job Spark para Dataproc
        cmd = [
            "gcloud", "dataproc", "jobs", "submit", "pyspark",
            f"gs://{GCP_PROJECT}-scripts/spark/bronze_to_silver.py",
            f"--cluster=tcc-sus-cluster",
            f"--region={GCP_REGION}",
            f"--project={GCP_PROJECT}",
            "--",
            f"--bronze_path={BRONZE_PATH}",
            f"--silver_path={SILVER_PATH}",
            f"--estados={','.join(ESTADOS)}",
            f"--anos={','.join(str(a) for a in ANOS)}",
        ]
    else:
        cmd = ["python3", "/opt/airflow/spark/bronze_to_silver.py"]

    log.info(f"Executando: {' '.join(cmd)}")
    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        log.error(f"Erro Bronze→Silver:\n{result.stderr}")
        raise Exception(f"bronze_to_silver falhou")

    log.info(f"Bronze→Silver concluído:\n{result.stdout[-500:]}")
    return "silver_ok"


def silver_to_gold(**context):
    """
    Agrega Silver → Gold.
    Local : roda PySpark local
    GCP   : submete job para Dataproc
    """
    import logging
    import subprocess

    log = logging.getLogger(__name__)

    if AMBIENTE == "gcp":
        cmd = [
            "gcloud", "dataproc", "jobs", "submit", "pyspark",
            f"gs://{GCP_PROJECT}-scripts/spark/silver_to_gold.py",
            f"--cluster=tcc-sus-cluster",
            f"--region={GCP_REGION}",
            f"--project={GCP_PROJECT}",
            "--",
            f"--silver_path={SILVER_PATH}",
            f"--gold_path={GOLD_PATH}",
        ]
    else:
        cmd = ["python3", "/opt/airflow/spark/silver_to_gold.py"]

    result = subprocess.run(cmd, capture_output=True, text=True)

    if result.returncode != 0:
        log.error(f"Erro Silver→Gold:\n{result.stderr}")
        raise Exception("silver_to_gold falhou")

    log.info(f"Silver→Gold concluído")
    return "gold_ok"


def join_ibge(**context):
    """Cruza Gold com PIB/IDH do IBGE."""
    import pandas as pd
    import urllib.request
    import gzip, json, os, logging

    log = logging.getLogger(__name__)

    def fetch_json(url):
        with urllib.request.urlopen(url) as r:
            raw = r.read()
            if raw[:2] == b'\x1f\x8b':
                raw = gzip.decompress(raw)
            return json.loads(raw.decode("utf-8"))

    log.info("Baixando dados do IBGE...")

    municipios = fetch_json(
        "https://servicodados.ibge.gov.br/api/v1/localidades/municipios"
    )
    df_mun = pd.DataFrame([{
        "cod_municipio": m["id"],
        "nome_municipio": m["nome"],
        "uf": m["microrregiao"]["mesorregiao"]["UF"]["sigla"]
    } for m in municipios])

    pib_data = fetch_json(
        "https://servicodados.ibge.gov.br/api/v3/agregados/5938/periodos/2021/variaveis/37?localidades=N6"
    )
    resultados = pib_data[0]["resultados"][0]["series"]
    df_pib = pd.DataFrame([{
        "cod_municipio": int(s["localidade"]["id"]),
        "pib_per_capita": float(s["serie"]["2021"])
            if s["serie"].get("2021") and s["serie"]["2021"] != "-" else None
    } for s in resultados])

    df_ibge = df_mun.merge(df_pib, on="cod_municipio", how="left")
    df_ibge["cod_municipio_6"] = df_ibge["cod_municipio"].astype(str).str[:6].astype(int)

    os.makedirs(f"{GOLD_PATH}/../ibge", exist_ok=True)
    df_ibge.to_parquet(f"{GOLD_PATH}/../ibge/municipios_brasil.parquet", index=False)

    log.info(f"IBGE concluído: {len(df_ibge):,} municípios de todo o Brasil")
    return "ibge_ok"


def gold_to_bigquery(**context):
    """
    Carrega Gold no BigQuery.
    Só executa se AMBIENTE == 'gcp'
    """
    import logging
    log = logging.getLogger(__name__)

    if AMBIENTE != "gcp":
        log.info("Ambiente local — BigQuery ignorado")
        return "bq_skipped"

    import subprocess
    tabelas = [
        ("indicadores_municipio", f"{GOLD_PATH}/indicadores_municipio"),
        ("serie_temporal_cid",    f"{GOLD_PATH}/serie_temporal_cid"),
        ("perfil_demografico",    f"{GOLD_PATH}/perfil_demografico"),
    ]

    for tabela, origem in tabelas:
        cmd = [
            "bq", "load",
            "--source_format=PARQUET",
            "--replace",
            f"{BQ_DATASET}.{tabela}",
            f"{origem}/*.parquet"
        ]
        result = subprocess.run(cmd, capture_output=True, text=True)
        if result.returncode != 0:
            log.error(f"Erro ao carregar {tabela}: {result.stderr}")
            raise Exception(f"BigQuery load falhou para {tabela}")
        log.info(f"Carregado no BigQuery: {BQ_DATASET}.{tabela}")

    return "bq_ok"


def gerar_visualizacoes(**context):
    """Gera mapas e gráficos."""
    import subprocess, os, logging
    log = logging.getLogger(__name__)

    os.makedirs("/opt/airflow/outputs/mapas",   exist_ok=True)
    os.makedirs("/opt/airflow/outputs/graficos", exist_ok=True)

    scripts = [
        "/opt/airflow/spark/gerar_visualizacoes.py"
    ]
    for script in scripts:
        if os.path.exists(script):
            result = subprocess.run(["python3", script], capture_output=True, text=True)
            if result.returncode != 0:
                log.warning(f"Aviso em {script}: {result.stderr[-200:]}")
            else:
                log.info(f"Visualizações geradas")

    return "viz_ok"


# ── DAG ──────────────────────────────────────────────────────────────────────
with DAG(
    dag_id="pipeline_sus_sih",
    description="Pipeline SIH/DATASUS: Bronze→Silver→Gold→IBGE→BigQuery→Viz",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 6 1 * *",
    catchup=False,
    tags=["tcc", "sus", "datasus", "saude"],
    doc_md="""
## Pipeline SIH/DATASUS

Pipeline de engenharia de dados para análise epidemiológica do SUS.

### Ambientes
- **local**: executa localmente com PySpark e arquivos em disco
- **gcp**: executa no Dataproc, armazena no GCS, carrega no BigQuery

### Configuração via Airflow Variables
| Variável | Padrão | Descrição |
|---|---|---|
| AMBIENTE | local | local ou gcp |
| ESTADOS | SP,RJ,MG,... | estados a processar |
| ANOS | 2023 | anos a processar |
| GCS_BRONZE | gs://tcc-sus-bronze/sih | bucket Bronze (GCP) |
| GCS_SILVER | gs://tcc-sus-silver/sih | bucket Silver (GCP) |
| GCS_GOLD | gs://tcc-sus-gold | bucket Gold (GCP) |
| BQ_DATASET | tcc_sus_gold | dataset BigQuery (GCP) |
    """,
) as dag:

    t1 = PythonOperator(
        task_id="ingestao_sih",
        python_callable=ingestao_sih,
        doc_md="Baixa SIH/DATASUS via pysus. Retoma de onde parou.",
    )

    t2 = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=bronze_to_silver,
        doc_md="Limpeza, tipagem e flag ICSAP. Local=PySpark, GCP=Dataproc.",
    )

    t3 = PythonOperator(
        task_id="silver_to_gold",
        python_callable=silver_to_gold,
        doc_md="Agrega indicadores por município/período.",
    )

    t4 = PythonOperator(
        task_id="join_ibge",
        python_callable=join_ibge,
        doc_md="Cruza Gold com PIB per capita do IBGE para todos os municípios.",
    )

    t5 = PythonOperator(
        task_id="gold_to_bigquery",
        python_callable=gold_to_bigquery,
        doc_md="Carrega Gold no BigQuery. Ignorado em ambiente local.",
    )

    t6 = PythonOperator(
        task_id="gerar_visualizacoes",
        python_callable=gerar_visualizacoes,
        doc_md="Gera mapas coropléticos e gráficos de correlação.",
    )

    t1 >> t2 >> t3 >> t4 >> t5 >> t6

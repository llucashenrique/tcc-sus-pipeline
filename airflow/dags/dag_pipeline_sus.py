"""
dag_pipeline_sus.py
DAG principal do pipeline SIH/DATASUS

Fluxo:
    ingestao_sih → bronze_to_silver → silver_to_gold → join_ibge → visualizacoes

Schedule: mensal (todo dia 1 às 6h)
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator

# ── Configurações padrão ─────────────────────────────────────────────────────
DEFAULT_ARGS = {
    "owner": "tcc-sus",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── Parâmetros do pipeline ───────────────────────────────────────────────────
ESTADOS  = ["SP"]
ANOS     = [2023]
MESES    = [1]
DATA_DIR = "/opt/airflow/data"
PYSUS_CACHE = "/root/pysus"


# ── Funções de cada etapa ────────────────────────────────────────────────────

def ingestao_sih(**context):
    """Baixa dados do SIH/DATASUS via pysus."""
    from pysus.online_data import SIH
    import logging

    log = logging.getLogger(__name__)
    arquivos_baixados = []

    for estado in ESTADOS:
        for ano in ANOS:
            for mes in MESES:
                log.info(f"Baixando SIH {estado} {ano}/{mes:02d}...")
                try:
                    parquet_set = SIH.download(
                        states=[estado],
                        years=[ano],
                        months=[mes],
                        groups=["RD"]
                    )
                    caminho = str(parquet_set.path)
                    arquivos_baixados.append(caminho)
                    log.info(f"✅ Baixado: {caminho}")
                except Exception as e:
                    log.error(f"❌ Erro ao baixar {estado}/{ano}/{mes}: {e}")
                    raise

    # Passa caminhos para a próxima task via XCom
    context["ti"].xcom_push(key="arquivos_bronze", value=arquivos_baixados)
    log.info(f"Ingestão concluída: {len(arquivos_baixados)} arquivo(s)")
    return arquivos_baixados


def bronze_to_silver(**context):
    """Transforma dados brutos em Silver — limpeza e enriquecimento."""
    import subprocess
    import logging

    log = logging.getLogger(__name__)
    log.info("Iniciando transformação Bronze → Silver...")

    result = subprocess.run(
        ["python3", "/opt/airflow/spark/bronze_to_silver.py"],
        capture_output=True, text=True
    )

    if result.returncode != 0:
        log.error(f"Erro Bronze→Silver:\n{result.stderr}")
        raise Exception(f"bronze_to_silver falhou: {result.stderr}")

    log.info(f"✅ Bronze→Silver concluído:\n{result.stdout}")
    return "silver_ok"


def silver_to_gold(**context):
    """Agrega indicadores por município — camada Gold."""
    import subprocess
    import logging

    log = logging.getLogger(__name__)
    log.info("Iniciando transformação Silver → Gold...")

    result = subprocess.run(
        ["python3", "/opt/airflow/spark/silver_to_gold.py"],
        capture_output=True, text=True
    )

    if result.returncode != 0:
        log.error(f"Erro Silver→Gold:\n{result.stderr}")
        raise Exception(f"silver_to_gold falhou: {result.stderr}")

    log.info(f"✅ Silver→Gold concluído:\n{result.stdout}")
    return "gold_ok"


def join_ibge(**context):
    """Cruza dados Gold com IDH/PIB do IBGE."""
    import pandas as pd
    import pyarrow.parquet as pq
    import urllib.request
    import gzip
    import json
    import logging

    log = logging.getLogger(__name__)
    log.info("Iniciando join com IBGE...")

    def fetch_json(url):
        with urllib.request.urlopen(url) as r:
            raw = r.read()
            if raw[:2] == b'\x1f\x8b':
                raw = gzip.decompress(raw)
            return json.loads(raw.decode("utf-8"))

    # Baixa municípios SP
    municipios = fetch_json(
        "https://servicodados.ibge.gov.br/api/v1/localidades/estados/SP/municipios"
    )
    df_mun = pd.DataFrame([{
        "cod_municipio": m["id"],
        "nome_municipio": m["nome"],
    } for m in municipios])

    # Baixa PIB per capita
    pib_data = fetch_json(
        "https://servicodados.ibge.gov.br/api/v3/agregados/5938/periodos/2021/variaveis/37?localidades=N6[N3[35]]"
    )
    resultados = pib_data[0]["resultados"][0]["series"]
    df_pib = pd.DataFrame([{
        "cod_municipio": int(s["localidade"]["id"]),
        "pib_per_capita": float(s["serie"]["2021"])
            if s["serie"].get("2021") and s["serie"]["2021"] != "-" else None
    } for s in resultados])

    df_ibge = df_mun.merge(df_pib, on="cod_municipio", how="left")
    df_ibge["cod_municipio_6"] = df_ibge["cod_municipio"].astype(str).str[:6].astype(int)

    # Salva
    import os
    os.makedirs(f"{DATA_DIR}/ibge", exist_ok=True)
    df_ibge.to_parquet(f"{DATA_DIR}/ibge/municipios_sp.parquet", index=False)

    log.info(f"✅ IBGE join concluído: {len(df_ibge)} municípios")
    return "ibge_ok"


def gerar_visualizacoes(**context):
    """Gera mapas e gráficos finais."""
    import subprocess
    import logging
    import os

    log = logging.getLogger(__name__)
    log.info("Gerando visualizações...")

    os.makedirs(f"{DATA_DIR}/../outputs/mapas",   exist_ok=True)
    os.makedirs(f"{DATA_DIR}/../outputs/graficos", exist_ok=True)

    scripts = [
        "/opt/airflow/spark/gerar_visualizacoes.py"
    ]

    for script in scripts:
        if os.path.exists(script):
            result = subprocess.run(
                ["python3", script],
                capture_output=True, text=True
            )
            if result.returncode != 0:
                log.warning(f"Aviso em {script}:\n{result.stderr}")
            else:
                log.info(f"✅ {script} concluído")

    return "visualizacoes_ok"


# ── Definição da DAG ─────────────────────────────────────────────────────────
with DAG(
    dag_id="pipeline_sus_sih",
    description="Pipeline SIH/DATASUS: Bronze → Silver → Gold → IBGE → Visualizações",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2024, 1, 1),
    schedule_interval="0 6 1 * *",  # Todo dia 1 do mês às 6h
    catchup=False,
    tags=["tcc", "sus", "datasus", "saude"],
) as dag:

    t1_ingestao = PythonOperator(
        task_id="ingestao_sih",
        python_callable=ingestao_sih,
        doc_md="Baixa dados do SIH/DATASUS via pysus para Bronze.",
    )

    t2_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=bronze_to_silver,
        doc_md="Limpeza, tipagem e flag ICSAP. Bronze → Silver.",
    )

    t3_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=silver_to_gold,
        doc_md="Agrega indicadores por município. Silver → Gold.",
    )

    t4_ibge = PythonOperator(
        task_id="join_ibge",
        python_callable=join_ibge,
        doc_md="Cruza Gold com PIB per capita do IBGE.",
    )

    t5_viz = PythonOperator(
        task_id="gerar_visualizacoes",
        python_callable=gerar_visualizacoes,
        doc_md="Gera mapas coropléticos e gráficos de correlação.",
    )

    # ── Dependências: pipeline sequencial ────────────────────────────────────
    t1_ingestao >> t2_silver >> t3_gold >> t4_ibge >> t5_viz


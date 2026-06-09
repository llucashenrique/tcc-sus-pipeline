"""
validar_bronze.py
Valida a qualidade dos arquivos Bronze antes de processar.
Verifica: estrutura, tipos, valores esperados e consistência.
"""

import os
import glob
import logging
import pandas as pd
import pyarrow.parquet as pq

os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("logs/validacao_bronze.log")
    ]
)
log = logging.getLogger(__name__)

PYSUS_CACHE = os.path.expanduser("~/pysus")

# Colunas obrigatórias que todo arquivo SIH deve ter
COLUNAS_OBRIGATORIAS = [
    "N_AIH", "DIAG_PRINC", "MUNIC_RES", "DT_INTER", "DT_SAIDA",
    "IDADE", "SEXO", "MORTE", "VAL_TOT", "DIAS_PERM",
    "ANO_CMPT", "MES_CMPT", "CNES"
]

# Valores esperados para validação
SEXOS_VALIDOS    = {"1", "3"}
MORTES_VALIDAS   = {"0", "1"}
MES_VALIDO       = range(1, 13)
ANO_MINIMO       = 2018


def validar_arquivo(caminho: str) -> dict:
    """Valida um arquivo parquet do Bronze."""
    nome = os.path.basename(caminho)
    estado = nome[2:4]
    ano    = int("20" + nome[4:6])
    mes    = int(nome[6:8])

    resultado = {
        "arquivo":  nome,
        "estado":   estado,
        "ano":      ano,
        "mes":      mes,
        "status":   "ok",
        "erros":    [],
        "avisos":   [],
        "registros": 0,
        "nulos_diag": 0,
        "nulos_municipio": 0,
        "sexo_invalido": 0,
        "datas_invalidas": 0,
    }

    try:
        df = pq.read_table(caminho).to_pandas()
        resultado["registros"] = len(df)

        if resultado["registros"] == 0:
            resultado["erros"].append("Arquivo vazio!")
            resultado["status"] = "erro"
            return resultado

        # 1. Verifica colunas obrigatórias
        faltando = [c for c in COLUNAS_OBRIGATORIAS if c not in df.columns]
        if faltando:
            resultado["erros"].append(f"Colunas faltando: {faltando}")
            resultado["status"] = "erro"
            return resultado

        # 2. Verifica diagnóstico principal
        nulos_diag = df["DIAG_PRINC"].isna().sum() + (df["DIAG_PRINC"] == "").sum()
        resultado["nulos_diag"] = int(nulos_diag)
        if nulos_diag / len(df) > 0.05:  # mais de 5% sem CID
            resultado["avisos"].append(f"{nulos_diag} registros sem CID ({nulos_diag/len(df)*100:.1f}%)")

        # 3. Verifica município
        nulos_mun = df["MUNIC_RES"].isna().sum()
        resultado["nulos_municipio"] = int(nulos_mun)
        if nulos_mun > 0:
            resultado["avisos"].append(f"{nulos_mun} registros sem município")

        # 4. Verifica sexo
        sexo_inv = (~df["SEXO"].astype(str).isin(SEXOS_VALIDOS)).sum()
        resultado["sexo_invalido"] = int(sexo_inv)
        if sexo_inv > 0:
            resultado["avisos"].append(f"{sexo_inv} registros com sexo inválido")

        # 5. Verifica datas
        try:
            dt_inter = pd.to_datetime(df["DT_INTER"], format="%Y%m%d", errors="coerce")
            dt_saida = pd.to_datetime(df["DT_SAIDA"], format="%Y%m%d", errors="coerce")
            datas_inv = (dt_saida < dt_inter).sum() + dt_inter.isna().sum()
            resultado["datas_invalidas"] = int(datas_inv)
            if datas_inv > 0:
                resultado["avisos"].append(f"{datas_inv} registros com datas inválidas")
        except Exception:
            resultado["avisos"].append("Erro ao validar datas")

        # 6. Verifica consistência ano/mês
        ano_arquivo = df["ANO_CMPT"].astype(str).str[:4]
        if not (ano_arquivo == str(ano)).all():
            inconsistentes = (ano_arquivo != str(ano)).sum()
            resultado["avisos"].append(f"{inconsistentes} registros com ano diferente do arquivo")

        # 7. Verifica tamanho mínimo esperado
        if resultado["registros"] < 100:
            resultado["avisos"].append(f"Poucos registros: {resultado['registros']}")

        if resultado["erros"]:
            resultado["status"] = "erro"
        elif resultado["avisos"]:
            resultado["status"] = "aviso"

    except Exception as e:
        resultado["erros"].append(str(e))
        resultado["status"] = "erro"

    return resultado


def main():
    arquivos = sorted(glob.glob(os.path.join(PYSUS_CACHE, "RD*.parquet")))
    log.info(f"Validando {len(arquivos)} arquivos Bronze...")

    resultados = []
    erros    = []
    avisos   = []
    ok       = []

    for arq in arquivos:
        r = validar_arquivo(arq)
        resultados.append(r)

        if r["status"] == "erro":
            erros.append(r)
            log.error(f"ERRO   {r['arquivo']}: {r['erros']}")
        elif r["status"] == "aviso":
            avisos.append(r)
            log.warning(f"AVISO  {r['arquivo']}: {r['avisos']}")
        else:
            ok.append(r)
            log.info(f"OK     {r['arquivo']} — {r['registros']:,} registros")

    # Relatório final
    print("\n" + "="*60)
    print("         RELATÓRIO DE VALIDAÇÃO — BRONZE")
    print("="*60)
    print(f"  Total arquivos : {len(arquivos):>6}")
    print(f"  OK             : {len(ok):>6} ✅")
    print(f"  Com avisos     : {len(avisos):>6} ⚠️")
    print(f"  Com erros      : {len(erros):>6} ❌")

    total_registros = sum(r["registros"] for r in resultados)
    print(f"\n  Total registros: {total_registros:>10,}")

    if erros:
        print(f"\n❌ Arquivos com erro:")
        for r in erros:
            print(f"  {r['arquivo']}: {r['erros']}")

    if avisos:
        print(f"\n⚠️  Arquivos com avisos:")
        for r in avisos:
            print(f"  {r['arquivo']}: {r['avisos']}")

    # Resumo por estado
    print(f"\n{'Estado':>6} | {'Arqs':>4} | {'Registros':>10} | {'Status'}")
    print("-" * 45)
    por_estado = {}
    for r in resultados:
        e = r["estado"]
        if e not in por_estado:
            por_estado[e] = {"arqs": 0, "regs": 0, "erros": 0, "avisos": 0}
        por_estado[e]["arqs"] += 1
        por_estado[e]["regs"] += r["registros"]
        if r["status"] == "erro":  por_estado[e]["erros"]  += 1
        if r["status"] == "aviso": por_estado[e]["avisos"] += 1

    for estado in sorted(por_estado.keys()):
        d = por_estado[estado]
        if d["erros"] > 0:
            status = "❌ erro"
        elif d["avisos"] > 0:
            status = "⚠️  aviso"
        else:
            status = "✅ ok"
        print(f"{estado:>6} | {d['arqs']:>4} | {d['regs']:>10,} | {status}")

    print("="*60)

    # Salva relatório em JSON
    import json
    with open("logs/validacao_bronze.json", "w") as f:
        json.dump(resultados, f, indent=2, ensure_ascii=False)
    print("\n💾 Relatório salvo em logs/validacao_bronze.json")

if __name__ == "__main__":
    main()

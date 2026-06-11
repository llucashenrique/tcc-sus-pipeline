"""
download_todos_estados.py
Baixa dados do SIH/DATASUS para todos os estados brasileiros.
Retoma de onde parou se interrompido.

Uso:
    python3 download_todos_estados.py          # baixa ano padrão (2023)
    python3 download_todos_estados.py 2022     # baixa 2022
    python3 download_todos_estados.py 2021     # baixa 2021
"""

import os
import sys
import glob
import logging
from pysus.online_data import SIH

os.makedirs("logs", exist_ok=True)

# Ano via argumento ou padrão
ANO = int(sys.argv[1]) if len(sys.argv) > 1 else 2023

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler(f"logs/download_{ANO}.log")
    ]
)
log = logging.getLogger(__name__)

ESTADOS = [
    "AC","AL","AM","AP","BA","CE","DF","ES","GO","MA",
    "MG","MS","MT","PA","PB","PE","PI","PR","RJ","RN",
    "RO","RR","RS","SC","SE","SP","TO"
]
MESES       = list(range(1, 13))
PYSUS_CACHE = os.path.expanduser("~/pysus")


def arquivo_existe(estado, ano, mes):
    nome = f"RD{estado}{str(ano)[2:]}{mes:02d}.parquet"
    return os.path.exists(os.path.join(PYSUS_CACHE, nome))


def main():
    total   = len(ESTADOS) * len(MESES)
    pulados = baixados = erros = 0

    log.info(f"Download SIH {ANO} — {total} arquivos ({len(ESTADOS)} estados x 12 meses)")

    for estado in ESTADOS:
        for mes in MESES:
            if arquivo_existe(estado, ANO, mes):
                pulados += 1
                continue

            pct = (baixados + erros + pulados) / total * 100
            log.info(f"[{pct:5.1f}%] {estado} {ANO}/{mes:02d}...")
            try:
                SIH.download(states=[estado], years=[ANO], months=[mes], groups=["RD"])
                baixados += 1
            except Exception as e:
                log.error(f"Erro {estado}/{ANO}/{mes:02d}: {e}")
                erros += 1

    # Relatório
    print("\n" + "="*45)
    print(f"  RELATÓRIO — {ANO}")
    print("="*45)
    print(f"  Total    : {total:>6}")
    print(f"  Pulados  : {pulados:>6} (já existiam)")
    print(f"  Baixados : {baixados:>6}")
    print(f"  Erros    : {erros:>6}")
    arquivos = glob.glob(os.path.join(PYSUS_CACHE, f"RD*{str(ANO)[2:]}*.parquet"))
    print(f"  Arquivos : {len(arquivos):>6}")
    print("="*45)

    if erros > 0:
        log.warning(f"{erros} erros — rode novamente para retomar")


if __name__ == "__main__":
    main()

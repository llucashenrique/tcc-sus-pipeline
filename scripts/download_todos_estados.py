"""
download_todos_estados.py
Baixa dados do SIH/DATASUS para todos os estados.
Retoma de onde parou se interrompido.
"""

import os
import glob
import logging
from pysus.online_data import SIH

os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("logs/download_todos_estados.log")
    ]
)
log = logging.getLogger(__name__)

ESTADOS = [
    "AC","AL","AM","AP","BA","CE","DF","ES","GO","MA",
    "MG","MS","MT","PA","PB","PE","PI","PR","RJ","RN",
    "RO","RR","RS","SC","SE","SP","TO"
]
ANOS  = [2023]
MESES = list(range(1, 13))
PYSUS_CACHE = os.path.expanduser("~/pysus")

def arquivo_existe(estado, ano, mes):
    nome = f"RD{estado}{str(ano)[2:]}{mes:02d}.parquet"
    return os.path.exists(os.path.join(PYSUS_CACHE, nome))

def main():
    total   = len(ESTADOS) * len(ANOS) * len(MESES)
    pulados = baixados = erros = 0

    log.info(f"Total de arquivos: {total} ({len(ESTADOS)} estados x {len(ANOS)} anos x 12 meses)")

    for ano in ANOS:
        for estado in ESTADOS:
            for mes in MESES:
                if arquivo_existe(estado, ano, mes):
                    pulados += 1
                    continue

                pct = (baixados + erros + pulados) / total * 100
                log.info(f"[{pct:5.1f}%] {estado} {ano}/{mes:02d}...")
                try:
                    SIH.download(states=[estado], years=[ano], months=[mes], groups=["RD"])
                    baixados += 1
                except Exception as e:
                    log.error(f"Erro {estado}/{ano}/{mes:02d}: {e}")
                    erros += 1

    print("\n" + "="*45)
    print("  RELATÓRIO FINAL")
    print("="*45)
    print(f"  Total    : {total:>6}")
    print(f"  Pulados  : {pulados:>6} (já existiam)")
    print(f"  Baixados : {baixados:>6}")
    print(f"  Erros    : {erros:>6}")

    arquivos = glob.glob(os.path.join(PYSUS_CACHE, "RD*.parquet"))
    print(f"  Arquivos : {len(arquivos):>6}")
    print("="*45)

if __name__ == "__main__":
    main()

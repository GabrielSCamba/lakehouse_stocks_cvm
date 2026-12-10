"""Bronze do yfinance: uma streaming table por intervalo de cotação, lida pelo Auto Loader.

Origem (landing, ver src/lakehouse_stocks_cvm/ingestion/yfinance_prices.py):
  /Volumes/<catálogo>/landing/yfinance/prices_<intervalo>/date=<data da coleta>/*.jsonl

Destino: <catálogo>.bronze.yfinance_prices_<intervalo>  (ex.: dev.bronze.yfinance_prices_1d)

Cada coleta diária traz de novo os últimos dias (para pegar correções do Yahoo), então a mesma
barra ticker x data aparece várias vezes aqui; a silver fica com a coleta mais recente (collected_at).
"""

import os

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LANDING = spark.conf.get("landing_path")  # noqa: F821  (spark é injetado pelo pipeline)
YF_ROOT = f"{LANDING}/yfinance"

# Mesmos campos gravados por to_records() no coletor.
PRICES_SCHEMA = """
    ticker STRING, yf_symbol STRING, interval STRING, ts STRING, date STRING,
    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, adj_close DOUBLE, volume BIGINT,
    dividends DOUBLE, stock_splits DOUBLE, collected_at STRING, source STRING,
    _rescued_data STRING
"""


def _price_folders() -> list[str]:
    try:
        return sorted(d for d in os.listdir(YF_ROOT) if d.startswith("prices_"))
    except FileNotFoundError:
        return []


def _define_table(folder: str) -> None:
    source = f"{YF_ROOT}/{folder}"

    @dp.table(
        name=f"yfinance_{folder}",
        comment=f"Cotações B3 via yfinance ({folder}), JSON bruto de todas as coletas. Origem: {source}",
        table_properties={"fonte": "yfinance"},
    )
    # Campo fora do schema (o Yahoo mudou o formato?) vai para _rescued_data: só alerta, não descarta.
    @dp.expect("schema_esperado", "_rescued_data IS NULL")
    def _bronze() -> DataFrame:
        return (
            spark.readStream.format("cloudFiles")  # noqa: F821
            .option("cloudFiles.format", "json")
            .option("pathGlobFilter", "*.jsonl")
            # "date" já é um campo do JSON: não deixa a pasta date=... virar coluna de partição.
            .option("cloudFiles.partitionColumns", "")
            .schema(PRICES_SCHEMA)
            .load(source)
            .withColumn("_arquivo", F.col("_metadata.file_path"))
            .withColumn("_ingerido_em", F.current_timestamp())
        )


for _folder in _price_folders():
    _define_table(_folder)

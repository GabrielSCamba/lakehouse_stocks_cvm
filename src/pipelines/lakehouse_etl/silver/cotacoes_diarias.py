"""Silver: cotação diária de cada ação da B3, uma linha por ticker x dia.

<catálogo>.silver.cotacoes_diarias — chave: ticker + data.

A bronze tem a mesma barra várias vezes (cada coleta diária traz de novo os últimos 7 dias, para
pegar correções do Yahoo). Fica a coleta mais recente de cada ticker x dia.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)


@dp.materialized_view(
    name=f"{CATALOG}.silver.cotacoes_diarias",
    comment=(
        "Cotações diárias das ações da B3 (Yahoo Finance): abertura, máxima, mínima, fechamento, "
        "fechamento ajustado por proventos, volume, dividendos e desdobramentos. Uma linha por ticker x dia, "
        "da coleta mais recente."
    ),
    cluster_by=["ticker", "data"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "ticker IS NOT NULL AND data IS NOT NULL",
    }
)
@dp.expect_all(
    {
        "preco_positivo": "fechamento > 0",
        "maxima_maior_que_minima": "maxima >= minima",
        "fechamento_dentro_do_dia": "fechamento BETWEEN minima * 0.99 AND maxima * 1.01",
        "volume_nao_negativo": "volume >= 0",
        "data_valida": "data BETWEEN '2000-01-01' AND current_date()",
    }
)
def cotacoes_diarias() -> DataFrame:
    df = spark.read.table("yfinance_prices_1d").withColumn(  # noqa: F821
        "coletado_em", F.to_timestamp("collected_at")
    )
    w = Window.partitionBy("ticker", "date").orderBy(F.col("coletado_em").desc(), F.col("_arquivo").desc())
    return (
        df.withColumn("_rn", F.row_number().over(w))
        .filter("_rn = 1")
        .select(
            "ticker",
            F.to_date("date").alias("data"),
            F.col("open").alias("abertura"),
            F.col("high").alias("maxima"),
            F.col("low").alias("minima"),
            F.col("close").alias("fechamento"),
            F.col("adj_close").alias("fechamento_ajustado"),
            "volume",
            F.coalesce("dividends", F.lit(0.0)).alias("dividendos"),
            F.coalesce("stock_splits", F.lit(0.0)).alias("desdobramento"),
            "coletado_em",
        )
    )

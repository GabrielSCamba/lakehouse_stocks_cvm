"""Silver: quantidade de ações de cada empresa em cada documento (DFP + ITR).

<catálogo>.silver.cvm_composicao_capital — uma linha por empresa x documento (dt_refer).
É a base do valor de mercado na gold (ações em circulação x cotação).

Mesmas regras de versão da cvm_demonstracoes: republicação mais recente de cada ano e,
dentro dela, a VERSAO mais recente de cada documento.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)


def _read(fonte: str) -> DataFrame:
    df = spark.read.table(f"cvm_{fonte}_composicao_capital")  # noqa: F821
    latest = Window.partitionBy("_ano")
    return (
        df.withColumn("_max_versao", F.max("_versao").over(latest))
        .filter("_versao = _max_versao")
        .withColumn("fonte", F.lit(fonte.upper()))
    )


@dp.materialized_view(
    name=f"{CATALOG}.silver.cvm_composicao_capital",
    comment=(
        "Quantidade de ações (ordinárias, preferenciais, total e em tesouraria) por empresa e documento "
        "da CVM (DFP anual + ITR trimestral). Versão mais recente de cada documento."
    ),
    cluster_by=["cnpj", "dt_refer"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "cnpj IS NOT NULL AND dt_refer IS NOT NULL",
    }
)
@dp.expect_all(
    {
        "acoes_nao_negativas": "qt_acoes_ordinarias >= 0 AND qt_acoes_preferenciais >= 0",
        "total_igual_on_mais_pn": "qt_acoes_total = qt_acoes_ordinarias + qt_acoes_preferenciais",
        "tesouraria_menor_que_total": "qt_tesouraria_total <= qt_acoes_total",
    }
)
def cvm_composicao_capital() -> DataFrame:
    df = reduce(DataFrame.unionByName, [_read("dfp"), _read("itr")])
    doc = Window.partitionBy("fonte", "CNPJ_CIA", "DT_REFER").orderBy(F.col("VERSAO").cast("int").desc())
    df = df.withColumn("_rn", F.row_number().over(doc)).filter("_rn = 1")

    def qt(col: str):
        return F.col(col).cast("decimal(20,0)").cast("bigint")

    return df.select(
        "fonte",
        F.col("CNPJ_CIA").alias("cnpj"),
        F.col("DENOM_CIA").alias("denominacao"),
        F.to_date("DT_REFER").alias("dt_refer"),
        F.col("VERSAO").cast("int").alias("versao"),
        qt("QT_ACAO_ORDIN_CAP_INTEGR").alias("qt_acoes_ordinarias"),
        qt("QT_ACAO_PREF_CAP_INTEGR").alias("qt_acoes_preferenciais"),
        qt("QT_ACAO_TOTAL_CAP_INTEGR").alias("qt_acoes_total"),
        qt("QT_ACAO_ORDIN_TESOURO").alias("qt_tesouraria_ordinarias"),
        qt("QT_ACAO_PREF_TESOURO").alias("qt_tesouraria_preferenciais"),
        qt("QT_ACAO_TOTAL_TESOURO").alias("qt_tesouraria_total"),
        F.col("_versao").alias("_versao_arquivo"),
    )

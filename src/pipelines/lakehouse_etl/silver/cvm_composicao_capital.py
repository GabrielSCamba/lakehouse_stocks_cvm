"""Silver: quantidade de ações de cada empresa em cada documento (DFP + ITR).

<catálogo>.silver.cvm_composicao_capital — uma linha por empresa x documento (dt_refer).
É a base do valor de mercado na gold (ações em circulação x cotação).

Mesmas regras de versão da cvm_demonstracoes: republicação mais recente de cada ano e,
dentro dela, a VERSAO mais recente de cada documento.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from regras import silver

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)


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
    return silver.cvm_composicao_capital(
        spark.read.table("cvm_dfp_composicao_capital"),  # noqa: F821
        spark.read.table("cvm_itr_composicao_capital"),  # noqa: F821
    )

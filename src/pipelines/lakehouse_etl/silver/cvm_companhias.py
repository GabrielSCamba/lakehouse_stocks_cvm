"""Silver: uma linha por companhia aberta, com cadastro, atividade, segmento de listagem e tickers.

<catálogo>.silver.cvm_companhias — chave: cnpj.

Origem:
- cadastro (cvm_cad_cad_cia_aberta): versão mais recente do arquivo. Um CNPJ pode aparecer mais de
  uma vez (registros repetidos ou antigos); fica o registro ativo e, entre eles, o mais recente.
- FCA geral (cvm_fca_geral): descrição da atividade e site, do documento mais recente da companhia.
- FCA valores mobiliários (cvm_fca_valor_mobiliario): tickers ativos na B3, com a mesma regra do
  coletor de cotações (src/lakehouse_stocks_cvm/ingestion/tickers.py): documento mais recente da
  companhia, Mercado = Bolsa, sem data de fim de negociação, ações ordinárias/preferenciais/units e
  código no padrão B3 (4 letras + 1 ou 2 dígitos).

tickers vem do último FCA da companhia, mesmo que ela já tenha sido cancelada (serve para ligar
cotações antigas à empresa). listada_b3 só é verdadeiro para companhias com tickers e não canceladas.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from regras import silver

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)


@dp.materialized_view(
    name=f"{CATALOG}.silver.cvm_companhias",
    comment=(
        "Companhias abertas registradas na CVM: cadastro (situação, setor, controle acionário, auditor), "
        "atividade, segmento de listagem e tickers ativos na B3. Uma linha por CNPJ."
    ),
)
@dp.expect_all_or_fail(
    {
        "cnpj_formatado": "cnpj RLIKE '^[0-9]{2}[.][0-9]{3}[.][0-9]{3}/[0-9]{4}-[0-9]{2}$'",
        "listada_tem_ticker": "NOT listada_b3 OR size(tickers) > 0",
    }
)
@dp.expect_all(
    {
        "situacao_preenchida": "situacao IS NOT NULL",
    }
)
def cvm_companhias() -> DataFrame:
    return silver.cvm_companhias(
        spark.read.table("cvm_cad_cad_cia_aberta"),  # noqa: F821
        spark.read.table("cvm_fca_geral"),  # noqa: F821
        spark.read.table("cvm_fca_valor_mobiliario"),  # noqa: F821
    )

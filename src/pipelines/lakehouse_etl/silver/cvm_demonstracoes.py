"""Silver: demonstrações financeiras da CVM (DFP + ITR) numa tabela única, tipada e sem duplicatas.

<catálogo>.silver.cvm_demonstracoes — uma linha por empresa x documento x período x conta contábil.

Origem: as tabelas bronze de balanço (BPA, BPP), resultado (DRE) e fluxo de caixa (DFC_MD, DFC_MI),
consolidadas (_con) e individuais (_ind), do DFP (anual) e do ITR (trimestral).

Regras:
- Versão: a CVM republica o arquivo do ano toda semana e a bronze guarda todas as republicações.
  Fica só a mais recente de cada ano (_versao); dentro dela, a versão mais recente de cada documento
  (VERSAO, quando a empresa reapresenta).
- Período: só ORDEM_EXERC = 'ÚLTIMO' (o período do documento). 'PENÚLTIMO' é a coluna comparativa
  do período anterior, que já existe no documento daquele período.
- No ITR a DRE e o DFC trazem o trimestre (3 meses) e o acumulado do ano; os dois ficam, e a coluna
  meses diz qual é qual. Balanços (BPA/BPP) são uma foto na data: dt_ini_exerc e meses ficam nulos.
- Linhas repetidas idênticas, que existem nos arquivos da CVM, são removidas.
- valor em reais: VL_CONTA x 1000 quando ESCALA_MOEDA = 'MIL', exceto o lucro por ação (contas 3.99...),
  que a CVM publica sempre em reais por ação, qualquer que seja a escala do documento.
- Erros de origem: em cerca de 220 de 17,9 milhões de linhas a CVM traz a mesma conta duas vezes no
  mesmo documento com valores diferentes. As duas linhas ficam (não há como saber a certa); quem
  agrega deve tratar (ex.: max_by por conta).
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from regras import silver

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)

DEMONSTRACOES = ["bpa", "bpp", "dre", "dfc_md", "dfc_mi"]
FONTES = ["dfp", "itr"]


@dp.materialized_view(
    name=f"{CATALOG}.silver.cvm_demonstracoes",
    comment=(
        "Demonstrações financeiras da CVM (DFP anual + ITR trimestral): balanço ativo/passivo, DRE e "
        "fluxo de caixa, consolidado e individual. Uma linha por empresa x documento x período x conta; "
        "só a versão mais recente de cada documento; valor em reais."
    ),
    cluster_by=["cnpj", "dt_fim_exerc"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "cnpj IS NOT NULL AND dt_refer IS NOT NULL AND dt_fim_exerc IS NOT NULL AND cd_conta IS NOT NULL",
        "valor_preenchido": "valor IS NOT NULL",
        "periodo_coerente": "dt_ini_exerc IS NULL OR dt_ini_exerc <= dt_fim_exerc",
    }
)
@dp.expect_all(
    {
        "meses_padrao": "meses IS NULL OR meses IN (3, 6, 9, 12)",
        "moeda_real": "moeda = 'REAL'",
        "periodo_ate_referencia": "dt_fim_exerc <= dt_refer",
    }
)
def cvm_demonstracoes() -> DataFrame:
    partes = [
        silver.demonstracao(spark.read.table(f"cvm_{f}_{d}_{s}"), f, d, s)  # noqa: F821
        for f in FONTES
        for d in DEMONSTRACOES
        for s in silver.TIPOS
    ]
    return silver.cvm_demonstracoes(partes)

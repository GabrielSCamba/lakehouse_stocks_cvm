"""Gold: indicadores fundamentalistas por empresa e trimestre.

<catálogo>.gold.indicadores_empresa — uma linha por empresa x fim de trimestre (dt_fim_trimestre).

Origem: silver.cvm_demonstracoes, silver.cvm_composicao_capital, silver.cvm_companhias.

Regras:
- Demonstrativo: o consolidado quando o documento tem; senão o individual (empresas sem controladas).
- Contas: pelo código onde ele é padrão (3.01 receita, 3.03 resultado bruto, 3.05 EBIT, 1 ativo total,
  1.01.01/1.01.02 caixa e aplicações, 2.01.04/2.02.01 empréstimos e financiamentos) e pela descrição onde
  o código muda entre setores (lucro do período: 3.09 em bancos, 3.11 nas demais; patrimônio líquido:
  2.03, 2.05 ou 2.07). Contas repetidas no mesmo documento (erro de origem da CVM) -> max.
- Instituições financeiras (bancos, seguradoras: 3.01 = receitas de intermediação/seguros) têm outro
  plano de contas: margens, EBIT e dívida ficam nulos para elas; lucro, patrimônio e ROE valem.
- Trimestre: o ITR traz o trimestre isolado (meses = 3). O DFP só traz o ano: o 4º trimestre é
  ano (12 meses) - acumulado de 9 meses do ITR do mesmo exercício.
- Últimos 12 meses (_12m): no DFP, o próprio ano; nos demais trimestres, a soma de 4 trimestres
  consecutivos (nulo se faltar algum).
- Ações em circulação (total - tesouraria) vêm da composição do capital da CVM, que existe só a partir
  de 2020 e não informa a unidade: algumas empresas declaram em unidades, outras em milhares. A escala
  é descoberta comparando com as ações implícitas no lucro por ação (lucro da controladora / LPA básico):
  razão perto de 1000 -> estava em milhares. Antes de 2020 (ou sem composição do capital), usa-se a
  própria estimativa lucro / LPA (média ponderada do período, sem separar ON e PN) e acoes_estimadas = true.
- data_disponivel: quando o mercado passa a conhecer o número, pelo prazo legal de entrega
  (ITR: 45 dias após o trimestre; DFP: 90 dias após o exercício). A gold de mercado usa essa data
  para não olhar o futuro.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from regras import empresa

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)


@dp.materialized_view(
    name=f"{CATALOG}.gold.indicadores_empresa",
    comment=(
        "Indicadores fundamentalistas por empresa e trimestre: receita, lucro bruto, EBIT e lucro (trimestre e "
        "últimos 12 meses), caixa, dívida, patrimônio, ações em circulação, margens, ROE, LPA e VPA. "
        "data_disponivel = fim do trimestre + prazo legal de entrega (ITR 45 dias, DFP 90 dias)."
    ),
    cluster_by=["cnpj", "dt_fim_trimestre"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "cnpj IS NOT NULL AND dt_fim_trimestre IS NOT NULL",
        "divulgado_apos_trimestre": "data_disponivel > dt_fim_trimestre",
    }
)
@dp.expect_all(
    {
        "acoes_positivas": "acoes_circulacao IS NULL OR acoes_circulacao > 0",
        "ativo_nao_negativo": "ativo_total IS NULL OR ativo_total >= 0",
        "margem_liquida_plausivel": "margem_liquida_12m IS NULL OR margem_liquida_12m BETWEEN -10 AND 10",
        "roe_plausivel": "roe_12m IS NULL OR roe_12m BETWEEN -5 AND 5",
    }
)
def indicadores_empresa() -> DataFrame:
    def ler(tabela: str) -> DataFrame:
        return spark.read.table(f"{CATALOG}.silver.{tabela}")  # noqa: F821

    return empresa.indicadores_empresa(ler("cvm_demonstracoes"), ler("cvm_composicao_capital"), ler("cvm_companhias"))

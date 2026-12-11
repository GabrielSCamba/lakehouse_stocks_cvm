"""Gold: indicadores de mercado por ticker e dia (valuation e dividendos).

<catálogo>.gold.indicadores_mercado — uma linha por ticker x dia de pregão.

Origem: silver.cotacoes_diarias, silver.cvm_companhias, gold.indicadores_empresa.

Regras:
- Fundamentos sem olhar o futuro: em cada dia vale o último trimestre já disponível ao mercado
  (indicadores_empresa.data_disponivel = fim do trimestre + prazo legal de entrega).
- Valor de mercado da empresa = ações ON em circulação x preço da ON + ações PN em circulação x preço da PN.
  Preço de cada classe = fechamento do ticker mais negociado da classe no dia (ON: final 3; PN: 4 a 8).
  Classe sem cotação usa o preço da outra; units (final 11) não entram no cálculo. Quando as ações são
  estimadas pelo lucro por ação (antes de 2020, sem separação ON/PN): total de ações x preço da ON
  (ou da PN, se não houver ON) e acoes_estimadas = true.
- O Yahoo ajusta os preços antigos por desdobramentos/grupamentos/bonificações, mas a CVM informa a
  quantidade de ações da época. Para o valor de mercado histórico, o preço é "desajustado":
  multiplicado pelos fatores de desdobramento posteriores à data.
- O outro lado do mesmo problema: a quantidade de ações da CVM é a do fim do trimestre e só muda quando
  o trimestre seguinte é divulgado. Um desdobramento no meio do caminho muda o preço na hora; sem
  correção, o valor de mercado ficaria errado pelo fator do evento até o documento seguinte (ex.: FASA3,
  grupamento de 37:1 em 23/11/2026, ficaria 37 vezes maior). Por isso as ações do documento são
  multiplicadas pelos eventos registrados pelo Yahoo entre o fim do trimestre e o dia (ajuste_acoes).
  Exceção: o documento já reflete o evento (a CVM às vezes informa a posição na data de entrega, e o LPA é
  refeito para desdobramentos anteriores à divulgação), percebido quando a mudança de ações em relação ao
  trimestre anterior bate com o fator do evento.
  Se o documento já mostra um evento que só acontece depois da divulgação (MGLU3, 1:8 em 05/09/2017,
  já no trimestre de junho), as ações são divididas pelo fator até a data do evento.
- P/L, P/VP e EV/EBIT são da empresa (iguais para todos os seus tickers); usam o lucro e o patrimônio
  atribuídos à controladora e ficam nulos quando o denominador é zero ou negativo.
- Dividend yield 12m é do ticker: proventos por ação dos últimos 365 dias / fechamento (ambos na base
  ajustada do Yahoo).

Proteções (o valor fica nulo, com uma coluna dizendo por quê):
- preco_defasado: o ticker está há mais de 30 dias sem negócio (sem volume e sem variação de preço).
  O Yahoo repete o último preço de ações sem liquidez por anos (ex.: MMAQ3 parada em R$ 3,00 de 2010 a
  2024); dividend yield e valor de mercado sobre esse preço não significam nada. Não basta olhar o volume:
  em vários tickers o Yahoo traz volume 0 em dias com negócio (ex.: PDGR3 até 2022).
  O preço de cada classe usa só tickers com preço atual.
- acoes_inconsistentes: a quantidade de ações da CVM mudou mais de 10 vezes de um trimestre para o
  seguinte (grupamento, conversão de dívida em ações, erro de escala da fonte). O evento aconteceu em algum
  dia entre os dois trimestres, e até o trimestre seguinte ser divulgado o preço e a quantidade de ações
  podem estar em bases diferentes. Ex.: AZUL3 em 2026, com grupamentos de 75:1 (fev) e 150.000:1 (20/04),
  que o Yahoo não registra; antes de 20/04 o preço era cotado por lote de 1 milhão de ações. Valor de
  mercado e múltiplos ficam nulos do fim do trimestre anterior à mudança até a divulgação do seguinte.
  Para isso a regra consulta o trimestre seguinte, mas só para apagar valores, nunca para calculá-los;
  no trimestre mais recente ainda não há seguinte, então uma mudança nova só é pega quando ele sair.
  Eventos registrados pelo Yahoo são descontados da mudança: esses são corrigidos por ajuste_acoes.
"""

from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from regras import mercado

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)


@dp.materialized_view(
    name=f"{CATALOG}.gold.indicadores_mercado",
    comment=(
        "Indicadores de mercado por ticker e dia: fechamento, volume, dividendos e dividend yield 12m (do ticker); "
        "valor de mercado, P/L, P/VP e EV/EBIT (da empresa), com os fundamentos do último trimestre já divulgado."
    ),
    cluster_by=["ticker", "data"],
)
@dp.expect_all_or_fail(
    {
        "chaves_preenchidas": "ticker IS NOT NULL AND data IS NOT NULL AND cnpj IS NOT NULL",
        "classe_valida": "classe IN ('ON', 'PN', 'UNIT')",
    }
)
@dp.expect_all(
    {
        "valor_mercado_plausivel": "valor_mercado IS NULL OR valor_mercado BETWEEN 1e6 AND 3e12",
        "p_vp_plausivel": "p_vp IS NULL OR p_vp >= 0.02",
        "dividend_yield_plausivel": "dividend_yield_12m IS NULL OR dividend_yield_12m BETWEEN 0 AND 1",
    }
)
def indicadores_mercado() -> DataFrame:
    def ler(tabela: str) -> DataFrame:
        return spark.read.table(f"{CATALOG}.{tabela}")  # noqa: F821

    return mercado.indicadores_mercado(
        ler("silver.cotacoes_diarias"), ler("silver.cvm_companhias"), ler("gold.indicadores_empresa")
    )

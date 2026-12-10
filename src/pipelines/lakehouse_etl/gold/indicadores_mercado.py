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
"""

from pyspark import pipelines as dp
from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

CATALOG = spark.conf.get("catalog")  # noqa: F821  (spark é injetado pelo pipeline)

DIAS_SEM_NEGOCIO = 30  # mais que isso sem negócio: preço defasado
MUDANCA_ACOES = 10.0  # ações mudaram mais que 10x (ou caíram a menos de 1/10) entre trimestres


def _classe(ticker: Column) -> Column:
    sufixo = F.regexp_extract(ticker, r"(\d+)$", 1)
    return (
        F.when(sufixo == "3", "ON")
        .when(sufixo.isin("4", "5", "6", "7", "8"), "PN")
        .when(sufixo == "11", "UNIT")
        .otherwise("OUTRA")
    )


def _cotacoes() -> DataFrame:
    """Cotações com classe, empresa e preço desajustado pelos desdobramentos posteriores."""
    cot = spark.read.table(f"{CATALOG}.silver.cotacoes_diarias")  # noqa: F821
    mapa = spark.read.table(f"{CATALOG}.silver.cvm_companhias").select(  # noqa: F821
        "cnpj", "listada_b3", F.explode("tickers").alias("ticker")
    )
    # fator = produto dos desdobramentos depois da data (ex.: 2.0 = 1 ação virou 2)
    depois = Window.partitionBy("ticker").orderBy("data").rowsBetween(1, Window.unboundedFollowing)
    split = F.when(F.col("desdobramento") > 0, F.col("desdobramento")).otherwise(F.lit(1.0))
    fator = F.coalesce(F.exp(F.sum(F.log(split)).over(depois)), F.lit(1.0))
    ultimos_365 = (
        Window.partitionBy("ticker")
        .orderBy(F.unix_date("data"))
        .rangeBetween(-364, 0)  # o próprio dia e os 364 anteriores
    )
    # Dia com negócio: volume ou variação de preço (o volume do Yahoo falha em alguns tickers).
    anterior = Window.partitionBy("ticker").orderBy("data")
    ate_hoje = anterior.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    negocio = (F.coalesce("volume", F.lit(0)) > 0) | (F.col("fechamento") != F.lag("fechamento").over(anterior))
    ultimo_negocio = F.max(F.when(negocio, F.col("data"))).over(ate_hoje)
    return (
        cot.join(mapa, "ticker", "inner")
        .withColumn("classe", _classe(F.col("ticker")))
        .withColumn("preco_historico", F.col("fechamento") * fator)
        .withColumn("dividendos_12m", F.sum("dividendos").over(ultimos_365))
        .withColumn(
            "preco_defasado",
            ultimo_negocio.isNull() | (F.datediff("data", ultimo_negocio) > DIAS_SEM_NEGOCIO),
        )
    )


def _precos_por_classe(cot: DataFrame) -> DataFrame:
    """Preço (desajustado) da ON e da PN mais negociadas de cada empresa em cada dia (só preços atuais)."""

    def preco(classe: str) -> Column:
        valido = (F.col("classe") == classe) & ~F.col("preco_defasado")
        return F.max_by(
            F.when(valido, F.col("preco_historico")),
            F.when(valido, F.coalesce("volume", F.lit(0))),
        )

    return cot.groupBy("cnpj", "data").agg(preco("ON").alias("preco_on"), preco("PN").alias("preco_pn"))


def _fundamentos_vigentes() -> DataFrame:
    """Trimestres por empresa com o intervalo de datas em que cada um é o mais recente conhecido."""
    ind = spark.read.table(f"{CATALOG}.gold.indicadores_empresa")  # noqa: F821
    # Dois trimestres com a mesma data de disponibilidade: vale o mais recente.
    mesmo_dia = Window.partitionBy("cnpj", "data_disponivel").orderBy(F.col("dt_fim_trimestre").desc())
    ind = ind.withColumn("_rn", F.row_number().over(mesmo_dia)).filter("_rn = 1").drop("_rn")
    seguinte = Window.partitionBy("cnpj").orderBy("data_disponivel")
    return ind.withColumn("vigente_ate", F.lead("data_disponivel").over(seguinte)).select(
        "cnpj",
        "empresa",
        "setor",
        "financeira",
        "dt_fim_trimestre",
        "data_disponivel",
        "vigente_ate",
        "lucro_controladora_12m",
        "patrimonio_controladora",
        "ebit_12m",
        "divida_liquida",
        "acoes_on_circulacao",
        "acoes_pn_circulacao",
        "acoes_circulacao",
        "acoes_estimadas",
    )


def _mudancas_de_acoes() -> DataFrame:
    """Janelas [fim do trimestre, divulgação do seguinte) em que a quantidade de ações mudou > 10x."""
    ind = spark.read.table(f"{CATALOG}.gold.indicadores_empresa").filter("acoes_circulacao > 0")  # noqa: F821
    seguinte = Window.partitionBy("cnpj").orderBy("dt_fim_trimestre")
    razao = F.lead("acoes_circulacao").over(seguinte) / F.col("acoes_circulacao")
    return (
        ind.select(
            "cnpj",
            F.col("dt_fim_trimestre").alias("inicio"),
            F.lead("data_disponivel").over(seguinte).alias("fim"),
            razao.alias("razao"),
        )
        .filter((F.col("razao") > MUDANCA_ACOES) | (F.col("razao") < 1 / MUDANCA_ACOES))
        .drop("razao")
    )


def _razao(num: Column, den: Column) -> Column:
    return F.when(den > 0, num / den.cast("double"))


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
    cot = _cotacoes()
    fund = _fundamentos_vigentes()

    c, f = cot.alias("c"), fund.alias("f")
    df = c.join(
        f,
        (F.col("c.cnpj") == F.col("f.cnpj"))
        & (F.col("c.data") >= F.col("f.data_disponivel"))
        & (F.col("f.vigente_ate").isNull() | (F.col("c.data") < F.col("f.vigente_ate"))),
        "left",
    ).drop(F.col("f.cnpj"))
    df = df.join(_precos_por_classe(cot), ["cnpj", "data"], "left")

    j = _mudancas_de_acoes().alias("j")
    dias = cot.select("cnpj", "data").distinct().alias("d")
    afetados = dias.join(
        j,
        (F.col("d.cnpj") == F.col("j.cnpj"))
        & (F.col("d.data") >= F.col("j.inicio"))
        & (F.col("d.data") < F.col("j.fim")),
        "left_semi",
    ).withColumn("acoes_inconsistentes", F.lit(True))
    df = df.join(afetados, ["cnpj", "data"], "left").fillna(False, subset=["acoes_inconsistentes"])

    on_px = F.coalesce("preco_on", "preco_pn")
    pn_px = F.coalesce("preco_pn", "preco_on")
    valor_mercado = F.coalesce(F.col("acoes_on_circulacao") * on_px, F.lit(0.0)) + F.coalesce(
        F.col("acoes_pn_circulacao") * pn_px, F.lit(0.0)
    )
    por_classe = F.when(F.col("acoes_on_circulacao").isNotNull() & (valor_mercado > 0), valor_mercado)
    estimado = F.when(F.col("acoes_estimadas"), F.col("acoes_circulacao") * on_px)
    df = df.withColumn("valor_mercado", F.when(~F.col("acoes_inconsistentes"), F.coalesce(por_classe, estimado)))
    ev = F.col("valor_mercado") + F.col("divida_liquida").cast("double")

    return df.select(
        "ticker",
        "data",
        "cnpj",
        "empresa",
        "setor",
        "classe",
        "listada_b3",
        "fechamento",
        "fechamento_ajustado",
        "volume",
        "dividendos_12m",
        F.when(~F.col("preco_defasado"), _razao(F.col("dividendos_12m"), F.col("fechamento"))).alias(
            "dividend_yield_12m"
        ),
        "valor_mercado",
        "acoes_estimadas",
        "preco_defasado",
        "acoes_inconsistentes",
        _razao(F.col("valor_mercado"), F.col("lucro_controladora_12m")).alias("p_l"),
        _razao(F.col("valor_mercado"), F.col("patrimonio_controladora")).alias("p_vp"),
        F.when(~F.col("financeira"), _razao(ev, F.col("ebit_12m"))).alias("ev_ebit"),
        F.col("dt_fim_trimestre").alias("trimestre_referencia"),
    )

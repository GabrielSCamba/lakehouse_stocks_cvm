"""Regras da gold de mercado: funções puras sobre DataFrames (sem ler tabelas), testadas em tests/.

O arquivo gold/indicadores_mercado.py lê as tabelas e chama indicadores_mercado(); as regras estão
descritas lá.
"""

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

DIAS_SEM_NEGOCIO = 30  # mais que isso sem negócio: preço defasado
MUDANCA_ACOES = 10.0  # ações mudaram mais que 10x (ou caíram a menos de 1/10) entre trimestres
# |ln(ações do documento / ações do anterior) - ln(fator)| abaixo disso: o documento já reflete o evento
TOLERANCIA_EVENTO = 0.1
# Documento que já mostra um evento ainda por acontecer: só se o evento for até 180 dias após o trimestre
MAX_DIAS_EVENTO_ANTECIPADO = 180


def classe(ticker: Column) -> Column:
    sufixo = F.regexp_extract(ticker, r"(\d+)$", 1)
    return (
        F.when(sufixo == "3", "ON")
        .when(sufixo.isin("4", "5", "6", "7", "8"), "PN")
        .when(sufixo == "11", "UNIT")
        .otherwise("OUTRA")
    )


def cotacoes(cot: DataFrame, companhias: DataFrame) -> DataFrame:
    """Cotações (silver) com empresa, classe, preço desajustado, proventos de 12 meses e preço defasado."""
    mapa = companhias.select("cnpj", "listada_b3", F.explode("tickers").alias("ticker"))
    # fator = produto dos desdobramentos depois da data (ex.: 2.0 = 1 ação virou 2)
    depois = Window.partitionBy("ticker").orderBy("data").rowsBetween(1, Window.unboundedFollowing)
    split = F.when(F.col("desdobramento") > 0, F.col("desdobramento")).otherwise(F.lit(1.0))
    fator = F.coalesce(F.exp(F.sum(F.log(split)).over(depois)), F.lit(1.0))
    ultimos_365 = Window.partitionBy("ticker").orderBy(F.unix_date("data")).rangeBetween(-364, 0)
    # Dia com negócio: volume ou variação de preço (o volume do Yahoo falha em alguns tickers).
    anterior = Window.partitionBy("ticker").orderBy("data")
    ate_hoje = anterior.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    negocio = (F.coalesce("volume", F.lit(0)) > 0) | (F.col("fechamento") != F.lag("fechamento").over(anterior))
    ultimo_negocio = F.max(F.when(negocio, F.col("data"))).over(ate_hoje)
    return (
        cot.join(mapa, "ticker", "inner")
        .withColumn("classe", classe(F.col("ticker")))
        .withColumn("preco_historico", F.col("fechamento") * fator)
        .withColumn("dividendos_12m", F.sum("dividendos").over(ultimos_365))
        .withColumn(
            "preco_defasado",
            ultimo_negocio.isNull() | (F.datediff("data", ultimo_negocio) > DIAS_SEM_NEGOCIO),
        )
    )


def precos_por_classe(cot: DataFrame) -> DataFrame:
    """Preço (desajustado) da ON e da PN mais negociadas de cada empresa em cada dia (só preços atuais)."""

    def preco(nome: str) -> Column:
        valido = (F.col("classe") == nome) & ~F.col("preco_defasado")
        return F.max_by(
            F.when(valido, F.col("preco_historico")),
            F.when(valido, F.coalesce("volume", F.lit(0))),
        )

    return cot.groupBy("cnpj", "data").agg(preco("ON").alias("preco_on"), preco("PN").alias("preco_pn"))


def eventos_de_acoes(cot: DataFrame) -> DataFrame:
    """Desdobramentos, grupamentos e bonificações por empresa e dia (fator 2.0 = cada ação virou 2).

    O Yahoo registra o evento em cada ticker; as classes de uma empresa costumam ter o mesmo fator.
    """
    return (
        cot.filter((F.col("desdobramento") > 0) & (F.col("desdobramento") != 1))
        .groupBy("cnpj", F.col("data").alias("data_evento"))
        .agg(F.percentile_approx("desdobramento", 0.5).alias("fator"))
    )


def _ja_refletido(acoes: Column, anterior: Column, fator: Column) -> Column:
    """O documento já mostra a mudança do evento em relação ao documento anterior."""
    return F.coalesce(F.abs(F.log(acoes / anterior) - F.log(fator)) < TOLERANCIA_EVENTO, F.lit(False))


def com_documento_anterior(ind: DataFrame) -> DataFrame:
    """Acrescenta acoes_anterior: ações em circulação do trimestre anterior da empresa."""
    w = Window.partitionBy("cnpj").orderBy("dt_fim_trimestre")
    return ind.withColumn("acoes_anterior", F.lag("acoes_circulacao").over(w))


def fundamentos_vigentes(ind: DataFrame) -> DataFrame:
    """Trimestres por empresa com o intervalo de datas em que cada um é o mais recente conhecido."""
    ind = com_documento_anterior(ind)
    # Dois trimestres com a mesma data de disponibilidade: vale o mais recente.
    mesmo_dia = Window.partitionBy("cnpj", "data_disponivel").orderBy(F.col("dt_fim_trimestre").desc())
    ind = ind.withColumn("_rn", F.row_number().over(mesmo_dia)).filter("_rn = 1").drop("_rn")
    seguinte = Window.partitionBy("cnpj").orderBy("data_disponivel")
    return ind.withColumn("vigente_ate", F.lead("data_disponivel").over(seguinte)).select(
        "cnpj", "empresa", "setor", "financeira", "dt_fim_trimestre", "data_disponivel", "vigente_ate",
        "lucro_controladora_12m", "patrimonio_controladora", "ebit_12m", "divida_liquida",
        "acoes_on_circulacao", "acoes_pn_circulacao", "acoes_circulacao", "acoes_estimadas", "acoes_anterior",
    )  # fmt: skip


def ajuste_por_eventos(dias: DataFrame, eventos: DataFrame) -> DataFrame:
    """Fator que leva as ações do documento (posição no fim do trimestre) até cada data.

    dias: cnpj, data, dt_fim_trimestre, acoes_circulacao, acoes_anterior.
    Produto dos eventos entre o fim do trimestre e a data, exceto os que o documento já reflete (a CVM
    às vezes informa a posição na data de entrega, e o LPA é refeito para desdobramentos ocorridos antes da
    divulgação). Se o documento já mostra um evento que só acontece depois da divulgação (MGLU3, 1:8 em
    05/09/2017, já no trimestre de junho), as ações são divididas pelo fator até a data do evento.
    Devolve cnpj, data, ajuste_acoes (só onde há evento a aplicar).
    """
    d, e = dias.alias("d"), eventos.alias("e")
    evento, fim = F.col("e.data_evento"), F.col("d.dt_fim_trimestre")
    limite_antecipado = F.date_add(fim, MAX_DIAS_EVENTO_ANTECIPADO)
    j = d.join(
        e,
        (F.col("d.cnpj") == F.col("e.cnpj"))
        & (evento > fim)
        & ((evento <= F.col("d.data")) | (evento <= limite_antecipado)),
    )
    refletido = _ja_refletido(F.col("d.acoes_circulacao"), F.col("d.acoes_anterior"), F.col("e.fator"))
    log_ajuste = (
        # evento já aconteceu e o documento não o mostra: aplica
        F.when((evento <= F.col("d.data")) & ~refletido, F.log("e.fator"))
        # documento já mostra um evento que ainda vai acontecer: desfaz até a data do evento
        .when((evento > F.col("d.data")) & refletido, -F.log("e.fator"))
    )
    return (
        j.withColumn("_log", log_ajuste)
        .filter(F.col("_log").isNotNull())
        .groupBy(F.col("d.cnpj").alias("cnpj"), F.col("d.data").alias("data"))
        .agg(F.exp(F.sum("_log")).alias("ajuste_acoes"))
    )


def mudancas_de_acoes(ind: DataFrame, eventos: DataFrame) -> DataFrame:
    """Janelas [fim do trimestre, divulgação do seguinte) em que as ações mudaram > 10x sem explicação.

    A mudança entre dois documentos é descontada dos eventos registrados entre eles (que o primeiro ainda
    não reflete): um grupamento de 100:1 que o Yahoo registra é corrigido por ajuste_por_eventos, não anulado.
    """
    seguinte = Window.partitionBy("cnpj").orderBy("dt_fim_trimestre")
    pares = (
        com_documento_anterior(ind.filter("acoes_circulacao > 0"))
        .withColumn("acoes_seguinte", F.lead("acoes_circulacao").over(seguinte))
        .withColumn("fim_seguinte", F.lead("dt_fim_trimestre").over(seguinte))
        .withColumn("fim", F.lead("data_disponivel").over(seguinte))
        .filter(F.col("acoes_seguinte").isNotNull())
        .alias("p")
    )
    e = eventos.alias("e")
    explicado = (
        pares.join(
            e,
            (F.col("p.cnpj") == F.col("e.cnpj"))
            & (F.col("e.data_evento") > F.col("p.dt_fim_trimestre"))
            & (F.col("e.data_evento") <= F.col("p.fim")),
        )
        .filter(~_ja_refletido(F.col("p.acoes_circulacao"), F.col("p.acoes_anterior"), F.col("e.fator")))
        .groupBy(F.col("p.cnpj").alias("cnpj"), F.col("p.dt_fim_trimestre").alias("dt_fim_trimestre"))
        .agg(
            # o documento seguinte reflete os eventos até o fim do seu trimestre ou, às vezes, até a entrega
            F.sum(F.when(F.col("e.data_evento") <= F.col("p.fim_seguinte"), F.log("e.fator"))).alias("_log_fim"),
            F.sum(F.log("e.fator")).alias("_log_entrega"),
        )
    )
    razao = F.log(F.col("acoes_seguinte") / F.col("acoes_circulacao"))
    mudanca = F.least(
        F.abs(razao - F.coalesce("_log_fim", F.lit(0.0))), F.abs(razao - F.coalesce("_log_entrega", F.lit(0.0)))
    )
    return (
        pares.join(explicado, ["cnpj", "dt_fim_trimestre"], "left")
        .filter(mudanca > F.log(F.lit(MUDANCA_ACOES)))
        .select("cnpj", F.col("dt_fim_trimestre").alias("inicio"), "fim")
    )


def _razao(num: Column, den: Column) -> Column:
    return F.when(den > 0, num / den.cast("double"))


def indicadores_mercado(cot: DataFrame, companhias: DataFrame, ind: DataFrame) -> DataFrame:
    """cot: silver.cotacoes_diarias; companhias: silver.cvm_companhias; ind: gold.indicadores_empresa."""
    cot = cotacoes(cot, companhias)
    fund = fundamentos_vigentes(ind)
    eventos = eventos_de_acoes(cot)

    c, f = cot.alias("c"), fund.alias("f")
    df = c.join(
        f,
        (F.col("c.cnpj") == F.col("f.cnpj"))
        & (F.col("c.data") >= F.col("f.data_disponivel"))
        & (F.col("f.vigente_ate").isNull() | (F.col("c.data") < F.col("f.vigente_ate"))),
        "left",
    ).drop(F.col("f.cnpj"))
    df = df.join(precos_por_classe(cot), ["cnpj", "data"], "left")

    dias_empresa = df.select("cnpj", "data", "dt_fim_trimestre", "acoes_circulacao", "acoes_anterior").distinct()
    df = df.join(
        ajuste_por_eventos(dias_empresa.filter("dt_fim_trimestre IS NOT NULL"), eventos), ["cnpj", "data"], "left"
    )
    df = df.fillna(1.0, subset=["ajuste_acoes"])

    j = mudancas_de_acoes(ind, eventos).alias("j")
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
    df = df.withColumn(
        "valor_mercado",
        F.when(~F.col("acoes_inconsistentes"), F.coalesce(por_classe, estimado) * F.col("ajuste_acoes")),
    )
    ev = F.col("valor_mercado") + F.col("divida_liquida").cast("double")

    return df.select(
        "ticker", "data", "cnpj", "empresa", "setor", "classe", "listada_b3",
        "fechamento", "fechamento_ajustado", "volume", "dividendos_12m",
        F.when(~F.col("preco_defasado"), _razao(F.col("dividendos_12m"), F.col("fechamento"))).alias(
            "dividend_yield_12m"
        ),
        "valor_mercado", "acoes_estimadas", "ajuste_acoes", "preco_defasado", "acoes_inconsistentes",
        _razao(F.col("valor_mercado"), F.col("lucro_controladora_12m")).alias("p_l"),
        _razao(F.col("valor_mercado"), F.col("patrimonio_controladora")).alias("p_vp"),
        F.when(~F.col("financeira"), _razao(ev, F.col("ebit_12m"))).alias("ev_ebit"),
        F.col("dt_fim_trimestre").alias("trimestre_referencia"),
    )  # fmt: skip

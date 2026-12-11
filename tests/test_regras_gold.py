"""Testes das regras da gold (src/pipelines/lakehouse_etl/regras) com DataFrames pequenos montados à mão.

Precisam de Spark: localmente usam o Databricks Connect (serverless); no GitHub Actions, PySpark local.
"""

import datetime as dt
from decimal import Decimal

import pytest
from regras import empresa, mercado

COTACOES = (
    "ticker string, data date, fechamento double, fechamento_ajustado double, volume long, "
    "dividendos double, desdobramento double"
)
COMPANHIAS = "cnpj string, listada_b3 boolean, tickers array<string>"
INDICADORES = (
    "cnpj string, empresa string, setor string, financeira boolean, dt_fim_trimestre date, data_disponivel date, "
    "lucro_controladora_12m double, patrimonio_controladora double, ebit_12m double, divida_liquida double, "
    "acoes_on_circulacao long, acoes_pn_circulacao long, acoes_circulacao long, acoes_estimadas boolean"
)


def d(texto: str) -> dt.date:
    return dt.date.fromisoformat(texto)


def dias(inicio: str, fim: str, passo: int = 1) -> list[dt.date]:
    a, b = d(inicio), d(fim)
    return [a + dt.timedelta(days=i) for i in range(0, (b - a).days + 1, passo)]


def cotacao(ticker: str, data: dt.date, preco: float, volume: int = 100, dividendos=0.0, desdobramento=0.0):
    return (ticker, data, preco, preco, volume, dividendos, desdobramento)


def trimestre(cnpj: str, fim: str, divulgado: str, acoes: int):
    return (
        cnpj, "Empresa", "Setor", False, d(fim), d(divulgado),
        1_000.0, 10_000.0, 1_000.0, 0.0,
        acoes, 0, acoes, False,
    )  # fmt: skip


def mercado_por_dia(spark, cot, trimestres, cnpj="C1", ticker="AAAA3"):
    df = mercado.indicadores_mercado(
        spark.createDataFrame(cot, COTACOES),
        spark.createDataFrame([(cnpj, True, [ticker])], COMPANHIAS),
        spark.createDataFrame(trimestres, INDICADORES),
    )
    return {r["data"]: r for r in df.filter(df.ticker == ticker).collect()}


# --- gold de mercado ---------------------------------------------------------------------------------


def test_valor_de_mercado_continuo_em_desdobramento_depois_do_trimestre(spark):
    # Trimestre de março com 1.000 ações; desdobramento 1:2 em 05/06. O Yahoo ajusta o preço antigo
    # (R$ 10 vira R$ 5), então o preço é 5 nos dois lados e a empresa vale 10.000 antes e depois.
    cot = [
        cotacao("AAAA3", x, 5.0 + (0.001 if x.day % 2 else 0), desdobramento=2.0 if x == d("2024-06-05") else 0.0)
        for x in dias("2024-06-03", "2024-06-07")
    ]
    tri = [trimestre("C1", "2023-12-31", "2024-03-30", 1_000), trimestre("C1", "2024-03-31", "2024-05-15", 1_000)]
    r = mercado_por_dia(spark, cot, tri)

    assert r[d("2024-06-04")]["ajuste_acoes"] == 1.0
    assert r[d("2024-06-05")]["ajuste_acoes"] == pytest.approx(2.0)
    antes, depois = r[d("2024-06-04")]["valor_mercado"], r[d("2024-06-06")]["valor_mercado"]
    assert antes == pytest.approx(10_000, rel=1e-3)
    assert depois == pytest.approx(10_000, rel=1e-3)
    assert not r[d("2024-06-06")]["acoes_inconsistentes"]


def test_documento_que_ja_reflete_o_evento_nao_e_ajustado(spark):
    # Desdobramento 1:20 em 20/04, depois do fim do trimestre, mas o documento de março (entregue em maio)
    # já informa as 20.000 ações: nem ajuste nem anulação.
    cot = [cotacao("AAAA3", d("2024-04-20"), 5.0, desdobramento=20.0)] + [
        cotacao("AAAA3", x, 5.0 + x.day / 1000) for x in dias("2024-06-03", "2024-06-05")
    ]
    tri = [trimestre("C1", "2023-12-31", "2024-03-30", 1_000), trimestre("C1", "2024-03-31", "2024-05-15", 20_000)]
    r = mercado_por_dia(spark, cot, tri)[d("2024-06-03")]

    assert r["ajuste_acoes"] == 1.0
    assert not r["acoes_inconsistentes"]
    assert r["valor_mercado"] == pytest.approx(20_000 * 5.003)


def test_documento_que_antecipa_o_evento_e_desfeito_ate_a_data(spark):
    # O documento de março (entregue em maio) já mostra as 4.000 ações de um desdobramento 1:4 que só
    # acontece em 10/06: até lá as ações são divididas por 4, e o valor de mercado não salta no evento.
    cot = [
        cotacao("AAAA3", x, 5.0 + (0.001 if x.day % 2 else 0), desdobramento=4.0 if x == d("2024-06-10") else 0.0)
        for x in dias("2024-06-03", "2024-06-12")
    ]
    tri = [trimestre("C1", "2023-12-31", "2024-03-30", 1_000), trimestre("C1", "2024-03-31", "2024-05-15", 4_000)]
    r = mercado_por_dia(spark, cot, tri)

    assert r[d("2024-06-04")]["ajuste_acoes"] == pytest.approx(0.25)
    assert r[d("2024-06-10")]["ajuste_acoes"] == 1.0
    assert r[d("2024-06-04")]["valor_mercado"] == pytest.approx(20_000, rel=1e-3)
    assert r[d("2024-06-12")]["valor_mercado"] == pytest.approx(20_000, rel=1e-3)


def test_mudanca_de_acoes_sem_evento_anula_o_valor_de_mercado(spark):
    # Ações saltam de 1.000 para 50.000 sem evento no Yahoo: do fim de dezembro até a divulgação do
    # trimestre de março o preço e as ações podem estar em bases diferentes.
    cot = [cotacao("AAAA3", x, 5.0 + x.day / 1000) for x in [d("2024-04-10"), d("2024-06-03")]]
    tri = [trimestre("C1", "2023-12-31", "2024-03-30", 1_000), trimestre("C1", "2024-03-31", "2024-05-15", 50_000)]
    r = mercado_por_dia(spark, cot, tri)

    assert r[d("2024-04-10")]["acoes_inconsistentes"]
    assert r[d("2024-04-10")]["valor_mercado"] is None
    assert not r[d("2024-06-03")]["acoes_inconsistentes"]
    assert r[d("2024-06-03")]["valor_mercado"] == pytest.approx(50_000 * 5.003)


def test_mudanca_explicada_por_evento_registrado_e_ajustada(spark):
    # Mesma mudança, agora com a bonificação de 50 por 1 registrada pelo Yahoo em 10/02: até a
    # divulgação de março, as ações de dezembro são multiplicadas por 50.
    cot = [cotacao("AAAA3", d("2024-02-10"), 5.0, desdobramento=50.0)] + [
        cotacao("AAAA3", x, 5.0 + x.day / 1000) for x in [d("2024-04-10"), d("2024-06-03")]
    ]
    tri = [trimestre("C1", "2023-12-31", "2024-03-30", 1_000), trimestre("C1", "2024-03-31", "2024-05-15", 50_000)]
    r = mercado_por_dia(spark, cot, tri)

    assert not r[d("2024-04-10")]["acoes_inconsistentes"]
    assert r[d("2024-04-10")]["ajuste_acoes"] == pytest.approx(50.0)
    assert r[d("2024-04-10")]["valor_mercado"] == pytest.approx(50_000 * 5.010)
    assert r[d("2024-06-03")]["ajuste_acoes"] == 1.0


def test_preco_parado_nao_tem_dividend_yield(spark):
    # BBBB3 repete R$ 3,00 sem volume por dois meses (o Yahoo faz isso com ações sem liquidez);
    # AAAA3 negocia todo dia. Os dois pagam R$ 0,30 no último dia.
    ultimo = d("2024-03-01")
    cot = []
    for x in dias("2024-01-01", "2024-03-01", passo=5):
        div = 0.3 if x == ultimo else 0.0
        cot.append(cotacao("AAAA3", x, 3.0 + x.day / 1000, dividendos=div))
        cot.append(cotacao("BBBB3", x, 3.0, volume=0, dividendos=div))
    df = mercado.indicadores_mercado(
        spark.createDataFrame(cot, COTACOES),
        spark.createDataFrame([("C1", True, ["AAAA3"]), ("C2", True, ["BBBB3"])], COMPANHIAS),
        spark.createDataFrame([], INDICADORES),
    )
    r = {x["ticker"]: x for x in df.filter(df.data == ultimo).collect()}

    assert not r["AAAA3"]["preco_defasado"]
    assert r["AAAA3"]["dividend_yield_12m"] == pytest.approx(0.3 / 3.001)
    assert r["BBBB3"]["preco_defasado"]
    assert r["BBBB3"]["dividend_yield_12m"] is None


# --- gold de empresas --------------------------------------------------------------------------------

DRE = (
    "cnpj string, fonte string, dt_refer date, consolidado boolean, financeira boolean, dt_ini_exerc date, "
    "dt_fim_exerc date, meses int, receita decimal(28,4), lucro_bruto decimal(28,4), ebit decimal(28,4), "
    "lucro_liquido decimal(28,4), lucro_controladora decimal(28,4), lpa_basico decimal(28,4)"
)


def dre_linha(fonte: str, refer: str, inicio: str, fim: str, meses: int, receita: int, cnpj="C1", lpa=None, lucro=None):
    v = Decimal(receita)
    lucro = Decimal(lucro) if lucro is not None else v
    return (cnpj, fonte, d(refer), True, False, d(inicio), d(fim), meses, v, v, v, lucro, lucro, lpa)


def test_quarto_trimestre_e_ultimos_12_meses(spark):
    linhas = [
        dre_linha("ITR", "2023-03-31", "2023-01-01", "2023-03-31", 3, 100),
        dre_linha("ITR", "2023-06-30", "2023-04-01", "2023-06-30", 3, 110),
        dre_linha("ITR", "2023-09-30", "2023-07-01", "2023-09-30", 3, 120),
        dre_linha("ITR", "2023-09-30", "2023-01-01", "2023-09-30", 9, 330),
        dre_linha("DFP", "2023-12-31", "2023-01-01", "2023-12-31", 12, 460),
        dre_linha("ITR", "2024-03-31", "2024-01-01", "2024-03-31", 3, 140),
        # falta o 2º trimestre de 2024
        dre_linha("ITR", "2024-09-30", "2024-07-01", "2024-09-30", 3, 150),
    ]
    tri = empresa.ultimos_12m(empresa.trimestres(spark.createDataFrame(linhas, DRE)))
    r = {x["dt_fim_trimestre"]: x for x in tri.collect()}

    assert r[d("2023-12-31")]["receita_tri"] == 130  # DFP (460) - 9 meses do ITR (330)
    assert r[d("2023-12-31")]["receita_12m"] == 460  # no DFP, o próprio ano
    assert r[d("2023-09-30")]["receita_12m"] is None  # só 3 trimestres antes dele
    assert r[d("2024-03-31")]["receita_12m"] == 110 + 120 + 130 + 140
    assert r[d("2024-09-30")]["receita_12m"] is None  # trimestres não consecutivos


def test_escala_das_acoes_descoberta_pelo_lucro_por_acao(spark):
    # Lucro de 5 milhões e LPA de R$ 5: 1 milhão de ações. C1 declara 1.000 (em milhares), C2 declara
    # 1.000.000 (em unidades) e C3 não tem composição do capital (ações estimadas).
    dre = spark.createDataFrame(
        [
            dre_linha("ITR", "2024-03-31", "2024-01-01", "2024-03-31", 3, 1, cnpj=c, lpa=Decimal(5), lucro=5_000_000)
            for c in ["C1", "C2", "C3"]
        ],
        DRE,
    )
    cc = spark.createDataFrame(
        [
            ("C1", "ITR", d("2024-03-31"), 1_000, 0, 1_000, None, None, None),
            ("C2", "ITR", d("2024-03-31"), 1_000_000, 0, 1_000_000, None, None, None),
        ],
        "cnpj string, fonte string, dt_refer date, qt_acoes_ordinarias long, qt_acoes_preferenciais long, "
        "qt_acoes_total long, qt_tesouraria_ordinarias long, qt_tesouraria_preferenciais long, "
        "qt_tesouraria_total long",
    )
    r = {x["cnpj"]: x for x in empresa.acoes(cc, dre).collect()}

    assert r["C1"]["acoes_circulacao"] == 1_000_000
    assert r["C1"]["acoes_on_circulacao"] == 1_000_000
    assert r["C2"]["acoes_circulacao"] == 1_000_000
    assert not r["C2"]["acoes_estimadas"]
    assert r["C3"]["acoes_circulacao"] == 1_000_000
    assert r["C3"]["acoes_estimadas"]

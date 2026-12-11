"""Testes das regras da silver (src/pipelines/lakehouse_etl/regras/silver.py).

As tabelas da bronze são montadas à mão como na origem: colunas da CVM em texto, _versao = carimbo da
republicação do arquivo (ex.: 20261206T105053Z) e _ano = ano do arquivo.
"""

import datetime as dt
from decimal import Decimal

from regras import silver

V1, V2 = "20260101T000000Z", "20260201T000000Z"  # duas republicações do mesmo arquivo


def bronze(spark, linhas: list[dict], inteiros=("_ano",), decimais=()):
    """DataFrame com as chaves das linhas como colunas: texto, salvo as listadas como inteiro/double."""
    colunas = list(dict.fromkeys(c for linha in linhas for c in linha))

    def tipo(c):
        return "int" if c in inteiros else "double" if c in decimais else "long" if c == "volume" else "string"

    schema = ", ".join(f"`{c}` {tipo(c)}" for c in colunas)
    return spark.createDataFrame([tuple(linha.get(c) for c in colunas) for linha in linhas], schema)


# --- cvm_demonstracoes ---------------------------------------------------------------------------------


def conta(cd: str, valor: str, *, versao_arquivo=V2, versao="1", ordem="ÚLTIMO", ini="2024-01-01", **extra):
    linha = {
        "CNPJ_CIA": "00.000.000/0001-00", "CD_CVM": "123", "DENOM_CIA": "EMPRESA SA",
        "DT_REFER": "2024-03-31", "VERSAO": versao, "DT_INI_EXERC": ini, "DT_FIM_EXERC": "2024-03-31",
        "CD_CONTA": cd, "DS_CONTA": f"Conta {cd}", "ST_CONTA_FIXA": "S", "VL_CONTA": valor,
        "ESCALA_MOEDA": "MIL", "MOEDA": "REAL", "ORDEM_EXERC": ordem, "_versao": versao_arquivo, "_ano": 2024,
    }  # fmt: skip
    return linha | extra


def demonstracoes(spark, linhas, dem="dre", sem_inicio=False):
    df = bronze(spark, linhas)
    if sem_inicio:  # balanços não têm DT_INI_EXERC na CVM
        df = df.drop("DT_INI_EXERC")
    return silver.cvm_demonstracoes([silver.demonstracao(df, "itr", dem, "con")]).collect()


def test_demonstracoes_ficam_com_a_ultima_publicacao_e_o_periodo_do_documento(spark):
    linhas = [
        conta("3.01", "100", versao_arquivo=V1),  # republicação antiga do arquivo
        conta("3.01", "200"),  # documento original (VERSAO 1) na republicação nova
        conta("3.01", "250", versao="2"),  # reapresentação do documento
        conta("3.01", "250", versao="2"),  # linha repetida idêntica
        conta("3.01", "90", versao="2", ordem="PENÚLTIMO"),  # comparativo do período anterior
    ]
    r = demonstracoes(spark, linhas)

    assert len(r) == 1
    assert r[0]["versao"] == 2
    assert r[0]["valor"] == Decimal(250000)  # escala MIL


def test_demonstracoes_valor_meses_e_nivel(spark):
    linhas = [
        conta("3.01", "1.5"),  # trimestre, em milhares
        conta("3.01.01", "2", ini="2024-01-01", DT_REFER="2024-09-30", DT_FIM_EXERC="2024-09-30"),  # 9 meses
        conta("3.99.01.01", "0.42", ST_CONTA_FIXA="N"),  # lucro por ação: sempre em reais
        conta("3.11", "7", ESCALA_MOEDA="UNIDADE"),
    ]
    r = {x["cd_conta"]: x for x in demonstracoes(spark, linhas)}

    assert r["3.01"]["valor"] == Decimal(1500)
    assert r["3.01"]["meses"] == 3
    assert r["3.01"]["nivel"] == 1
    assert r["3.01"]["conta_fixa"]
    assert r["3.01.01"]["meses"] == 9
    assert r["3.01.01"]["nivel"] == 2
    assert r["3.99.01.01"]["valor"] == Decimal("0.42")
    assert not r["3.99.01.01"]["conta_fixa"]
    assert r["3.11"]["valor"] == Decimal(7)
    assert r["3.01"]["dt_fim_exerc"] == dt.date(2024, 3, 31)


def test_balanco_sem_inicio_de_periodo(spark):
    r = demonstracoes(spark, [conta("1", "10")], dem="bpa", sem_inicio=True)[0]

    assert r["demonstracao"] == "BPA"
    assert r["consolidado"]
    assert r["dt_ini_exerc"] is None
    assert r["meses"] is None


# --- cvm_composicao_capital ----------------------------------------------------------------------------


def capital(total: str, *, versao="1", versao_arquivo=V2, refer="2024-03-31"):
    return {
        "CNPJ_CIA": "00.000.000/0001-00", "DENOM_CIA": "EMPRESA SA", "DT_REFER": refer, "VERSAO": versao,
        "QT_ACAO_ORDIN_CAP_INTEGR": total, "QT_ACAO_PREF_CAP_INTEGR": "0", "QT_ACAO_TOTAL_CAP_INTEGR": total,
        "QT_ACAO_ORDIN_TESOURO": "5", "QT_ACAO_PREF_TESOURO": "0", "QT_ACAO_TOTAL_TESOURO": "5",
        "_versao": versao_arquivo, "_ano": 2024,
    }  # fmt: skip


def test_composicao_capital_versao_mais_recente_de_cada_documento(spark):
    itr = bronze(
        spark,
        [
            capital("1", versao_arquivo=V1),  # republicação antiga
            capital("1000"),
            capital("2865417020", versao="2"),  # reapresentação: vale esta
            capital("3000", refer="2024-06-30"),
        ],
    )
    dfp = bronze(spark, [capital("4000", refer="2023-12-31")])
    r = {(x["fonte"], x["dt_refer"]): x for x in silver.cvm_composicao_capital(dfp, itr).collect()}

    assert len(r) == 3
    mar = r[("ITR", dt.date(2024, 3, 31))]
    assert mar["versao"] == 2
    assert mar["qt_acoes_total"] == 2_865_417_020  # cabe em bigint, não em int
    assert mar["qt_tesouraria_total"] == 5
    assert r[("DFP", dt.date(2023, 12, 31))]["qt_acoes_ordinarias"] == 4000


# --- cotacoes_diarias ----------------------------------------------------------------------------------


def preco(dia: str, fechamento: float, coletado: str, arquivo: str, **extra):
    linha = {
        "ticker": "PETR4", "date": dia, "open": fechamento, "high": fechamento, "low": fechamento,
        "close": fechamento, "adj_close": fechamento, "volume": 100, "dividends": None, "stock_splits": None,
        "collected_at": coletado, "_arquivo": arquivo,
    }  # fmt: skip
    return linha | extra


def test_cotacoes_ficam_com_a_coleta_mais_recente(spark):
    linhas = [
        preco("2026-12-02", 30.0, "2026-12-02T22:30:00+00:00", "a"),
        preco("2026-12-02", 31.0, "2026-12-03T22:30:00+00:00", "b"),  # coleta seguinte corrigiu o preço
        preco("2026-12-03", 32.0, "2026-12-03T22:30:00+00:00", "b", dividends=0.5, stock_splits=2.0),
        preco("2026-12-03", 33.0, "2026-12-03T22:30:00+00:00", "c"),  # mesma hora: vale o último arquivo
    ]
    precos = bronze(spark, linhas, decimais=("open", "high", "low", "close", "adj_close", "dividends", "stock_splits"))
    r = {x["data"]: x for x in silver.cotacoes_diarias(precos).collect()}

    assert len(r) == 2
    assert r[dt.date(2026, 12, 2)]["fechamento"] == 31.0
    assert r[dt.date(2026, 12, 2)]["dividendos"] == 0.0  # nulo vira zero
    assert r[dt.date(2026, 12, 2)]["desdobramento"] == 0.0
    assert r[dt.date(2026, 12, 3)]["fechamento"] == 33.0


# --- cvm_companhias ------------------------------------------------------------------------------------


def cadastro(cnpj: str, sit: str, dt_reg: str, nome_comercial: str = "", **extra):
    linha = {
        "CNPJ_CIA": cnpj, "CD_CVM": "1", "DENOM_SOCIAL": f"RAZAO {cnpj}", "DENOM_COMERC": nome_comercial,
        "SIT": sit, "DT_REG": dt_reg, "DT_INI_SIT": dt_reg, "DT_CANCEL": "", "MOTIVO_CANCEL": "",
        "SETOR_ATIV": "Energia", "TP_MERC": "BOLSA", "CATEG_REG": "A", "SIT_EMISSOR": "", "CONTROLE_ACIONARIO": "",
        "UF": "RJ", "MUN": "RIO DE JANEIRO", "AUDITOR": "", "_versao": V2, "_ano": 2026,
    }  # fmt: skip
    return linha | extra


def valor_mobiliario(cnpj: str, codigo: str, *, ref="2026-01-01", versao="1", **extra):
    linha = {
        "CNPJ_Companhia": cnpj, "Data_Referencia": ref, "Versao": versao, "Mercado": "Bolsa",
        "Data_Fim_Negociacao": "", "Valor_Mobiliario": "Ações Ordinárias", "Codigo_Negociacao": codigo,
        "Segmento": "Novo Mercado", "_versao": V2, "_ano": 2026,
    }  # fmt: skip
    return linha | extra


def geral(cnpj: str, atividade: str, *, ref="2026-01-01"):
    return {
        "CNPJ_Companhia": cnpj, "Data_Referencia": ref, "Versao": "1", "Descricao_Atividade": atividade,
        "Pagina_Web": "www.exemplo.com.br", "_versao": V2, "_ano": 2026,
    }  # fmt: skip


A, B, C = "11.111.111/0001-11", "22.222.222/0001-22", "33.333.333/0001-33"


def companhias(spark, cad, fca, vm):
    df = silver.cvm_companhias(bronze(spark, cad), bronze(spark, fca), bronze(spark, vm))
    return {x["cnpj"]: x for x in df.collect()}


def test_companhia_ativa_vale_mais_que_registro_mais_novo_cancelado(spark):
    cad = [
        cadastro(A, "ATIVO", "2000-01-01", "PETRO"),
        cadastro(A, "CANCELADA", "2010-01-01", "--"),
        cadastro(B, "ATIVO", "2005-01-01", "--"),  # "--" no nome comercial vira nulo
        cadastro(B, "ATIVO", "2001-01-01", "ANTIGO", _versao=V1),  # republicação antiga do cadastro
    ]
    r = companhias(spark, cad, [geral(A, "Petróleo")], [valor_mobiliario(A, "PETR4")])

    assert len(r) == 2
    assert r[A]["situacao"] == "ATIVO"
    assert r[A]["nome_comercial"] == "PETRO"
    assert r[A]["descricao_atividade"] == "Petróleo"
    assert r[B]["nome_comercial"] is None
    assert r[B]["dt_registro"] == dt.date(2005, 1, 1)


def test_tickers_ativos_do_fca_mais_recente(spark):
    cad = [
        cadastro(A, "ATIVO", "2000-01-01"),
        cadastro(B, "CANCELADA", "2000-01-01"),
        cadastro(C, "ATIVO", "2000-01-01"),
    ]
    vm = [
        valor_mobiliario(A, "AAAA3", ref="2025-01-01"),  # FCA antigo: não vale
        valor_mobiliario(A, " aaaa4 ", versao="1"),
        valor_mobiliario(A, "AAAA11", versao="2", Valor_Mobiliario="Units"),
        valor_mobiliario(A, "AAAA5", versao="2", Data_Fim_Negociacao="2025-06-30"),  # deixou de negociar
        valor_mobiliario(A, "AAAA6", versao="2", Mercado="Balcão Organizado"),
        valor_mobiliario(A, "AAAA34", versao="2", Valor_Mobiliario="Debêntures"),
        valor_mobiliario(A, "AAAA3", versao="2"),
        valor_mobiliario(A, "AAAA", versao="2"),  # fora do padrão de ticker
        valor_mobiliario(B, "BBBB3"),
    ]
    r = companhias(spark, cad, [geral("99.999.999/0001-99", "outra")], vm)

    assert r[A]["tickers"] == ["AAAA11", "AAAA3"]  # só a versão 2 do documento mais recente
    assert r[A]["segmento_listagem"] == "Novo Mercado"
    assert r[A]["listada_b3"]
    assert r[B]["tickers"] == ["BBBB3"]  # cancelada mantém os tickers (liga cotações antigas)
    assert not r[B]["listada_b3"]
    assert r[C]["tickers"] == []
    assert not r[C]["listada_b3"]

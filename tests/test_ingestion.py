"""Testes das funções puras dos coletores (não acessam internet nem o Databricks)."""

import gzip
import io

import pandas as pd

from lakehouse_stocks_cvm.ingestion.cvm import gzip_stream, parse_years, table_name, version_stamp
from lakehouse_stocks_cvm.ingestion.tickers import parse_valor_mobiliario
from lakehouse_stocks_cvm.ingestion.volume import landing_volume_path
from lakehouse_stocks_cvm.ingestion.yfinance_prices import to_records


def test_table_name():
    assert table_name("dfp", "dfp_cia_aberta_BPA_con_2025.csv", 2025) == "bpa_con"
    assert table_name("dfp", "dfp_cia_aberta_2025.csv", 2025) == "documento"
    assert table_name("fca", "fca_cia_aberta_valor_mobiliario_2026.csv", 2026) == "valor_mobiliario"
    assert table_name("itr", "itr_cia_aberta_DRE_ind_2024.csv", 2024) == "dre_ind"
    assert table_name("fre", "outro arquivo.csv", 2024) == "outro_arquivo"


def test_version_stamp():
    assert version_stamp("Sun, 29 Nov 2026 10:21:38 GMT") == "20261129T102138Z"


def test_parse_years():
    assert parse_years("2023-2025") == [2023, 2024, 2025]
    assert parse_years("2025, 2021") == [2021, 2025]
    assert len(parse_years(None)) == 2


def test_landing_volume_path():
    assert landing_volume_path("dev", "cvm") == "/Volumes/dev/landing/cvm"
    assert landing_volume_path("prod", "yfinance") == "/Volumes/prod/landing/yfinance"


def _vm(cnpj, ref, versao, codigo, tipo="Ações Ordinárias", mercado="Bolsa", fim=""):
    return {
        "CNPJ_Companhia": cnpj,
        "Data_Referencia": ref,
        "Versao": versao,
        "Nome_Empresarial": "EMPRESA",
        "Valor_Mobiliario": tipo,
        "Codigo_Negociacao": codigo,
        "Mercado": mercado,
        "Data_Fim_Negociacao": fim,
    }


def test_parse_valor_mobiliario_filters_and_uses_latest_document():
    rows = [
        _vm("1", "2025-01-01", "1", "OLDX3"),  # documento antigo: ignorado
        _vm("1", "2026-01-01", "2", "PETR4", tipo="Ações Preferenciais"),
        _vm("1", "2026-01-01", "2", "ALUP11", tipo="Units"),
        _vm("1", "2026-01-01", "2", "DEBX11", tipo="Debêntures"),  # não é ação
        _vm("1", "2026-01-01", "2", "VALE3", mercado="Balcão Organizado"),  # fora da bolsa
        _vm("1", "2026-01-01", "2", "SAIU3", fim="2026-05-01"),  # deslistado
        _vm("1", "2026-01-01", "2", "1545-8"),  # código inválido
    ]
    assert [t.ticker for t in parse_valor_mobiliario(rows)] == ["ALUP11", "PETR4"]


def test_to_records_long_format():
    idx = pd.DatetimeIndex(["2026-12-01", "2026-12-02"], name="Date")
    cols = pd.MultiIndex.from_product(
        [["Close", "Adj Close", "Volume"], ["PETR4.SA", "VALE3.SA"]], names=["Price", "Ticker"]
    )
    df = pd.DataFrame(
        [[10.0, float("nan"), 9.5, float("nan"), 100, float("nan")], [11.0, 60.0, 10.5, 59.0, 200, 300]],
        index=idx,
        columns=cols,
    )
    recs = to_records(df, "1d", "2026-12-02T00:00:00+00:00")
    assert len(recs) == 3  # VALE3 sem cotação em 01/12 é descartada
    petr = next(r for r in recs if r["ticker"] == "PETR4" and r["date"] == "2026-12-02")
    assert petr["close"] == 11.0 and petr["adj_close"] == 10.5 and petr["volume"] == 200
    assert petr["yf_symbol"] == "PETR4.SA" and petr["open"] is None


def test_gzip_stream_roundtrip_and_deterministic():
    data = b"CNPJ;NOME\r\n00.000.000/0001-91;BCO BRASIL S.A.\r\n" * 1000
    a = gzip_stream(io.BytesIO(data)).getvalue()
    b = gzip_stream(io.BytesIO(data)).getvalue()
    assert gzip.decompress(a) == data
    assert a == b  # mesmo conteúdo -> mesmos bytes
    assert len(a) < len(data) / 10


def test_pipeline_name_matches_bundle():
    from pathlib import Path

    from lakehouse_stocks_cvm.pipeline_run import pipeline_name

    yml = (Path(__file__).parents[1] / "resources" / "lakehouse_etl.pipeline.yml").read_text(encoding="utf-8")
    assert "name: lakehouse_etl_${bundle.target}" in yml
    assert pipeline_name("dev") == "lakehouse_etl_dev"


def test_parse_quality_keeps_latest_measure_of_this_update():
    from lakehouse_stocks_cvm.pipeline_run import Expectation, parse_quality

    def ev(update, exps):
        return {"origin": {"update_id": update}, "details": {"flow_progress": {"data_quality": {"expectations": exps}}}}

    def exp(name, passed, failed):
        return {"dataset": "dev.gold.t", "name": name, "passed_records": passed, "failed_records": failed}

    events = [  # do mais novo para o mais antigo, como a API devolve
        ev("u2", [exp("regra_a", 90, 10)]),
        {"origin": {"update_id": "u2"}, "details": {"flow_progress": {"status": "RUNNING"}}},
        ev("u2", [exp("regra_a", 1, 1), exp("regra_b", 5, 0)]),
        ev("u1", [exp("regra_c", 1, 99)]),  # outra atualização: ignorada
    ]
    assert parse_quality(events, "u2") == [
        Expectation("dev.gold.t", "regra_a", 90, 10),
        Expectation("dev.gold.t", "regra_b", 5, 0),
    ]


def test_recusada_por_fila_so_reconhece_o_limite_de_pipelines_desta_atualizacao():
    from lakehouse_stocks_cvm.pipeline_run import recusada_por_fila

    quota = {
        "origin": {"update_id": "u2"},
        "error": {"exceptions": [{"message": "[DLT ERROR CODE: QUOTA_EXCEEDED_EXCEPTION] Cannot start update"}]},
    }
    outro_erro = {"origin": {"update_id": "u2"}, "error": {"exceptions": [{"message": "AnalysisException: x"}]}}
    assert recusada_por_fila([quota], "u2")
    assert not recusada_por_fila([quota], "u1")  # o erro é de outra atualização
    assert not recusada_por_fila([outro_erro, {"origin": {"update_id": "u2"}}], "u2")

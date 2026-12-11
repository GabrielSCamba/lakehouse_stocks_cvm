"""Testes das regras de verificação pós-atualização (sem Databricks)."""

from datetime import date, datetime

from lakehouse_stocks_cvm.pipeline_run import Expectation
from lakehouse_stocks_cvm.verificacao import (
    BRASILIA,
    degradacoes,
    dias_para_vencer,
    dias_uteis_depois,
    qualidade_anterior,
    trimestre_esperado,
)


def test_dias_uteis_depois_ignora_fim_de_semana():
    sexta, segunda = date(2026, 12, 4), date(2026, 12, 7)
    assert dias_uteis_depois(sexta, sexta) == 0
    assert dias_uteis_depois(sexta, date(2026, 12, 6)) == 0  # domingo
    assert dias_uteis_depois(sexta, segunda) == 1
    assert dias_uteis_depois(sexta, date(2026, 12, 10)) == 4


def test_trimestre_esperado_respeita_prazos_da_cvm():
    # 3º tri (30/09): prazo do ITR 14/11 + 15 dias de folga = 29/11
    assert trimestre_esperado(date(2026, 11, 28)) == date(2026, 6, 30)
    assert trimestre_esperado(date(2026, 11, 29)) == date(2026, 9, 30)
    # 4º tri (31/12) é o DFP: 90 dias de prazo + 15 de folga = 15/04
    assert trimestre_esperado(date(2027, 4, 14)) == date(2026, 9, 30)
    assert trimestre_esperado(date(2027, 4, 15)) == date(2026, 12, 31)


def _exp(name, passed, failed):
    return Expectation("dev.gold.t", name, passed, failed)


def test_degradacoes_so_alerta_piora_relevante():
    anterior = {
        ("dev.gold.t", "dobrou"): _exp("dobrou", 9900, 100),  # 1%
        ("dev.gold.t", "estavel"): _exp("estavel", 9900, 100),
        ("dev.gold.t", "pouca"): _exp("pouca", 9999, 1),
    }
    atual = [
        _exp("dobrou", 9700, 300),  # 3%: alerta
        _exp("estavel", 9850, 150),  # 1,5%: menos que o dobro
        _exp("pouca", 9990, 10),  # menos de 50 linhas
        _exp("nova", 0, 5000),  # sem medição anterior: não compara
    ]
    alertas = degradacoes(atual, anterior)
    assert len(alertas) == 1 and "dobrou" in alertas[0]


def test_qualidade_anterior_usa_a_atualizacao_mais_recente():
    def ev(update, name, failed):
        exps = [{"dataset": "dev.gold.t", "name": name, "passed_records": 100, "failed_records": failed}]
        return {"origin": {"update_id": update}, "details": {"flow_progress": {"data_quality": {"expectations": exps}}}}

    events = [ev("atual", "r", 50), ev("u2", "r", 7), ev("u1", "r", 3)]  # do mais novo ao mais antigo
    assert qualidade_anterior(events, "atual") == {("dev.gold.t", "r"): _exp("r", 100, 7)}


def test_dias_para_vencer_usa_o_token_do_github_mais_novo():
    ms = lambda d: int(datetime(d.year, d.month, d.day, 12, tzinfo=BRASILIA).timestamp() * 1000)
    tokens = [
        ("github-actions lakehouse", ms(date(2027, 1, 1))),
        ("github-actions renovado", ms(date(2027, 3, 10))),
        ("notebook pessoal", ms(date(2026, 12, 20))),
        ("github-actions sem validade", 0),
    ]
    assert dias_para_vencer(tokens, date(2027, 3, 1)) == 9
    assert dias_para_vencer([("outro", ms(date(2027, 1, 1)))], date(2026, 12, 1)) is None

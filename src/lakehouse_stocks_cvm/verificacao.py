"""Verificações depois de cada atualização do lakehouse: pega o que não dá erro, mas está errado.

Roda no GitHub Actions logo depois do pipeline (e à mão: uv run check-lakehouse [--target prod]).
Sai com erro, e o GitHub manda e-mail, quando:
  - atraso:      a cotação mais recente tem mais de 3 dias úteis, ou falta o último trimestre que já
                 deveria ter sido divulgado (fim do trimestre + prazo legal + 15 dias de folga);
  - parcial:     o penúltimo pregão tem menos de 90% dos tickers de um dia normal. O último pregão só
                 gera aviso: na coleta das 19:30 o Yahoo ainda não tem todos os tickers do dia, e a
                 coleta seguinte (que busca 7 dias) completa;
  - degradação:  uma regra de qualidade (expectation) passou a ser violada por uma fatia bem maior das
                 linhas do que na atualização anterior (mais que o dobro e +0,5 ponto percentual);
  - token:       o token do Databricks usado pelo GitHub (comentário "github-actions...") vence em
                 15 dias ou menos.
As consultas usam um SQL warehouse: o de LAKEHOUSE_WAREHOUSE_ID ou o primeiro do workspace.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.sql import StatementState

from .ingestion.volume import TARGET_CATALOGS, setup_logging
from .pipeline_run import Expectation, find_pipeline_id, parse_quality, pipeline_name

log = logging.getLogger("check_lakehouse")

BRASILIA = timezone(timedelta(hours=-3))  # sem horário de verão desde 2019
MAX_DIAS_UTEIS_SEM_COTACAO = 3
MIN_FRACAO_TICKERS = 0.9
FOLGA_DIVULGACAO_DIAS = 15
DIAS_AVISO_TOKEN = 15
PREFIXO_TOKEN = "github-actions"


@dataclass(frozen=True)
class Resultado:
    verificacao: str
    ok: bool
    mensagem: str
    so_aviso: bool = False  # falhou, mas não deve derrubar o workflow


# --- regras (funções puras, testadas em tests/) ---------------------------------------------


def dias_uteis_depois(ultima: date, hoje: date) -> int:
    """Dias de segunda a sexta em (ultima, hoje]. Feriados não são descontados (a folga cobre)."""
    dias = 0
    d = ultima + timedelta(days=1)
    while d <= hoje:
        if d.weekday() < 5:
            dias += 1
        d += timedelta(days=1)
    return dias


def _fim_do_trimestre(ano: int, trimestre: int) -> date:
    mes = 3 * trimestre
    return date(ano, 12, 31) if mes == 12 else date(ano, mes + 1, 1) - timedelta(days=1)


def trimestre_esperado(hoje: date) -> date:
    """Último fim de trimestre cujo prazo de entrega à CVM (ITR 45 dias, DFP 90) + folga já passou."""
    ano, trimestre = hoje.year, (hoje.month - 1) // 3 + 1
    while True:
        fim = _fim_do_trimestre(ano, trimestre)
        prazo = 90 if trimestre == 4 else 45
        if fim + timedelta(days=prazo + FOLGA_DIVULGACAO_DIAS) <= hoje:
            return fim
        ano, trimestre = (ano - 1, 4) if trimestre == 1 else (ano, trimestre - 1)


def qualidade_anterior(events: list[dict], update_id: str) -> dict[tuple[str, str], Expectation]:
    """Medição mais recente de cada regra em outras atualizações (os eventos vêm do mais novo ao mais antigo)."""
    ordem: list[str] = []  # outras atualizações, da mais recente para a mais antiga
    for e in events:
        u = e.get("origin", {}).get("update_id")
        if u and u != update_id and u not in ordem:
            ordem.append(u)
    anterior: dict[tuple[str, str], Expectation] = {}
    for u in ordem:
        for exp in parse_quality(events, u):
            anterior.setdefault((exp.dataset, exp.name), exp)
    return anterior


def degradacoes(atual: Iterable[Expectation], anterior: dict[tuple[str, str], Expectation]) -> list[str]:
    """Regras cuja fatia de linhas violadas mais que dobrou (e subiu ao menos 0,5 p.p., com 50+ linhas)."""
    alertas = []
    for exp in atual:
        antes = anterior.get((exp.dataset, exp.name))
        total = exp.passed + exp.failed
        if not antes or not total or exp.failed < 50:
            continue
        total_antes = antes.passed + antes.failed
        taxa, taxa_antes = exp.failed / total, (antes.failed / total_antes if total_antes else 0.0)
        if taxa > 2 * taxa_antes and taxa - taxa_antes > 0.005:
            alertas.append(
                f"{exp.dataset} / {exp.name}: {taxa:.2%} das linhas violam (antes {taxa_antes:.2%}; "
                f"{exp.failed} de {total})"
            )
    return alertas


def dias_para_vencer(tokens: Iterable[tuple[str | None, int | None]], hoje: date) -> int | None:
    """Dias até vencer o token do GitHub mais novo (comentário 'github-actions...'); None se não houver."""
    vencimentos = [
        datetime.fromtimestamp(expira / 1000, tz=BRASILIA).date()
        for comentario, expira in tokens
        if (comentario or "").startswith(PREFIXO_TOKEN) and expira and expira > 0
    ]
    return (max(vencimentos) - hoje).days if vencimentos else None


# --- consultas -----------------------------------------------------------------------------


class Sql:
    def __init__(self, w: WorkspaceClient, warehouse_id: str | None = None) -> None:
        self.w = w
        self.warehouse_id = warehouse_id or self._primeiro_warehouse()

    def _primeiro_warehouse(self) -> str:
        warehouses = list(self.w.warehouses.list())
        if not warehouses:
            raise SystemExit("Nenhum SQL warehouse no workspace (ou defina LAKEHOUSE_WAREHOUSE_ID).")
        return warehouses[0].id

    def linhas(self, statement: str) -> list[list[str | None]]:
        r = self.w.statement_execution.execute_statement(
            statement=statement, warehouse_id=self.warehouse_id, wait_timeout="50s"
        )
        while r.status.state in (StatementState.PENDING, StatementState.RUNNING):  # warehouse ligando
            time.sleep(5)
            r = self.w.statement_execution.get_statement(r.statement_id)
        if r.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(f"consulta falhou: {r.status.error.message if r.status.error else r.status.state}")
        return (r.result.data_array if r.result else None) or []


def verificar_cotacoes(sql: Sql, catalogo: str, hoje: date) -> list[Resultado]:
    rows = sql.linhas(
        f"SELECT data, count(*) FROM {catalogo}.silver.cotacoes_diarias "
        f"WHERE data >= date_sub(current_date(), 40) GROUP BY data ORDER BY data DESC"
    )
    if not rows:
        return [Resultado("cotações: atraso", False, "nenhuma cotação nos últimos 40 dias")]
    por_dia = [(date.fromisoformat(d), int(n)) for d, n in rows]
    ultima = por_dia[0][0]
    atraso = dias_uteis_depois(ultima, hoje)
    resultados = [
        Resultado(
            "cotações: atraso",
            atraso <= MAX_DIAS_UTEIS_SEM_COTACAO,
            f"última cotação em {ultima:%d/%m/%Y} ({atraso} dia(s) útil(eis) atrás; limite {MAX_DIAS_UTEIS_SEM_COTACAO})",
        )
    ]
    if len(por_dia) < 4:
        return resultados
    normal = sorted(n for _, n in por_dia[2:12])[len(por_dia[2:12]) // 2]  # mediana dos dias anteriores
    for (dia, n), nome, aviso in ((por_dia[1], "penúltimo pregão", False), (por_dia[0], "último pregão", True)):
        fracao = n / normal if normal else 1.0
        resultados.append(
            Resultado(
                f"cotações: {nome} completo",
                fracao >= MIN_FRACAO_TICKERS,
                f"{dia:%d/%m/%Y}: {n} tickers ({fracao:.0%} de um dia normal, {normal})",
                so_aviso=aviso,
            )
        )
    return resultados


def verificar_cvm(sql: Sql, catalogo: str, hoje: date) -> list[Resultado]:
    rows = sql.linhas(f"SELECT max(dt_fim_trimestre) FROM {catalogo}.gold.indicadores_empresa")
    ultimo = date.fromisoformat(rows[0][0]) if rows and rows[0][0] else None
    esperado = trimestre_esperado(hoje)
    ok = ultimo is not None and ultimo >= esperado
    return [
        Resultado(
            "CVM: último trimestre",
            ok,
            f"mais recente: {ultimo:%d/%m/%Y}; esperado desde já: {esperado:%d/%m/%Y}"
            if ultimo
            else "nenhum trimestre",
        )
    ]


def verificar_qualidade(w: WorkspaceClient, pipeline_id: str, max_paginas: int = 8) -> list[Resultado]:
    updates = w.pipelines.list_updates(pipeline_id, max_results=1).updates or []
    if not updates:
        return [Resultado("qualidade: degradação", True, "nenhuma atualização do pipeline")]
    update_id = updates[0].update_id
    events: list[dict] = []
    query: dict = {"max_results": 250}
    for _ in range(max_paginas):
        page = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/events", query=query)
        events.extend(page.get("events", []))
        if not page.get("next_page_token"):
            break
        query = {"page_token": page["next_page_token"]}
    atual = parse_quality(events, update_id)
    if not atual:
        return [Resultado("qualidade: degradação", True, "última atualização sem tabelas recalculadas")]
    alertas = degradacoes(atual, qualidade_anterior(events, update_id))
    if not alertas:
        return [Resultado("qualidade: degradação", True, f"{len(atual)} regras sem piora em relação à anterior")]
    return [Resultado("qualidade: degradação", False, a) for a in alertas]


def verificar_token(w: WorkspaceClient, hoje: date) -> list[Resultado]:
    try:
        tokens = [(t.comment, t.expiry_time) for t in w.tokens.list()]
    except DatabricksError as exc:  # service principal sem PAT, sem permissão etc.: não bloqueia
        return [Resultado("token: vencimento", True, f"não verificado ({exc.__class__.__name__})", so_aviso=True)]
    dias = dias_para_vencer(tokens, hoje)
    if dias is None:
        return [Resultado("token: vencimento", True, f"nenhum token com comentário '{PREFIXO_TOKEN}...'")]
    renovar = (
        "renove: databricks tokens create --lifetime-seconds 7776000 --comment github-actions -o json "
        "| ConvertFrom-Json | % token_value | gh secret set DATABRICKS_TOKEN"
    )
    return [
        Resultado(
            "token: vencimento",
            dias > DIAS_AVISO_TOKEN,
            f"token do GitHub vence em {dias} dia(s)" + ("" if dias > DIAS_AVISO_TOKEN else f"; {renovar}"),
        )
    ]


# --- saída ---------------------------------------------------------------------------------


def relatar(resultados: list[Resultado]) -> int:
    """Escreve os resultados (e anotações do GitHub Actions) e devolve quantos derrubam o workflow."""
    no_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    erros = 0
    for r in resultados:
        if r.ok:
            log.info("ok      %-32s %s", r.verificacao, r.mensagem)
            continue
        nivel = "warning" if r.so_aviso else "error"
        erros += not r.so_aviso
        log.log(logging.WARNING if r.so_aviso else logging.ERROR, "%-7s %-32s %s", nivel, r.verificacao, r.mensagem)
        if no_actions:
            print(f"::{nivel} title={r.verificacao}::{r.mensagem}")
    return erros


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--target",
        choices=list(TARGET_CATALOGS),
        default=os.environ.get("LAKEHOUSE_TARGET", "dev"),
        help="Ambiente verificado (padrão: dev).",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)

    w = WorkspaceClient()
    catalogo = TARGET_CATALOGS[args.target]
    hoje = datetime.now(BRASILIA).date()
    sql = Sql(w, os.environ.get("LAKEHOUSE_WAREHOUSE_ID"))

    resultados = (
        verificar_cotacoes(sql, catalogo, hoje)
        + verificar_cvm(sql, catalogo, hoje)
        + verificar_qualidade(w, find_pipeline_id(w, pipeline_name(args.target)))
        + verificar_token(w, hoje)
    )
    erros = relatar(resultados)
    if erros:
        raise SystemExit(f"{erros} verificação(ões) falharam")
    log.info("todas as verificações passaram")


if __name__ == "__main__":
    main()

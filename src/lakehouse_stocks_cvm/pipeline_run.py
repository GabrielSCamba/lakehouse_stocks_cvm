"""Dispara uma atualização do pipeline lakehouse_etl e espera terminar.

Usado pelo GitHub Actions depois das coletas, e também à mão:
  uv run run-pipeline                 # dev
  uv run run-pipeline --target prod
  uv run run-pipeline --full-refresh  # reprocessa tudo do zero (cuidado: refaz a bronze inteira)

Encontra o pipeline pelo nome que o bundle dá a ele (resources/lakehouse_etl.pipeline.yml:
lakehouse_etl_<target>), e não pelo estado de deploy do bundle: assim funciona com qualquer usuário
ou service principal que tenha permissão no pipeline. Sai com erro se a atualização falhar.

Na Free Edition só um pipeline roda por vez no workspace: se o do outro ambiente estiver rodando, a
atualização é recusada (QUOTA_EXCEEDED). Nesse caso o comando espera e tenta de novo, a cada minuto, por até
60 minutos (ex.: o deploy no dev coincide com a atualização agendada do prod).

No fim, mostra o resultado das expectations (regras de qualidade de dados) de cada tabela, lido do
log de eventos do pipeline. Regras violadas viram avisos; no GitHub Actions, também anotações
(::warning::) que aparecem no resumo da execução.
"""

from __future__ import annotations

import argparse
import logging
import os
import time
from dataclasses import dataclass

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError
from databricks.sdk.service.pipelines import UpdateInfoState

from .ingestion.volume import TARGET_CATALOGS, setup_logging

log = logging.getLogger("run_pipeline")

PIPELINE_PREFIX = "lakehouse_etl"
FINAL_STATES = {UpdateInfoState.COMPLETED, UpdateInfoState.FAILED, UpdateInfoState.CANCELED}
FILA_OCUPADA = "QUOTA_EXCEEDED"  # código do erro quando o limite de pipelines rodando ao mesmo tempo é atingido
ESPERA_FILA_SEGUNDOS = 60
ESPERA_FILA_MAXIMA_MINUTOS = 60


def pipeline_name(target: str) -> str:
    return f"{PIPELINE_PREFIX}_{target}"


def find_pipeline_id(w: WorkspaceClient, name: str) -> str:
    matches = [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{name}'") if p.name == name]
    if not matches:
        raise SystemExit(f"Pipeline não encontrado: {name}. Faça o deploy: databricks bundle deploy --target <alvo>")
    if len(matches) > 1:
        raise SystemExit(f"Mais de um pipeline chamado {name}: {[p.pipeline_id for p in matches]}")
    return matches[0].pipeline_id


def run(
    w: WorkspaceClient, pipeline_id: str, full_refresh: bool = False, poll_seconds: int = 20
) -> tuple[UpdateInfoState, str]:
    update_id = w.pipelines.start_update(pipeline_id, full_refresh=full_refresh).update_id
    host = w.config.host.rstrip("/")
    log.info("atualização iniciada: %s/#joblist/pipelines/%s/updates/%s", host, pipeline_id, update_id)
    last = None
    while True:
        state = w.pipelines.get_update(pipeline_id, update_id).update.state
        if state != last:
            log.info("estado: %s", state.value if state else "?")
            last = state
        if state in FINAL_STATES:
            return state, update_id
        time.sleep(poll_seconds)


def recusada_por_fila(events: list[dict], update_id: str) -> bool:
    """A atualização falhou porque outro pipeline estava rodando (limite de pipelines ativos)?"""
    for event in events:
        if event.get("origin", {}).get("update_id") != update_id:
            continue
        for exc in (event.get("error") or {}).get("exceptions") or []:
            if FILA_OCUPADA in str(exc.get("message", "")):
                return True
    return False


def run_quando_livre(
    w: WorkspaceClient, pipeline_id: str, full_refresh: bool = False, espera_segundos: int = ESPERA_FILA_SEGUNDOS
) -> tuple[UpdateInfoState, str]:
    """Como run(), mas se a atualização for recusada por outro pipeline estar rodando, espera e tenta de novo."""
    limite = time.monotonic() + ESPERA_FILA_MAXIMA_MINUTOS * 60
    while True:
        state, update_id = run(w, pipeline_id, full_refresh=full_refresh)
        if state != UpdateInfoState.FAILED or time.monotonic() > limite:
            return state, update_id
        if not recusada_por_fila(fetch_events(w, pipeline_id, update_id, max_pages=1), update_id):
            return state, update_id
        log.info("outro pipeline está rodando (limite de 1 por vez): nova tentativa em %d s", espera_segundos)
        time.sleep(espera_segundos)


@dataclass(frozen=True)
class Expectation:
    dataset: str
    name: str
    passed: int
    failed: int


def parse_quality(events: list[dict], update_id: str) -> list[Expectation]:
    """Extrai das mensagens flow_progress do log de eventos o resultado de cada expectation.

    Fica com a última medição de cada (tabela, regra) nesta atualização; os eventos vêm do mais
    novo para o mais antigo.
    """
    found: dict[tuple[str, str], Expectation] = {}
    for event in events:
        if event.get("origin", {}).get("update_id") != update_id:
            continue
        dq = (event.get("details") or {}).get("flow_progress", {}).get("data_quality") or {}
        for exp in dq.get("expectations") or []:
            key = (exp.get("dataset", ""), exp.get("name", ""))
            found.setdefault(
                key, Expectation(key[0], key[1], int(exp.get("passed_records", 0)), int(exp.get("failed_records", 0)))
            )
    return sorted(found.values(), key=lambda e: (e.dataset, e.name))


def fetch_events(w: WorkspaceClient, pipeline_id: str, update_id: str, max_pages: int = 20) -> list[dict]:
    """Eventos desta atualização. A API devolve do mais novo para o mais antigo: para ao passar dela."""
    events: list[dict] = []
    query: dict = {"max_results": 250}
    for _ in range(max_pages):
        page = w.api_client.do("GET", f"/api/2.0/pipelines/{pipeline_id}/events", query=query)
        batch = page.get("events", [])
        events.extend(batch)
        reached_older = any(e.get("origin", {}).get("update_id") not in (None, update_id) for e in batch)
        if reached_older or not page.get("next_page_token"):
            break
        query = {"page_token": page["next_page_token"]}
    return events


def report_quality(expectations: list[Expectation]) -> int:
    """Escreve o resumo no log e devolve quantas regras tiveram violações."""
    if not expectations:
        log.info("qualidade: nenhuma tabela recalculada com expectations nesta atualização")
        return 0
    in_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    violated = 0
    log.info("qualidade dos dados (%d regras):", len(expectations))
    for e in expectations:
        total = e.passed + e.failed
        if e.failed:
            violated += 1
            pct = 100 * e.failed / total if total else 0
            log.warning("  %-40s %-28s %d de %d linhas violam (%.2f%%)", e.dataset, e.name, e.failed, total, pct)
            if in_actions:
                print(f"::warning title=Qualidade {e.dataset}::{e.name}: {e.failed} de {total} linhas ({pct:.2f}%)")
        else:
            log.info("  %-40s %-28s ok (%d linhas)", e.dataset, e.name, total)
    return violated


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument(
        "--target",
        choices=list(TARGET_CATALOGS),
        default=os.environ.get("LAKEHOUSE_TARGET", "dev"),
        help="Alvo do bundle cujo pipeline será executado (padrão: dev).",
    )
    parser.add_argument("--full-refresh", action="store_true", help="Reprocessa todas as tabelas do zero.")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    setup_logging(args.verbose)

    w = WorkspaceClient()
    name = pipeline_name(args.target)
    pipeline_id = find_pipeline_id(w, name)
    log.info("pipeline %s (%s)", name, pipeline_id)
    state, update_id = run_quando_livre(w, pipeline_id, full_refresh=args.full_refresh)
    try:
        report_quality(parse_quality(fetch_events(w, pipeline_id, update_id), update_id))
    except (
        DatabricksError,
        KeyError,
        TypeError,
        ValueError,
    ) as exc:  # o resumo é informativo: não deve mascarar o resultado do pipeline
        log.warning("não foi possível ler as métricas de qualidade: %s", exc)
    if state != UpdateInfoState.COMPLETED:
        raise SystemExit(f"Atualização do pipeline terminou como {state.value}")
    log.info("concluído")


if __name__ == "__main__":
    main()

"""Dispara uma atualização do pipeline lakehouse_etl e espera terminar.

Usado pelo GitHub Actions depois das coletas, e também à mão:
  uv run run-pipeline                 # dev
  uv run run-pipeline --target prod
  uv run run-pipeline --full-refresh  # reprocessa tudo do zero (cuidado: refaz a bronze inteira)

Encontra o pipeline pelo nome que o bundle dá a ele (resources/lakehouse_etl.pipeline.yml:
lakehouse_etl_<target>), e não pelo estado de deploy do bundle: assim funciona com qualquer usuário
ou service principal que tenha permissão no pipeline. Sai com erro se a atualização falhar.
"""

from __future__ import annotations

import argparse
import logging
import os
import time

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.pipelines import UpdateInfoState

from .ingestion.volume import TARGET_CATALOGS, setup_logging

log = logging.getLogger("run_pipeline")

PIPELINE_PREFIX = "lakehouse_etl"
FINAL_STATES = {UpdateInfoState.COMPLETED, UpdateInfoState.FAILED, UpdateInfoState.CANCELED}


def pipeline_name(target: str) -> str:
    return f"{PIPELINE_PREFIX}_{target}"


def find_pipeline_id(w: WorkspaceClient, name: str) -> str:
    matches = [p for p in w.pipelines.list_pipelines(filter=f"name LIKE '{name}'") if p.name == name]
    if not matches:
        raise SystemExit(f"Pipeline não encontrado: {name}. Faça o deploy: databricks bundle deploy --target <alvo>")
    if len(matches) > 1:
        raise SystemExit(f"Mais de um pipeline chamado {name}: {[p.pipeline_id for p in matches]}")
    return matches[0].pipeline_id


def run(w: WorkspaceClient, pipeline_id: str, full_refresh: bool = False, poll_seconds: int = 20) -> UpdateInfoState:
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
            return state
        time.sleep(poll_seconds)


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
    state = run(w, pipeline_id, full_refresh=args.full_refresh)
    if state != UpdateInfoState.COMPLETED:
        raise SystemExit(f"Atualização do pipeline terminou como {state.value}")
    log.info("concluído")


if __name__ == "__main__":
    main()

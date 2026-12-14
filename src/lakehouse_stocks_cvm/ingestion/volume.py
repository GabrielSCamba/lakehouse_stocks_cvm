"""Acesso aos Volumes de landing no Unity Catalog, a partir de fora do Databricks.

Os coletores rodam na máquina local ou no GitHub Actions (a Free Edition bloqueia acesso
à internet a partir do Databricks). Eles baixam os dados e enviam os arquivos para cá
pela Files API, usando o Databricks SDK.

Convenção de nomes (ver databricks.yml): catálogo = ambiente, schema = camada, objeto = fonte.
Cada fonte tem seu Volume na camada landing:  /Volumes/<dev|prod>/landing/<cvm|yfinance>/

Autenticação: a mesma do Databricks CLI/SDK (perfil padrão do ~/.databrickscfg,
DATABRICKS_CONFIG_PROFILE, ou DATABRICKS_HOST + DATABRICKS_TOKEN no GitHub Actions).
"""

from __future__ import annotations

import argparse
import logging
import os
from typing import BinaryIO

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound

log = logging.getLogger(__name__)

LANDING_SCHEMA = "landing"  # resources/landing.schema.yml
TARGET_CATALOGS = {"dev": "dev", "prod": "prod"}  # variável catalog de cada target no databricks.yml


def landing_volume_path(catalog: str, source: str) -> str:
    """/Volumes/<catálogo>/landing/<fonte> (ex.: /Volumes/dev/landing/cvm)."""
    return f"/Volumes/{catalog}/{LANDING_SCHEMA}/{source}"


class Volume:
    """Envio de arquivos para um diretório base dentro de um Volume."""

    def __init__(self, w: WorkspaceClient, base_path: str):
        self.w = w
        self.base_path = base_path.rstrip("/")

    def path(self, relative: str) -> str:
        return f"{self.base_path}/{relative.lstrip('/')}"

    def exists(self, relative: str) -> bool:
        try:
            self.w.files.get_metadata(self.path(relative))
            return True
        except NotFound:
            return False

    def upload(self, relative: str, contents: BinaryIO, overwrite: bool = True) -> str:
        full = self.path(relative)
        self.w.files.upload(full, contents, overwrite=overwrite)
        log.info("enviado: %s", full)
        return full

    def check_reachable(self) -> None:
        """Falha cedo, com mensagem clara, se o Volume ainda não foi criado (bundle deploy)."""
        try:
            self.w.files.get_directory_metadata(self.base_path)
        except NotFound:
            raise SystemExit(
                f"Volume não encontrado: {self.base_path}\nCrie-o com: databricks bundle deploy --target <dev|prod>"
            ) from None


def add_volume_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--target",
        choices=list(TARGET_CATALOGS),
        # Sempre prod, mesmo com LAKEHOUSE_TARGET=dev: o dev lê a landing do prod (landing_catalog no
        # databricks.yml), então coletar no dev não alimentaria nenhum pipeline.
        default="prod",
        help="Ambiente que recebe os arquivos; define o catálogo (padrão: prod, a landing usada por dev e prod).",
    )
    parser.add_argument(
        "--catalog",
        default=os.environ.get("LAKEHOUSE_CATALOG"),
        help="Catálogo explícito (sobrepõe --target).",
    )
    parser.add_argument(
        "--volume-path",
        default=os.environ.get("LAKEHOUSE_VOLUME_PATH"),
        help="Caminho explícito do Volume (sobrepõe --target/--catalog). Ex.: /Volumes/dev/landing/cvm",
    )


def volume_from_args(args: argparse.Namespace, source: str) -> Volume:
    """Volume de landing da fonte (cvm, yfinance) no ambiente escolhido."""
    catalog = args.catalog or TARGET_CATALOGS[args.target]
    volume = Volume(WorkspaceClient(), args.volume_path or landing_volume_path(catalog, source))
    volume.check_reachable()
    return volume


def setup_logging(verbose: bool = False) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    # O yfinance loga um ERROR por ticker sem dados; o coletor já resume isso numa linha só.
    # Com --verbose os logs dele voltam a aparecer.
    logging.getLogger("yfinance").setLevel(logging.DEBUG if verbose else logging.CRITICAL)
    # O SDK loga o perfil/autenticação usados em INFO; útil só em --verbose.
    logging.getLogger("databricks.sdk").setLevel(logging.DEBUG if verbose else logging.WARNING)

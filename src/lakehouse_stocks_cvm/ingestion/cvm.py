"""Coletor de dados abertos da CVM (companhias abertas) -> Volume de landing.

Conjuntos:
  cad  Cadastro de companhias abertas (CSV único, foto do dia)
  dfp  Demonstrações Financeiras Padronizadas (ZIP anual, desde 2010)
  itr  Informações Trimestrais (ZIP anual, desde 2011)
  fca  Formulário Cadastral (ZIP anual; inclui valores mobiliários/tickers)
  fre  Formulário de Referência (ZIP anual; acionistas, capital, dividendos...)

Os ZIPs são extraídos aqui e cada CSV vai para uma pasta por tabela no Volume da fonte
(/Volumes/<dev|prod>/landing/cvm), pronta para o Auto Loader:

  <conjunto>/<tabela>/ano=<ano>/<arquivo>__v<versão>.csv.gz

<versão> é o Last-Modified do arquivo na CVM. Como a CVM republica o arquivo do ano inteiro
toda semana, cada republicação vira um novo arquivo (o pipeline deduplica na silver).
Um marcador em _manifest/ registra o que já foi enviado; reexecutar não duplica nada.

Os CSVs ficam como a CVM publica (separador ';', codificação latin-1/ISO-8859-1), mas compactados
em gzip: o gargalo é o upload da conexão local, e os CSVs da CVM encolhem ~30x (o DFP de um ano
cai de ~290 MB para ~8 MB). O Spark/Auto Loader lê .csv.gz diretamente. Os envios são paralelos.

Uso:
  uv run ingest-cvm                         # cad + dfp/itr/fca/fre do ano anterior e do atual
  uv run ingest-cvm --datasets dfp itr --years 2010-2026     # carga histórica
  uv run ingest-cvm --target prod
"""

from __future__ import annotations

import argparse
import gzip
import io
import json
import logging
import re
import shutil
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, date, datetime
from email.utils import parsedate_to_datetime
from typing import BinaryIO

import requests

from .volume import Volume, add_volume_args, setup_logging, volume_from_args

log = logging.getLogger("ingest_cvm")

BASE_URL = "https://dados.cvm.gov.br/dados/CIA_ABERTA"
CAD_URL = f"{BASE_URL}/CAD/DADOS/cad_cia_aberta.csv"
HTTP_TIMEOUT = 120
USER_AGENT = "lakehouse-stocks-cvm/0.1 (coletor de dados abertos)"
DEFAULT_WORKERS = 4  # envios simultâneos ao Volume


@dataclass(frozen=True)
class Dataset:
    code: str
    first_year: int

    def zip_name(self, year: int) -> str:
        return f"{self.code}_cia_aberta_{year}.zip"

    def url(self, year: int) -> str:
        return f"{BASE_URL}/DOC/{self.code.upper()}/DADOS/{self.zip_name(year)}"


ANNUAL_DATASETS = {
    "dfp": Dataset("dfp", 2010),
    "itr": Dataset("itr", 2011),
    "fca": Dataset("fca", 2010),
    "fre": Dataset("fre", 2010),
}
ALL_DATASETS = ["cad", *ANNUAL_DATASETS]


def table_name(dataset: str, member: str, year: int) -> str:
    """Nome da tabela a partir do nome do CSV dentro do ZIP.

    dfp_cia_aberta_BPA_con_2025.csv -> bpa_con
    fca_cia_aberta_valor_mobiliario_2026.csv -> valor_mobiliario
    dfp_cia_aberta_2025.csv -> documento   (índice de documentos entregues)
    """
    stem = member.rsplit("/", 1)[-1].lower().removesuffix(".csv")
    m = re.fullmatch(rf"{dataset}_cia_aberta_?(.*?)_?{year}", stem)
    if not m:
        return re.sub(r"[^a-z0-9_]", "_", stem)
    return m.group(1) or "documento"


def version_stamp(last_modified: str | None) -> str:
    """'Sun, 29 Nov 2026 10:21:38 GMT' -> '20261129T102138Z'. Sem cabeçalho, usa o horário atual."""
    dt = parsedate_to_datetime(last_modified) if last_modified else datetime.now(UTC)
    return dt.astimezone(UTC).strftime("%Y%m%dT%H%M%SZ")


def gzip_stream(src: BinaryIO) -> io.BytesIO:
    """Compacta um arquivo em gzip, em blocos (sem carregar o original inteiro na memória).

    mtime=0 deixa a saída determinística: o mesmo CSV gera sempre os mesmos bytes.
    """
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6, mtime=0) as gz:
        shutil.copyfileobj(src, gz, length=1 << 20)
    buf.seek(0)
    return buf


def parse_years(spec: str | None) -> list[int]:
    """'2024-2026' ou '2023,2025' ou None (ano anterior + atual)."""
    if not spec:
        this_year = date.today().year
        return [this_year - 1, this_year]
    years: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if "-" in part:
            start, end = (int(x) for x in part.split("-", 1))
            years.update(range(start, end + 1))
        elif part:
            years.add(int(part))
    return sorted(years)


class CvmCollector:
    def __init__(self, volume: Volume, force: bool = False, workers: int = DEFAULT_WORKERS):
        self.volume = volume
        self.force = force
        self.workers = workers
        self.http = requests.Session()
        self.http.headers["User-Agent"] = USER_AGENT

    def _head(self, url: str) -> requests.Response | None:
        r = self.http.head(url, timeout=HTTP_TIMEOUT, allow_redirects=True)
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r

    def _already_done(self, marker: str) -> bool:
        if not self.force and self.volume.exists(marker):
            log.info("sem mudanças (já enviado): %s", marker)
            return True
        return False

    def _write_marker(self, marker: str, info: dict) -> None:
        info = {**info, "ingested_at": datetime.now(UTC).isoformat()}
        self.volume.upload(marker, io.BytesIO(json.dumps(info, ensure_ascii=False, indent=1).encode()))

    def collect_cad(self) -> None:
        head = self._head(CAD_URL)
        if head is None:
            log.error("cadastro não encontrado: %s", CAD_URL)
            return
        version = version_stamp(head.headers.get("Last-Modified"))
        marker = f"_manifest/cad/cad_cia_aberta__v{version}.done"
        if self._already_done(marker):
            return
        r = self.http.get(CAD_URL, timeout=HTTP_TIMEOUT)
        r.raise_for_status()
        dest = f"cad/cad_cia_aberta/cad_cia_aberta__v{version}.csv.gz"
        self.volume.upload(dest, gzip_stream(io.BytesIO(r.content)))
        self._write_marker(marker, {"url": CAD_URL, "version": version, "files": [dest]})

    def collect_annual(self, ds: Dataset, year: int) -> None:
        if year < ds.first_year:
            log.warning("%s não existe para %s (começa em %s)", ds.code, year, ds.first_year)
            return
        url = ds.url(year)
        head = self._head(url)
        if head is None:
            log.warning("ainda não publicado na CVM: %s", url)
            return
        version = version_stamp(head.headers.get("Last-Modified"))
        marker = f"_manifest/{ds.code}/{ds.zip_name(year)}__v{version}.done"
        if self._already_done(marker):
            return

        log.info("baixando %s (%.1f MB)", url, int(head.headers.get("Content-Length", 0)) / 1e6)
        started = time.monotonic()
        sent: list[str] = []
        raw_bytes = gz_bytes = 0
        with tempfile.TemporaryFile() as tmp, ThreadPoolExecutor(max_workers=self.workers) as pool:
            with self.http.get(url, timeout=HTTP_TIMEOUT, stream=True) as r:
                r.raise_for_status()
                for chunk in r.iter_content(chunk_size=1 << 20):
                    tmp.write(chunk)
            tmp.seek(0)
            # A compactação é feita aqui, em sequência (o ZipFile não é seguro entre threads);
            # só os envios, que são o gargalo, rodam em paralelo.
            uploads = []
            with zipfile.ZipFile(tmp) as zf:
                for info in zf.infolist():
                    if not info.filename.lower().endswith(".csv"):
                        continue
                    table = table_name(ds.code, info.filename, year)
                    stem = info.filename.rsplit("/", 1)[-1][: -len(".csv")]
                    dest = f"{ds.code}/{table}/ano={year}/{stem}__v{version}.csv.gz"
                    with zf.open(info) as fh:
                        body = gzip_stream(fh)
                    raw_bytes += info.file_size
                    gz_bytes += body.getbuffer().nbytes
                    uploads.append(pool.submit(self.volume.upload, dest, body))
                    sent.append(dest)
            for future in uploads:
                future.result()  # propaga o primeiro erro de envio; o marcador não é gravado
        self._write_marker(marker, {"url": url, "year": year, "version": version, "files": sent})
        log.info(
            "%s %s: %d arquivos enviados (%.1f MB -> %.1f MB em gzip) em %.0fs",
            ds.code,
            year,
            len(sent),
            raw_bytes / 1e6,
            gz_bytes / 1e6,
            time.monotonic() - started,
        )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--datasets", nargs="+", choices=ALL_DATASETS, default=ALL_DATASETS)
    parser.add_argument(
        "--years", help="Anos dos conjuntos anuais: '2024-2026' ou '2023,2025'. Padrão: anterior+atual."
    )
    parser.add_argument("--force", action="store_true", help="Reenvia mesmo que a versão já tenha sido enviada.")
    parser.add_argument(
        "--workers", type=int, default=DEFAULT_WORKERS, help="Envios simultâneos ao Volume (padrão: 4)."
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    add_volume_args(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)

    volume = volume_from_args(args, "cvm")
    log.info("destino: %s", volume.base_path)
    collector = CvmCollector(volume, force=args.force, workers=args.workers)

    failures = []
    for code in args.datasets:
        if code == "cad":
            jobs = [("cad", None)]
        else:
            jobs = [(code, y) for y in parse_years(args.years)]
        for code_, year in jobs:
            try:
                if code_ == "cad":
                    collector.collect_cad()
                else:
                    collector.collect_annual(ANNUAL_DATASETS[code_], year)
            except Exception:
                log.exception("falha em %s %s", code_, year or "")
                failures.append(f"{code_} {year or ''}".strip())
    if failures:
        raise SystemExit(f"Falhas: {', '.join(failures)}")
    log.info("concluído")


if __name__ == "__main__":
    main()

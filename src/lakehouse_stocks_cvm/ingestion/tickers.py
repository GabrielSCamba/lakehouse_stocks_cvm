"""Lista de tickers negociados na B3, extraída do FCA da CVM (fca_cia_aberta_valor_mobiliario).

É aqui que as duas fontes se encontram: a CVM diz quais ações cada companhia tem listadas,
e o coletor do yfinance busca as cotações desses tickers.
"""

from __future__ import annotations

import csv
import io
import logging
import re
import zipfile
from dataclasses import dataclass
from datetime import date

import requests

from .cvm import ANNUAL_DATASETS, HTTP_TIMEOUT, USER_AGENT

log = logging.getLogger(__name__)

# Padrão de código de negociação de ações/units na B3: 4 letras + 1 ou 2 dígitos (PETR4, ALUP11).
B3_TICKER = re.compile(r"^[A-Z]{4}\d{1,2}$")
EQUITY_TYPES = {"Ações Ordinárias", "Ações Preferenciais", "Units"}


@dataclass(frozen=True)
class Ticker:
    ticker: str
    cnpj: str
    company: str
    security_type: str

    @property
    def yf_symbol(self) -> str:
        return f"{self.ticker}.SA"


def parse_valor_mobiliario(rows: list[dict]) -> list[Ticker]:
    """Tickers ativos em bolsa, usando só o documento FCA mais recente de cada companhia."""
    latest: dict[str, tuple[str, int]] = {}
    for r in rows:
        key = (r["Data_Referencia"], int(r["Versao"] or 0))
        if r["CNPJ_Companhia"] not in latest or key > latest[r["CNPJ_Companhia"]]:
            latest[r["CNPJ_Companhia"]] = key

    tickers: dict[str, Ticker] = {}
    for r in rows:
        if (r["Data_Referencia"], int(r["Versao"] or 0)) != latest[r["CNPJ_Companhia"]]:
            continue
        code = (r["Codigo_Negociacao"] or "").strip().upper()
        if (
            r["Mercado"] == "Bolsa"
            and not (r["Data_Fim_Negociacao"] or "").strip()
            and r["Valor_Mobiliario"] in EQUITY_TYPES
            and B3_TICKER.match(code)
        ):
            tickers[code] = Ticker(code, r["CNPJ_Companhia"], r["Nome_Empresarial"], r["Valor_Mobiliario"])
    return sorted(tickers.values(), key=lambda t: t.ticker)


def fetch_fca_rows(year: int, http: requests.Session) -> list[dict]:
    ds = ANNUAL_DATASETS["fca"]
    r = http.get(ds.url(year), timeout=HTTP_TIMEOUT)
    if r.status_code == 404:
        return []
    r.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(r.content)) as zf:
        member = f"fca_cia_aberta_valor_mobiliario_{year}.csv"
        with zf.open(member) as fh:
            return list(csv.DictReader(io.TextIOWrapper(fh, encoding="latin-1"), delimiter=";"))


def tickers_from_cvm(years: list[int] | None = None) -> list[Ticker]:
    """Baixa o FCA do ano atual e do anterior (nem toda companhia já entregou o do ano corrente)."""
    this_year = date.today().year
    years = years or [this_year - 1, this_year]
    http = requests.Session()
    http.headers["User-Agent"] = USER_AGENT
    rows: list[dict] = []
    for y in years:
        rows.extend(fetch_fca_rows(y, http))
    tickers = parse_valor_mobiliario(rows)
    log.info("%d tickers ativos na B3 segundo o FCA (%s)", len(tickers), ", ".join(map(str, years)))
    return tickers

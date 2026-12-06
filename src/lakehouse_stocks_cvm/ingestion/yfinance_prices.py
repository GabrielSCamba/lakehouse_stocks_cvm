"""Coletor de cotações de ações da B3 via yfinance -> Volume de landing.

Os tickers vêm do FCA da CVM (ver tickers.py), ou de --tickers.

Modos:
  daily     barras diárias (OHLC, preço ajustado, volume, dividendos, desdobramentos).
            Padrão: últimos 7 dias, para cobrir correções. Carga histórica: --start 2010-01-01
  intraday  barras intradiárias do dia (padrão 15m; o Yahoo guarda só ~60 dias de intradiário,
            com cerca de 15 min de atraso)

Saída (JSON Lines, uma linha por ticker x barra, pronta para o Auto Loader), no Volume
/Volumes/<dev|prod>/landing/yfinance:
  prices_<intervalo>/date=<data da coleta>/prices_<intervalo>_<horário>_partNNN.jsonl

Uso:
  uv run ingest-yfinance daily
  uv run ingest-yfinance daily --start 2010-01-01            # histórico completo
  uv run ingest-yfinance intraday --interval 15m
  uv run ingest-yfinance daily --tickers PETR4 VALE3 ITUB4   # sem consultar a CVM
"""

from __future__ import annotations

import argparse
import io
import json
import logging
import math
import tempfile
import time
from datetime import UTC, datetime

import pandas as pd
import yfinance as yf

from .tickers import Ticker, tickers_from_cvm
from .volume import add_volume_args, setup_logging, volume_from_args

log = logging.getLogger("ingest_yfinance")

INTRADAY_INTERVALS = ["1m", "2m", "5m", "15m", "30m", "60m", "90m"]
COLUMNS = {
    "Open": "open",
    "High": "high",
    "Low": "low",
    "Close": "close",
    "Adj Close": "adj_close",
    "Volume": "volume",
    "Dividends": "dividends",
    "Stock Splits": "stock_splits",
}


def to_records(df: pd.DataFrame, interval: str, collected_at: str) -> list[dict]:
    """Converte a saída larga do yf.download (colunas Price x Ticker) em linhas longas."""
    if df is None or df.empty:
        return []
    long = df.stack(level="Ticker", future_stack=True).reset_index()
    ts_col = long.columns[0]  # "Date" (diário) ou "Datetime" (intradiário)
    long = long.dropna(subset=["Close"])
    records = []
    for row in long.to_dict("records"):
        ts = pd.Timestamp(row[ts_col])
        symbol = row["Ticker"]
        rec = {
            "ticker": symbol.removesuffix(".SA"),
            "yf_symbol": symbol,
            "interval": interval,
            "ts": ts.isoformat(),
            "date": ts.date().isoformat(),
        }
        for src, dst in COLUMNS.items():
            value = row.get(src)
            # o Yahoo devolve float32 (39.91999816894531): arredonda para eliminar o ruído
            rec[dst] = (
                None if value is None or (isinstance(value, float) and math.isnan(value)) else round(float(value), 6)
            )
        if rec["volume"] is not None:
            rec["volume"] = int(rec["volume"])
        rec["collected_at"] = collected_at
        rec["source"] = "yfinance"
        records.append(rec)
    return records


def chunks(items: list, size: int):
    for i in range(0, len(items), size):
        yield items[i : i + size]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("mode", choices=["daily", "intraday"])
    parser.add_argument("--interval", default="15m", choices=INTRADAY_INTERVALS, help="Só no modo intraday.")
    parser.add_argument("--start", help="Data inicial AAAA-MM-DD (modo daily). Padrão: últimos 7 dias.")
    parser.add_argument("--end", help="Data final AAAA-MM-DD, exclusiva (modo daily).")
    parser.add_argument("--tickers", nargs="+", help="Tickers B3 sem .SA (ex.: PETR4 VALE3). Padrão: todos do FCA.")
    parser.add_argument("--batch-size", type=int, default=50, help="Tickers por requisição ao Yahoo.")
    parser.add_argument("--pause", type=float, default=2.0, help="Segundos entre lotes (evita bloqueio).")
    parser.add_argument("-v", "--verbose", action="store_true")
    add_volume_args(parser)
    args = parser.parse_args(argv)
    setup_logging(args.verbose)

    # Cache de fuso do yfinance fora do OneDrive: o SQLite dele trava ("database is locked")
    # com downloads em paralelo em pastas sincronizadas.
    yf.set_tz_cache_location(tempfile.gettempdir() + "/yfinance-tz-cache")

    volume = volume_from_args(args, "yfinance")
    log.info("destino: %s", volume.base_path)

    if args.tickers:
        tickers = [Ticker(t.upper().removesuffix(".SA"), "", "", "") for t in args.tickers]
    else:
        tickers = tickers_from_cvm()
    symbols = [t.yf_symbol for t in tickers]

    if args.mode == "daily":
        interval = "1d"
        period_kwargs = {"start": args.start, "end": args.end} if args.start else {"period": "7d"}
    else:
        interval = args.interval
        period_kwargs = {"period": "1d"}

    now = datetime.now(UTC)
    collected_at = now.isoformat()
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    folder = f"prices_{interval}/date={now.date().isoformat()}"

    total_rows, with_data = 0, set()
    for n, batch in enumerate(chunks(symbols, args.batch_size), start=1):
        log.info("lote %d: %d tickers (%s ... %s)", n, len(batch), batch[0], batch[-1])
        df = yf.download(
            batch,
            interval=interval,
            auto_adjust=False,
            actions=True,
            progress=False,
            threads=True,
            **period_kwargs,
        )
        records = to_records(df, interval, collected_at)
        if records:
            body = "\n".join(json.dumps(r, ensure_ascii=False) for r in records).encode()
            volume.upload(f"{folder}/prices_{interval}_{stamp}_part{n:03d}.jsonl", io.BytesIO(body))
            total_rows += len(records)
            with_data.update(r["yf_symbol"] for r in records)
        if args.pause and n * args.batch_size < len(symbols):
            time.sleep(args.pause)

    missing = sorted(set(symbols) - with_data)
    if missing:
        log.warning("%d tickers sem dados no Yahoo: %s", len(missing), " ".join(missing))
    log.info("concluído: %d linhas de %d/%d tickers", total_rows, len(with_data), len(symbols))
    if not with_data:
        raise SystemExit("Nenhum dado retornado pelo Yahoo Finance.")


if __name__ == "__main__":
    main()

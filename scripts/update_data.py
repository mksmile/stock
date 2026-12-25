#!/usr/bin/env python3
"""주식 매매 타이밍 — 시세 캐시 생성 스크립트.

Yahoo Finance Chart API에서 기본 12종목과 매크로/지수 9종의 최근 1년치
일봉(OHLCV)을 받아 data/market.json 으로 저장한다.

- Python 표준 라이브러리만 사용한다 (GitHub Actions 러너에서 추가 설치 불필요).
- 페이지(index.html)는 이 파일을 먼저 불러와 즉시 표시하고, 브라우저에서
  '↻ 새로고침'을 누르면 공개 CORS 프록시로 같은 Yahoo API를 다시 불러온다.
- 지표(볼린저밴드·RSI·스토캐스틱·CCI·ATR·이동평균·공포탐욕·스코어카드)는
  모두 브라우저(index.html)에서 이 일봉 데이터로 직접 계산한다.

Yahoo가 일시적으로 429(Too Many Requests)를 돌려줄 때를 대비해 국내 시세는
네이버 증권 차트 API, 원/달러는 Frankfurter, 비트코인은 CoinGecko, 미 10년물은
미 재무부 일별 금리 CSV로 대체하는 폴백을 둔다(모두 실제 최신 시세).
"""
from __future__ import annotations

import csv
import io
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

KST = timezone(timedelta(hours=9))
UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/126.0 Safari/537.36"
)

RANGE = "1y"
INTERVAL = "1d"

# 기본 12종목 (국장 5 + 미장 7)
WATCHLIST = [
    {"symbol": "005930.KS", "name": "삼성전자", "market": "KR"},
    {"symbol": "000660.KS", "name": "SK하이닉스", "market": "KR"},
    {"symbol": "229200.KS", "name": "KODEX 코스닥150", "market": "KR"},
    {"symbol": "035420.KS", "name": "NAVER", "market": "KR"},
    {"symbol": "005380.KS", "name": "현대차", "market": "KR"},
    {"symbol": "GOOGL", "name": "알파벳 A", "market": "US"},
    {"symbol": "NVDA", "name": "엔비디아", "market": "US"},
    {"symbol": "AAPL", "name": "애플", "market": "US"},
    {"symbol": "MSFT", "name": "마이크로소프트", "market": "US"},
    {"symbol": "TSLA", "name": "테슬라", "market": "US"},
    {"symbol": "AMZN", "name": "아마존", "market": "US"},
    {"symbol": "QQQ", "name": "나스닥100 QQQ", "market": "US"},
]

# 매크로·지수 9종
MACRO = [
    {"symbol": "^KS11", "name": "코스피", "market": "KR", "currency": "KRW", "kind": "index"},
    {"symbol": "^KQ11", "name": "코스닥", "market": "KR", "currency": "KRW", "kind": "index"},
    {"symbol": "^IXIC", "name": "나스닥 종합", "market": "US", "currency": "USD", "kind": "index"},
    {"symbol": "^GSPC", "name": "S&P 500", "market": "US", "currency": "USD", "kind": "index"},
    {"symbol": "^VIX", "name": "VIX", "market": "US", "currency": "USD", "kind": "macro"},
    {"symbol": "DX-Y.NYB", "name": "달러인덱스", "market": "US", "currency": "USD", "kind": "macro"},
    {"symbol": "^TNX", "name": "미 10년물", "market": "US", "currency": "USD", "kind": "macro"},
    {"symbol": "BTC-USD", "name": "비트코인", "market": "US", "currency": "USD", "kind": "macro"},
    {"symbol": "KRW=X", "name": "원/달러 환율", "market": "GLOBAL", "currency": "KRW", "kind": "macro"},
]

# Yahoo가 막혔을 때 쓰는 네이버 증권 차트 경로
NAVER_CHART = {
    "^KS11": "domestic/index/KOSPI",
    "^KQ11": "domestic/index/KOSDAQ",
    "^IXIC": "foreign/index/.IXIC",
    "^GSPC": "foreign/index/.INX",
    "^VIX": "foreign/index/.VIX",
    "DX-Y.NYB": "foreign/index/.DXY",
}

YAHOO_BLOCKED = {"flag": False}


def http_get(url: str, headers: dict | None = None, timeout: int = 15) -> bytes:
    req = urllib.request.Request(
        url,
        headers=headers or {"User-Agent": UA, "Accept": "application/json,text/plain,*/*"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def http_json(url: str, timeout: int = 15):
    return json.loads(http_get(url, timeout=timeout).decode("utf-8", errors="ignore"))


# --------------------------------------------------------------------------
# 1) Yahoo Finance (기본 소스)
# --------------------------------------------------------------------------
def yahoo_chart(symbol: str):
    """Yahoo Chart API에서 1년 일봉을 받는다 → (bars, meta, src)."""
    if YAHOO_BLOCKED["flag"]:
        raise RuntimeError("yahoo temporarily blocked (429)")
    enc = urllib.parse.quote(symbol, safe="")
    last_err = None
    for host in ("query1.finance.yahoo.com", "query2.finance.yahoo.com"):
        url = (
            f"https://{host}/v8/finance/chart/{enc}"
            f"?range={RANGE}&interval={INTERVAL}&includePrePost=false"
        )
        for attempt in range(2):
            try:
                raw = http_json(url)
                res = (raw.get("chart") or {}).get("result") or []
                if not res:
                    err = (raw.get("chart") or {}).get("error") or {}
                    raise RuntimeError(f"empty result: {err.get('description', err)}")
                bars, meta = parse_yahoo_chart(res[0])
                return bars, meta, "yahoo"
            except urllib.error.HTTPError as e:
                last_err = e
                if e.code == 429:
                    if attempt == 1:
                        YAHOO_BLOCKED["flag"] = True
                    time.sleep(1.0 + attempt * 1.5)
                elif e.code in (401, 403, 404):
                    break
                else:
                    time.sleep(0.6 + attempt * 0.8)
            except Exception as e:  # noqa: BLE001
                last_err = e
                time.sleep(0.6 + attempt * 0.8)
    raise RuntimeError(f"yahoo {symbol}: {last_err}")


def parse_yahoo_chart(cd):
    meta = cd.get("meta") or {}
    ts_list = cd.get("timestamp") or []
    q = ((cd.get("indicators") or {}).get("quote") or [{}])[0]
    os_ = q.get("open") or []
    hs = q.get("high") or []
    ls = q.get("low") or []
    cs = q.get("close") or []
    vs = q.get("volume") or []
    bars = []
    for i, ts in enumerate(ts_list):
        if i >= len(cs) or i >= len(os_) or i >= len(hs) or i >= len(ls):
            continue
        o, h, l, c = os_[i], hs[i], ls[i], cs[i]
        if o is None or h is None or l is None or c is None:
            continue
        dt = datetime.fromtimestamp(ts, tz=KST)
        vol = vs[i] if i < len(vs) and vs[i] is not None else 0
        bars.append([
            dt.strftime("%Y-%m-%d"),
            round(float(o), 4),
            round(float(h), 4),
            round(float(l), 4),
            round(float(c), 4),
            int(round(float(vol))),
        ])
    out_meta = {
        "exchange": meta.get("fullExchangeName") or meta.get("exchangeName") or "",
        "currency": meta.get("currency") or "",
        "shortName": meta.get("shortName") or meta.get("longName") or "",
    }
    return bars, out_meta


# --------------------------------------------------------------------------
# 2) 폴백 소스 — Yahoo 429/오류 시
# --------------------------------------------------------------------------
def naver_chart(defn):
    symbol = defn["symbol"]
    if symbol in NAVER_CHART:
        path = NAVER_CHART[symbol]
        exchange, currency = {
            "^KS11": ("KRX", "KRW"),
            "^KQ11": ("KRX", "KRW"),
            "^IXIC": ("NasdaqGS", "USD"),
            "^GSPC": ("S&P 500", "USD"),
            "^VIX": ("CBOE", "USD"),
            "DX-Y.NYB": ("ICE Futures", "USD"),
        }.get(symbol, ("", defn.get("currency", "USD")))
    elif symbol.endswith((".KS", ".KQ")):
        path = f"domestic/item/{symbol.split('.')[0]}"
        exchange, currency = ("KRX", "KRW")
    else:
        # 미국 종목: 나스닥(.O) → 뉴욕(.N) → 아멕스(.A) 순으로 시도
        last_err = None
        for suffix in (".O", ".N", ".A"):
            try:
                bars, meta = _naver_fetch(f"foreign/item/{symbol}{suffix}", "US", "USD")
                if len(bars) >= 30:
                    meta["exchange"] = meta.get("exchange") or ("NASDAQ" if suffix == ".O" else ("NYSE" if suffix == ".N" else "AMEX"))
                    return bars, meta, "naver"
            except Exception as e:  # noqa: BLE001
                last_err = e
        raise RuntimeError(f"naver {symbol}: {last_err}")

    bars, meta = _naver_fetch(path, defn.get("market", "US"), defn.get("currency", "USD"))
    meta["exchange"] = exchange or meta.get("exchange", "")
    meta["currency"] = currency
    return bars, meta, "naver"


def _naver_fetch(path: str, market: str, currency: str):
    q = "startDateTime=202512250000&endDateTime=202612260000"
    url = f"https://api.stock.naver.com/chart/{path}/day?{q}"
    raw = http_get(url, headers={"User-Agent": UA, "Accept": "application/json", "Referer": "https://m.stock.naver.com/"})
    items = json.loads(raw.decode("utf-8", errors="ignore"))
    bars = []
    for it in items or []:
        d = str(it.get("localDate") or "")
        if len(d) != 8:
            continue
        c = it.get("closePrice")
        if c is None:
            continue
        c = float(c)
        o = float(it.get("openPrice") if it.get("openPrice") is not None else c)
        h = float(it.get("highPrice") if it.get("highPrice") is not None else c)
        l = float(it.get("lowPrice") if it.get("lowPrice") is not None else c)
        v = int(float(it.get("accumulatedTradingVolume") or 0))
        bars.append([f"{d[:4]}-{d[4:6]}-{d[6:]}", round(o, 4), round(h, 4), round(l, 4), round(c, 4), v])
    bars.sort(key=lambda x: x[0])
    return bars, {"exchange": "", "currency": currency, "shortName": ""}


def cg_btc_chart():
    url = "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart?vs_currency=usd&days=365&interval=daily"
    j = http_json(url)
    by_day = {}
    for ms, price in j.get("prices") or []:
        dt = datetime.fromtimestamp(ms / 1000, tz=KST).strftime("%Y-%m-%d")
        by_day[dt] = round(float(price), 2)
    bars = [[d, p, p, p, p, 0] for d, p in sorted(by_day.items())]
    return bars, {"exchange": "CoinGecko", "currency": "USD", "shortName": "Bitcoin"}, "coingecko"


def frankfurter_krw():
    url = "https://api.frankfurter.dev/v1/2025-12-20..2026-12-26?base=USD&symbols=KRW"
    j = http_json(url)
    rates = j.get("rates") or {}
    bars = []
    for d, r in sorted(rates.items()):
        v = float(r["KRW"])
        bars.append([d, round(v, 2), round(v, 2), round(v, 2), round(v, 2), 0])
    return bars, {"exchange": "ECB(Frankfurter)", "currency": "KRW", "shortName": "USD/KRW"}, "frankfurter"


def treasury_tnx():
    """미 재무부 일별 국채 수익률(10 Yr) CSV → 1년치 종가."""
    rows = {}
    for year in (2025, 2026):
        url = (
            "https://home.treasury.gov/resource-center/data-chart-center/interest-rates/"
            f"daily-treasury-rates.csv/{year}/all?type=daily_treasury_yield_curve"
            f"&field_tdr_date_value={year}&page&_format=csv"
        )
        txt = http_get(url, headers={"User-Agent": UA}).decode("utf-8", errors="ignore")
        rd = csv.DictReader(io.StringIO(txt))
        for r in rd:
            ds = (r.get("Date") or "").strip()
            v = (r.get("10 Yr") or "").strip()
            if not ds or not v:
                continue
            try:
                mo, da, yr = ds.split("/")
                rows[f"{int(yr):04d}-{int(mo):02d}-{int(da):02d}"] = float(v)
            except Exception:  # noqa: BLE001
                continue
    cutoff = (datetime.now(KST) - timedelta(days=372)).strftime("%Y-%m-%d")
    bars = []
    for d in sorted(rows):
        if d < cutoff:
            continue
        v = rows[d]
        bars.append([d, v, v, v, v, 0])
    return bars, {"exchange": "U.S. Treasury", "currency": "USD", "shortName": "US 10Y Yield"}, "treasury"


ALT_CHART = {
    "BTC-USD": cg_btc_chart,
    "KRW=X": frankfurter_krw,
    "^TNX": treasury_tnx,
}


# --------------------------------------------------------------------------
# 조합
# --------------------------------------------------------------------------
def build_symbol(defn):
    sym = defn["symbol"]
    errors = []
    sources = [("yahoo", lambda: yahoo_chart(sym))]
    if sym in ALT_CHART:
        # BTC·환율·10년물은 Yahoo가 막혀으면 대체 소스가 확실하다
        sources.append(("alt", ALT_CHART[sym]))
    elif defn.get("kind") != "stock" or sym.endswith((".KS", ".KQ")) or defn.get("market") == "US":
        sources.append(("naver", lambda: naver_chart(defn)))

    for _name, fn in sources:
        try:
            bars, meta, src = fn()
            if len(bars) < 30:
                raise RuntimeError(f"too few bars ({len(bars)})")
            bars = bars[-260:]
            return {
                "symbol": sym,
                "name": defn["name"],
                "market": defn.get("market", "US"),
                "kind": defn.get("kind", "stock"),
                "currency": meta.get("currency") or defn.get("currency") or (
                    "KRW" if sym.endswith((".KS", ".KQ")) else "USD"
                ),
                "exchange": meta.get("exchange") or "",
                "src": src,
                "bars": bars,
            }
        except Exception as e:  # noqa: BLE001
            errors.append(f"{_name}: {e}")
    raise RuntimeError(f"{sym} — " + " / ".join(errors))


def main():
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    out_path = os.path.join(repo_root, "data", "market.json")
    prev_symbols = {}
    if os.path.exists(out_path):
        try:
            with open(out_path, "r", encoding="utf-8") as f:
                prev = json.load(f)
            prev_symbols = prev.get("symbols") or {}
        except Exception:  # noqa: BLE001
            prev_symbols = {}

    defs = [dict(x, kind="stock") for x in WATCHLIST] + list(MACRO)
    symbols = {}
    errors = []

    with ThreadPoolExecutor(max_workers=1) as ex:
        futs = {ex.submit(build_symbol, d): d for d in defs}
        for fut in as_completed(futs):
            d = futs[fut]
            sym = d["symbol"]
            try:
                symbols[sym] = fut.result()
            except Exception as e:  # noqa: BLE001
                errors.append(f"{sym}: {e}")
                # 이전 캐시가 있으면 그대로 유지해 빈 화면을 막는다.
                if sym in prev_symbols:
                    symbols[sym] = prev_symbols[sym]
            time.sleep(0.25)

    # 순서 고정: 기본 12종목 → 매크로 9종
    ordered = {}
    for d in defs:
        if d["symbol"] in symbols:
            ordered[d["symbol"]] = symbols[d["symbol"]]

    now = datetime.now(KST)
    watchlist_out = []
    for w in WATCHLIST:
        if w["symbol"] in ordered:
            s = ordered[w["symbol"]]
            watchlist_out.append({
                "symbol": w["symbol"],
                "name": w["name"],
                "market": w["market"],
                "currency": s["currency"],
                "exchange": s["exchange"],
            })

    src_counts = {}
    for s in ordered.values():
        src_counts[s.get("src", "?")] = src_counts.get(s.get("src", "?"), 0) + 1

    data = {
        "generated_at": now.strftime("%Y-%m-%d %H:%M KST"),
        "generated_at_iso": now.isoformat(timespec="seconds"),
        "source": "Yahoo Finance Chart API (range=1y, interval=1d)",
        "fallback_sources": "Naver Finance chart / CoinGecko BTC / Frankfurter USDKRW / U.S. Treasury 10Y",
        "range": RANGE,
        "interval": INTERVAL,
        "sources": src_counts,
        "counts": {
            "stocks": sum(1 for w in WATCHLIST if w["symbol"] in ordered),
            "macro": sum(1 for m in MACRO if m["symbol"] in ordered),
            "total": len(ordered),
        },
        "watchlist": watchlist_out,
        "macro_keys": [m["symbol"] for m in MACRO],
        "symbols": ordered,
    }

    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
    size = os.path.getsize(out_path)
    print(f"[update_data] saved {out_path} ({size:,} bytes)")
    print(f"[update_data] stocks={data['counts']['stocks']} macro={data['counts']['macro']} total={data['counts']['total']} sources={src_counts}")
    for sym, s in ordered.items():
        print(f"  - {sym:10s} {s['name']:14s} src={s.get('src','?'):10s} {len(s['bars'])} bars, last={s['bars'][-1][0]} close={s['bars'][-1][4]}")
    if errors:
        print("[update_data] errors:", *errors, sep="\n  ")
    # 12종목 + 9종목이 모두 없으면 실패로 처리
    if data["counts"]["stocks"] < 12 or data["counts"]["macro"] < 9:
        print("[update_data] incomplete data", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())

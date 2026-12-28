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
import math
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

# 검색 시 바로 차트·시세를 볼 수 있도록 함께 캐시하는 주요 인기 종목 (기본 관심목록 칩에는 추가하지 않음)
EXTRA_STOCKS = [
    {"symbol": "035720.KS", "name": "카카오", "market": "KR"},
    {"symbol": "323410.KS", "name": "카카오뱅크", "market": "KR"},
    {"symbol": "000270.KS", "name": "기아", "market": "KR"},
    {"symbol": "068270.KS", "name": "셀트리온", "market": "KR"},
    {"symbol": "373220.KS", "name": "LG에너지솔루션", "market": "KR"},
    {"symbol": "006400.KS", "name": "삼성SDI", "market": "KR"},
    {"symbol": "105560.KS", "name": "KB금융", "market": "KR"},
    {"symbol": "005490.KS", "name": "POSCO홀딩스", "market": "KR"},
    {"symbol": "012450.KS", "name": "한화에어로스페이스", "market": "KR"},
    {"symbol": "034020.KS", "name": "두산에너빌리티", "market": "KR"},
    {"symbol": "086520.KQ", "name": "에코프로", "market": "KR"},
    {"symbol": "069500.KS", "name": "KODEX 200", "market": "KR"},
    {"symbol": "AMD", "name": "AMD", "market": "US"},
    {"symbol": "PLTR", "name": "팔란티어 (PLTR)", "market": "US"},
    {"symbol": "AVGO", "name": "브로드컴 (AVGO)", "market": "US"},
    {"symbol": "META", "name": "메타 (META)", "market": "US"},
    {"symbol": "NFLX", "name": "넷플릭스 (NFLX)", "market": "US"},
    {"symbol": "TSM", "name": "TSMC (TSM)", "market": "US"},
    {"symbol": "SPY", "name": "S&P500 SPY", "market": "US"},
    {"symbol": "TQQQ", "name": "TQQQ", "market": "US"},
    {"symbol": "SOXL", "name": "SOXL", "market": "US"},
    {"symbol": "SCHD", "name": "SCHD", "market": "US"},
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


# 종가만 제공하는 대체 소스 — 고가/저가/시가가 종가와 같아도 실제 OHLC가 아니다.
CLOSE_ONLY_SRCS = {"coingecko", "frankfurter", "treasury"}


def _finite(x):
    """숫자로 바꿀 수 있고 유한한 값이면 float, 아니면 None."""
    try:
        v = float(x)
    except (TypeError, ValueError):
        return None
    return v if math.isfinite(v) else None


def sanitize_bars(rows):
    """NaN/None·음수 가격·high<low·날짜 중복/역순 봉을 걸러내고 날짜 오름차순으로 정렬한다."""
    by_date = {}
    for row in rows or []:
        try:
            d = row[0]
            o, h, l, c = _finite(row[1]), _finite(row[2]), _finite(row[3]), _finite(row[4])
            v = _finite(row[5]) if len(row) > 5 else 0.0
        except (TypeError, IndexError):
            continue
        if not isinstance(d, str) or len(d) != 10 or d[4] != "-" or d[7] != "-":
            continue
        if None in (o, h, l, c) or min(o, h, l, c) <= 0:
            continue
        if h < l:
            continue
        if v is None or v < 0:
            v = 0.0
        by_date[d] = [d, round(o, 4), round(h, 4), round(l, 4), round(c, 4), int(round(v))]
    return [by_date[d] for d in sorted(by_date)]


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
    indicators = cd.get("indicators") or {}
    q = (indicators.get("quote") or [{}])[0]
    os_ = q.get("open") or []
    hs = q.get("high") or []
    ls = q.get("low") or []
    cs = q.get("close") or []
    vs = q.get("volume") or []
    adj = ((indicators.get("adjclose") or [{}])[0] or {}).get("adjclose") or []
    bars = []
    for i, ts in enumerate(ts_list):
        if i >= len(cs) or i >= len(os_) or i >= len(hs) or i >= len(ls):
            continue
        o, h, l, c = _finite(os_[i]), _finite(hs[i]), _finite(ls[i]), _finite(cs[i])
        if None in (o, h, l, c) or min(o, h, l, c) <= 0 or h < l:
            continue
        # 수정주가(adjclose)가 있으면 조정 비율을 OHLC 전체에 반영(액면분할·배당락 왜곡 방지)
        av = _finite(adj[i]) if i < len(adj) else None
        if av is not None and av > 0:
            ratio = av / c
            o, h, l, c = o * ratio, h * ratio, l * ratio, c * ratio
        dt = datetime.fromtimestamp(ts, tz=KST)
        vol = _finite(vs[i]) if i < len(vs) else None
        if vol is None or vol < 0:
            vol = 0.0
        bars.append([
            dt.strftime("%Y-%m-%d"),
            round(o, 4),
            round(h, 4),
            round(l, 4),
            round(c, 4),
            int(round(vol)),
        ])
    bars = sanitize_bars(bars)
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
    # 실행일 기준 동적 기간(약 1년+ 여유) — 날짜 하드코딩 제거
    now = datetime.now(KST)
    start = (now - timedelta(days=400)).strftime("%Y%m%d0000")
    end = now.strftime("%Y%m%d2359")
    q = f"startDateTime={start}&endDateTime={end}"
    url = f"https://api.stock.naver.com/chart/{path}/day?{q}"
    raw = http_get(url, headers={"User-Agent": UA, "Accept": "application/json", "Referer": "https://m.stock.naver.com/"})
    items = json.loads(raw.decode("utf-8", errors="ignore"))
    bars = []
    for it in items or []:
        d = str(it.get("localDate") or "")
        if len(d) != 8 or not d.isdigit():
            continue
        c = _finite(it.get("closePrice"))
        if c is None or c <= 0:
            continue
        o = _finite(it.get("openPrice"))
        h = _finite(it.get("highPrice"))
        l = _finite(it.get("lowPrice"))
        o = c if o is None or o <= 0 else o
        h = c if h is None or h <= 0 else h
        l = c if l is None or l <= 0 else l
        if h < l:
            continue
        v = _finite(it.get("accumulatedTradingVolume"))
        v = 0 if v is None or v < 0 else int(v)
        bars.append([f"{d[:4]}-{d[4:6]}-{d[6:]}", round(o, 4), round(h, 4), round(l, 4), round(c, 4), v])
    bars = sanitize_bars(bars)
    return bars, {"exchange": "", "currency": currency, "shortName": ""}


def cg_btc_chart():
    url = "https://api.coingecko.com/api/v3/coins/bitcoin/market_chart?vs_currency=usd&days=365&interval=daily"
    j = http_json(url)
    by_day = {}
    for ms, price in j.get("prices") or []:
        p = _finite(price)
        if p is None or p <= 0:
            continue
        try:
            dt = datetime.fromtimestamp(float(ms) / 1000, tz=KST).strftime("%Y-%m-%d")
        except (TypeError, ValueError, OSError):
            continue
        by_day[dt] = round(p, 2)
    bars = sanitize_bars([[d, p, p, p, p, 0] for d, p in sorted(by_day.items())])
    return bars, {"exchange": "CoinGecko", "currency": "USD", "shortName": "Bitcoin"}, "coingecko"


def frankfurter_krw():
    # 실행일 기준 동적 기간(약 1년+ 여유)
    now = datetime.now(KST)
    start = (now - timedelta(days=400)).strftime("%Y-%m-%d")
    end = now.strftime("%Y-%m-%d")
    url = f"https://api.frankfurter.dev/v1/{start}..{end}?base=USD&symbols=KRW"
    j = http_json(url)
    rates = j.get("rates") or {}
    bars = []
    for d, r in sorted(rates.items()):
        v = _finite((r or {}).get("KRW"))
        if v is None or v <= 0:
            continue
        bars.append([d, round(v, 2), round(v, 2), round(v, 2), round(v, 2), 0])
    bars = sanitize_bars(bars)
    return bars, {"exchange": "ECB(Frankfurter)", "currency": "KRW", "shortName": "USD/KRW"}, "frankfurter"


def treasury_tnx():
    """미 재무부 일별 국채 수익률(10 Yr) CSV → 1년치 종가."""
    rows = {}
    now = datetime.now(KST)
    for year in sorted({now.year - 1, now.year}):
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
                fv = _finite(v)
                if fv is None or fv <= 0:
                    continue
                rows[f"{int(yr):04d}-{int(mo):02d}-{int(da):02d}"] = fv
            except Exception:  # noqa: BLE001
                continue
    cutoff = (now - timedelta(days=400)).strftime("%Y-%m-%d")
    bars = []
    for d in sorted(rows):
        if d < cutoff:
            continue
        v = rows[d]
        bars.append([d, v, v, v, v, 0])
    bars = sanitize_bars(bars)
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
            bars = sanitize_bars(bars)
            if len(bars) < 30:
                raise RuntimeError(f"too few bars ({len(bars)})")
            bars = bars[-260:]
            # 종가 전용 시리즈 여부: 대체 소스이거나 사실상 모든 봉의 고가=저가=종가인 경우
            flat_cnt = sum(1 for b in bars if b[2] == b[3] == b[4])
            close_only = (src in CLOSE_ONLY_SRCS) or (flat_cnt / len(bars) >= 0.9)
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
                "as_of": bars[-1][0],
                "stale": False,
                "close_only": close_only,
                "fetched_at": datetime.now(KST).isoformat(timespec="seconds"),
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

    defs = [dict(x, kind="stock") for x in WATCHLIST] + [dict(x, kind="stock") for x in EXTRA_STOCKS] + list(MACRO)
    symbols = {}
    errors = []
    stale_syms = []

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
                # 단, 지연 데이터임을 as_of/stale로 정확히 표시한다.
                if sym in prev_symbols:
                    reused = dict(prev_symbols[sym])
                    prev_bars = sanitize_bars(reused.get("bars") or [])
                    if len(prev_bars) >= 30:
                        reused["bars"] = prev_bars[-260:]
                        reused["as_of"] = reused["bars"][-1][0]
                        reused["stale"] = True
                        reused.setdefault("close_only", False)
                        symbols[sym] = reused
                        stale_syms.append(sym)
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
        "source": "Yahoo Finance Chart API (range=1y, interval=1d, adjclose adjusted)",
        "fallback_sources": "Naver Finance chart / CoinGecko BTC / Frankfurter USDKRW / U.S. Treasury 10Y",
        "range": RANGE,
        "interval": INTERVAL,
        "sources": src_counts,
        "stale_symbols": sorted(stale_syms),
        "counts": {
            "stocks": sum(1 for w in WATCHLIST if w["symbol"] in ordered),
            "macro": sum(1 for m in MACRO if m["symbol"] in ordered),
            "total": len(ordered),
            "stale": len(stale_syms),
        },
        "watchlist": watchlist_out,
        "macro_keys": [m["symbol"] for m in MACRO],
        "symbols": ordered,
    }
    if errors:
        data["warnings"] = errors[:20]

    if data["counts"]["stocks"] < 12 or data["counts"]["macro"] < 9:
        print("[update_data] incomplete data — 기존 market.json 유지", file=sys.stderr)
        if errors:
            print("[update_data] errors:", *errors, sep="\n  ", file=sys.stderr)
        return 2

    # 원자적 저장: 임시 파일에 쓰고 검증을 통과할 때만 os.replace()로 교체한다.
    out_dir = os.path.dirname(out_path)
    os.makedirs(out_dir, exist_ok=True)
    tmp_path = os.path.join(out_dir, f".market.json.tmp.{os.getpid()}")
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        with open(tmp_path, "r", encoding="utf-8") as f:
            check = json.load(f)
        if not isinstance(check.get("symbols"), dict):
            raise ValueError("written market.json: symbols missing")
        if check.get("counts", {}).get("total") != len(check["symbols"]):
            raise ValueError("written market.json: counts mismatch")
        for sym, s in check["symbols"].items():
            sb = sanitize_bars(s.get("bars") or [])
            if len(sb) < 30 or len(sb) != len(s.get("bars") or []):
                raise ValueError(f"written bars invalid for {sym}")
            if not s.get("as_of") or s.get("as_of") != sb[-1][0]:
                raise ValueError(f"written as_of invalid for {sym}")
        if check["counts"]["stocks"] < 12 or check["counts"]["macro"] < 9:
            raise ValueError("written counts incomplete")
        os.replace(tmp_path, out_path)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
    size = os.path.getsize(out_path)
    print(f"[update_data] saved {out_path} ({size:,} bytes)")
    print(f"[update_data] stocks={data['counts']['stocks']} macro={data['counts']['macro']} total={data['counts']['total']} stale={len(stale_syms)} sources={src_counts}")
    for sym, s in ordered.items():
        flags = (" STALE" if s.get("stale") else "") + (" CLOSE_ONLY" if s.get("close_only") else "")
        print(f"  - {sym:10s} {s['name']:14s} src={s.get('src','?'):10s} {len(s['bars'])} bars, as_of={s.get('as_of')} close={s['bars'][-1][4]}{flags}")
    if errors:
        print("[update_data] errors:", *errors, sep="\n  ")
    try:
        build_symbols_index(out_dir, now)
    except Exception as e:  # noqa: BLE001
        print(f"[update_data] symbols index skipped: {e}", file=sys.stderr)
    return 0


US_ALIASES = {
    "AAPL": "애플 Apple", "GOOGL": "알파벳 A 구글 Alphabet", "GOOG": "알파벳 C 구글 Alphabet",
    "MSFT": "마이크로소프트 Microsoft", "NVDA": "엔비디아 Nvidia", "TSLA": "테슬라 Tesla",
    "AMZN": "아마존 Amazon", "META": "메타 페이스북 Meta", "NFLX": "넷플릭스 Netflix",
    "AMD": "AMD 에이엠디", "AVGO": "브로드컴 Broadcom", "PLTR": "팔란티어 Palantir",
    "TSM": "TSMC 대만반도체", "ASML": "ASML 에이에스엠엘", "INTC": "인텔 Intel",
    "QCOM": "퀄컴 Qualcomm", "MU": "마이크론 Micron", "ARM": "ARM 암홀딩스",
    "BRK-B": "버크셔해서웨이 Berkshire", "JPM": "JP모건 JPMorgan", "V": "비자 Visa",
    "LLY": "일라이릴리 Eli Lilly", "UNH": "유나이티드헬스", "COST": "코스트코 Costco",
    "WMT": "월마트 Walmart", "KO": "코카콜라 Coca-Cola", "DIS": "디즈니 Disney",
    "COIN": "코인베이스 Coinbase", "MSTR": "마이크로스트래티지 Strategy",
    "QQQ": "나스닥100 QQQ Invesco", "SPY": "S&P500 SPY SPDR", "VOO": "VOO S&P500 Vanguard",
    "IVV": "IVV S&P500 iShares", "TQQQ": "TQQQ 나스닥 3배 레버리지",
    "SQQQ": "SQQQ 나스닥 3배 인버스", "SOXL": "SOXL 반도체 3배 레버리지",
    "SOXX": "SOXX 반도체 ETF", "SMH": "SMH 반도체 ETF", "SCHD": "SCHD 미국배당 다우존스",
    "TLT": "TLT 미국채 20년물", "GLD": "GLD 금 ETF", "DIA": "DIA 다우존스",
}


def build_symbols_index(out_dir: str, now: datetime) -> None:
    """국내 전 종목(코스피·코스닥·ETF) + 미국 상장사/주요 ETF 검색 인덱스를 data/symbols.json에 저장한다."""
    items: list[list[str]] = []
    seen: set[str] = set()

    def add_item(sym: str, name: str, market: str, exch: str) -> None:
        if not sym or not name or sym in seen:
            return
        seen.add(sym)
        items.append([sym, name, market, exch])

    # 1. 기본 12종 + 추가 캐시 종목 우선 등록
    for d in WATCHLIST + EXTRA_STOCKS:
        add_item(d["symbol"], d["name"], d["market"], "KRX" if d["market"] == "KR" else "US")

    # 2. 네이버 증권 코스피 · 코스닥 전 종목
    for mkt, suffix in (("KOSPI", ".KS"), ("KOSDAQ", ".KQ")):
        page = 1
        while True:
            url = f"https://m.stock.naver.com/api/stocks/marketValue/{mkt}?page={page}&pageSize=100"
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=10) as r:
                d = json.loads(r.read().decode("utf-8"))
            stocks = d.get("stocks") or []
            if not stocks:
                break
            for s in stocks:
                code = str(s.get("itemCode") or "").strip()
                name = str(s.get("stockName") or "").strip()
                if code and name:
                    add_item(code + suffix, name, "KR", mkt)
            if len(stocks) < 100 or page >= 35:
                break
            page += 1

    # 3. 네이버 증권 국내 ETF 전 종목
    try:
        req = urllib.request.Request("https://finance.naver.com/api/sise/etfItemList.nhn", headers={"User-Agent": UA})
        with urllib.request.urlopen(req, timeout=10) as r:
            d = json.loads(r.read().decode("cp949", "replace"))
        for s in (d.get("result") or {}).get("etfItemList") or []:
            code = str(s.get("itemcode") or "").strip()
            name = str(s.get("itemname") or "").strip()
            if code and name:
                add_item(code + ".KS", name, "KR", "ETF")
    except Exception as e:  # noqa: BLE001
        print(f"[symbols] ETF fetch warn: {e}", file=sys.stderr)

    # 4. 미국 주요 ETF/별칭
    for sym, alias in US_ALIASES.items():
        add_item(sym, alias, "US", "US")

    # 5. SEC EDGAR 미국 상장사 전체 티커
    try:
        req = urllib.request.Request(
            "https://www.sec.gov/files/company_tickers.json",
            headers={"User-Agent": "StockTimingApp contact@example.com"},
        )
        with urllib.request.urlopen(req, timeout=12) as r:
            sec = json.loads(r.read().decode("utf-8"))
        for entry in sec.values():
            tk = str(entry.get("ticker") or "").strip().upper()
            title = str(entry.get("title") or "").strip()
            if tk and title:
                add_item(tk, title, "US", "US")
    except Exception as e:  # noqa: BLE001
        print(f"[symbols] SEC fetch warn: {e}", file=sys.stderr)

    if len(items) < 1000:
        raise RuntimeError(f"symbols count too small: {len(items)}")

    sym_path = os.path.join(out_dir, "symbols.json")
    tmp_path = os.path.join(out_dir, f".symbols.json.tmp.{os.getpid()}")
    payload = {"updated": now.strftime("%Y-%m-%d %H:%M KST"), "count": len(items), "items": items}
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, sym_path)
    finally:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
    print(f"[update_data] saved {sym_path} ({len(items):,} symbols, {os.path.getsize(sym_path):,} bytes)")


if __name__ == "__main__":
    sys.exit(main())

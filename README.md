# 주식 매매 타이밍 (웹 버전)

공개 시세(Yahoo Finance 일봉)를 바탕으로 **3초 판단 · 가격 안전장치 4 · 매수/매도 4조건 · 차트(캔들+볼린저+이동평균) · 거시 방어 프레임 · 공포탐욕 지수 6축 · 4관점 스코어카드**를 보여 주는 정적 웹 대시보드입니다.

- 라이브: https://mksmile.github.io/stock/
- 데이터 캐시: https://mksmile.github.io/stock/data/market.json

## 동작 방식

1. **즉시 로딩**: 페이지를 열면 저장소에 커밋된 `data/market.json`(기본 12종목 + 매크로/지수 9종, 최근 1년 일봉)을 먼저 불러와 바로 표시합니다. 지표 계산은 모두 브라우저에서 이 일봉 데이터로 직접 합니다(외부 CDN·라이브러리 없음).
2. **평일 자동 갱신**: GitHub Actions(`.github/workflows/update-data.yml`)가 평일 정해진 시각과 수동 실행(`workflow_dispatch`) 시 `scripts/update_data.py`로 Yahoo Finance Chart API에서 1년치 일봉을 다시 받아 `data/market.json`을 커밋·갱신합니다.
3. **실시간 새로고침**: 브라우저에서 `↻ 새로고침`을 누르거나 새 종목을 검색해 추가하면 공개 CORS 프록시 체인(corsproxy.io → allorigins → codetabs → corsfix)으로 Yahoo Finance Chart/Search API(국내 종목 검색은 네이버 증권 자동완성)를 호출해 최신 일봉으로 다시 계산합니다. 실패하면 `data/market.json` 캐시로 안전하게 되돌아갑니다.

## 기본 종목

- 국장: 삼성전자(`005930.KS`), SK하이닉스(`000660.KS`), KODEX 코스닥150(`229200.KS`), NAVER(`035420.KS`), 현대차(`005380.KS`)
- 미장: 알파벳 A(`GOOGL`), 엔비디아(`NVDA`), 애플(`AAPL`), 마이크로소프트(`MSFT`), 테슬라(`TSLA`), 아마존(`AMZN`), 나스닥100 QQQ(`QQQ`)
- 매크로·지수: 코스피(`^KS11`), 코스닥(`^KQ11`), 나스닥(`^IXIC`), S&P 500(`^GSPC`), VIX(`^VIX`), 달러인덱스(`DX-Y.NYB`), 미 10년물(`^TNX`), 비트코인(`BTC-USD`), 원/달러(`KRW=X`)

## 파일

| 경로 | 설명 |
| --- | --- |
| `index.html` | 앱 전체(HTML/CSS/JS 단일 파일, 외부 의존 없음) |
| `data/market.json` | 21개 심볼 1년 일봉 캐시 (Actions가 갱신) |
| `scripts/update_data.py` | Yahoo Finance에서 일봉을 받아 `data/market.json` 생성 (429 등 오류 시 대체 소스 폴백) |
| `.github/workflows/update-data.yml` | 평일 정기 + 수동 실행 데이터 갱신 |

## 데이터 품질 규칙

- Yahoo Chart 응답의 수정주가(`adjclose`) 비율을 OHLC 전체에 반영해 액면분할·배당락 왜곡을 줄입니다.
- 날짜는 실행일 기준으로 동적 계산합니다(네이버 차트·Frankfurter·미 재무부 CSV).
- 대체 소스(CoinGecko BTC·Frankfurter 환율·U.S. Treasury 10Y)처럼 종가만 있는 시리즈는 `close_only: true`로 표시하고, ATR·스토캐스틱은 가짜 고가/저가 대신 종가 기준으로 계산합니다.
- 조회에 실패해 이전 데이터를 재사용한 종목은 `stale: true`와 마지막 봉 날짜 `as_of`를 남기며, 화면에 `데이터 지연`으로 표시합니다.
- `NaN`·음수 가격·`high < low`·중복/역순 봉은 수집·파싱 단계에서 걸러내고, `market.json`은 임시 파일 작성→재검증→`os.replace()`로 원자적으로 교체합니다.
- 결측 지표는 중립·안정 등 기본값으로 채우지 않고 `데이터 없음`/`판단 보류(데이터 부족)`로 표시합니다.

## 면책

※ 본 앱의 지표·신호는 공개 시세 기반의 투자 참고용 정보이며 투자 권유가 아닙니다.

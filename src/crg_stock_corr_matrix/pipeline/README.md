# pipeline

KRX 전종목 일별 시세와 종목 간 상관행렬을 Postgres `source`에 넣는다. 실행은 프로젝트 루트에서 `scripts/run` 으로 한다.

시세가 쌓인 뒤 `scripts/run/edge_relates_to.py`가 `source.stock_price`를 읽어 `graph.edge_relates_to`에 적재한다.

## 디렉터리

| 경로 | 역할 |
|------|------|
| `collection/main.py` | 개장일 시세 적재. 기간은 `scripts/run/stock_price.py`에서 수정 |
| `collection/stock_price.py` | data.krx 수집, `source.stock_price` 조회·저장 |
| `analysis/main.py` | 상관행렬·관계 엣지 적재 |
| `analysis/stock_corr_matrix.py` | 수익률 상관·표준화 베타 계산 후 테이블 재적재 |
| `analysis/edge_relates_to.py` | 시세 상관을 `graph.edge_relates_to`에 적재 |
| `../db/ddl/` | `stock_price`, `stock_corr_matrix`, `edge_relates_to` DDL |

## 준비

프로젝트 루트의 `.env`를 사용합니다. DB 접속(`DB_PROFILE` 포함)과 data.krx 로그인 `KRX_ID`, `KRX_PW`가 필요합니다.

## 시세 적재

`scripts/run/stock_price.py`의 날짜는 `YYYYMMDD`입니다. 시작일과 종료일을 모두 포함합니다.

```bash
python scripts/run/stock_price.py
```

- data.krx `MDCSTAT01501`로 전 시장(KOSPI·KOSDAQ·KONEX) 일별 시세를 받습니다.
- 토·일은 건너뛰고, 응답이 비면 휴장일로 보고 건너뜁니다.
- `STOCK_PERSIST = True`이면 `(stock_code, base_dt)`가 이미 있는 날은 API를 호출하지 않습니다. 없는 날은 upsert합니다.
- `False`이면 DB에 쓰지 않고 수집 결과만 반환합니다.
- 이번에 수집한 시세는 `data/stock_price_{STOCK_START_DT}_{STOCK_END_DT}.csv` 한 파일로 저장합니다.

## 상관행렬 적재

`scripts/run/stock_corr_matrix.py`의 날짜는 `YYYY-MM-DD`입니다. 시작일과 종료일을 모두 포함합니다. 시세 적재 뒤에 실행합니다.

```bash
python scripts/run/stock_corr_matrix.py
```

`source.stock_price` 전 행과 yfinance KOSPI(`^KS11`)로 아래 두 지표를 만듭니다.

| `metric_type` | 내용 |
|---------------|------|
| `return_corr_matrix` | 일간 수익률 상관 |
| `standardized_beta_matrix` | KOSPI 대비 표준화 베타 |

적재는 `source.stock_corr_matrix`를 비운 뒤 다시 채웁니다. 같은 출발·도착·지표당 한 행이며 자기 자신 쌍은 넣지 않습니다.

관계 엣지는 시세 적재 뒤에 실행합니다. 시작일과 창은 `scripts/run/edge_relates_to.py`에서 수정합니다.

```bash
python scripts/run/edge_relates_to.py
```

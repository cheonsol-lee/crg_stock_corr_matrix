# pipeline

KRX 전종목 일별 시세와 종목 간 상관행렬을 만든다. 실행은 프로젝트 루트에서 `scripts/run` 으로 한다. 기본 시세·상관행렬 스크립트는 `data/` CSV만 남긴다.

## 디렉터리

| 경로 | 역할 |
|------|------|
| `collection/main.py` | 개장일 시세 적재. 기간은 `scripts/run/stock_price.py`에서 수정 |
| `collection/stock_price.py` | data.krx 수집, `source.stock_price` 조회·저장 |
| `analysis/main.py` | 상관행렬·관계 엣지 적재 |
| `analysis/stock_corr_matrix.py` | 시세 CSV로 수익률 상관(`return_corr`)을 계산해 CSV로 저장 |
| `analysis/edge_relates_to.py` | 시세 상관을 `graph.edge_relates_to`에 적재 |
| `../db/ddl/` | `stock_price`, `stock_corr_matrix`, `edge_relates_to` DDL |

## 준비

`.env.example`을 복사해 프로젝트 루트의 `.env`로 저장합니다. DB 접속(`DB_PROFILE` 포함)과 data.krx 로그인 `KRX_ID`, `KRX_PW`가 필요합니다.

## 시세 적재

`scripts/run/stock_price.py`의 날짜는 `YYYYMMDD`입니다. 시작일과 종료일을 모두 포함합니다.

```bash
python scripts/run/stock_price.py
```

- data.krx `MDCSTAT01501`로 전 시장(KOSPI·KOSDAQ·KONEX) 일별 시세를 받습니다.
- 토·일은 건너뛰고, 응답이 비면 휴장일로 보고 건너뜁니다.
- `PERSIST = False`라서 DB를 조회하거나 저장하지 않습니다. 수집한 시세는 `data/stock_price_{START_DATE}_{END_DATE}.csv` 한 파일로만 저장합니다.

## 상관행렬

`scripts/run/stock_corr_matrix.py`의 `START_DATE`, `END_DATE`는 `YYYYMMDD`입니다. 시작일과 종료일을 모두 포함합니다. 같은 이름의 시세 파일이 `data`에 있어야 합니다.

```bash
python scripts/run/stock_corr_matrix.py
```

`data/stock_price_{START_DATE}_{END_DATE}.csv`의 일간 수익률 상관만 만듭니다. `metric_type`은 `return_corr`입니다. DB는 읽지도 쓰지도 않습니다. 겹치는 거래일이 20일보다 적으면 해당 점수는 0으로 저장됩니다.

결과는 `data/stock_corr_matrix_{START_DATE}_{END_DATE}.csv`입니다. 컬럼은 `src_company_name`, `dst_company_name`, `src_company_id`, `dst_company_id`, `score`, `metric_type`, `collected_at`입니다. 같은 출발·도착·지표당 한 행이며 자기 자신 쌍은 넣지 않습니다.

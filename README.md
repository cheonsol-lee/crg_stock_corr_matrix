# crg_stock_corr_matrix

KRX 전종목 일별 시세를 모아 수익률 상관행렬을 만든다.

디렉터리 구성은 `crg_pipeline`과 같다. 패키지는 `src/crg_stock_corr_matrix`이고, 실행은 `scripts/run`이다.

```text
src/crg_stock_corr_matrix/
├── pipeline/
│   ├── collection/     일별 시세 수집. 진입점 main.py
│   └── analysis/       상관행렬 · 관계 엣지. 진입점 main.py
├── common/             로그(log) · LLM 응답 파싱(llm)
├── db/                 DDL · 접속(setting)
├── config/             설정 · 로그 · 모델 설정
└── evaluation/         평가 자리. 아직 비어 있다
scripts/run/            시세 CSV · 상관행렬 CSV
tests/data_info.ipynb   START_DATE · END_DATE 로 data CSV 조회
```

## 설치

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -e .
pip install -r requirements.txt
```

`requirements.txt`에는 노트북 커널용 `ipykernel`이 들어 있다.

`.env.example`을 복사해 프로젝트 루트의 `.env`로 저장하고 값을 채운다. `.env`는 Git에 올리지 않는다. DB 접속(`DB_SERVER_<이름>`, `DB_PROFILE`)과 data.krx 로그인 `KRX_ID`, `KRX_PW`가 필요하다.

## 실행

기간은 각 스크립트의 `__main__`에서 고친다. 시세·상관행렬 날짜는 `YYYYMMDD`이고 시작일과 종료일을 모두 포함한다. 하는 일은 [`pipeline/README.md`](src/crg_stock_corr_matrix/pipeline/README.md)에 있다.

```bash
python scripts/run/stock_price.py
python scripts/run/stock_corr_matrix.py
```

- `stock_price.py`는 data.krx 전 시장 일별 시세를 `data/stock_price_{START_DATE}_{END_DATE}.csv`로 저장한다. 기본 `PERSIST = False`라 이 CSV만 남긴다.
- `stock_corr_matrix.py`는 같은 기간의 시세 CSV로 일간 수익률 상관을 계산한다. `metric_type`은 `return_corr`뿐이다. 결과는 `data/stock_corr_matrix_{START_DATE}_{END_DATE}.csv`이고 DB는 쓰지 않는다.

`tests/data_info.ipynb`는 `START_DATE`, `END_DATE`에 맞는 두 CSV를 `stock_price_df`, `stock_corr_matrix_df`로 읽는다.

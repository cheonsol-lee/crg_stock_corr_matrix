# crg_stock_corr_matrix

KRX 전종목 일별 시세를 모아 수익률 상관행렬과 관계 엣지를 PostgreSQL에 쌓는다.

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
scripts/run/            시세 적재 · 상관행렬 · 관계 엣지
notebooks/              시세·상관 확인용 노트북
```

## 설치

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -e .
```

프로젝트 루트의 `.env`를 쓴다. DB 접속(`DB_PROFILE`)과 data.krx 로그인 `KRX_ID`, `KRX_PW`가 필요하다.

## 실행

기간은 각 스크립트의 `__main__`에서 고친다. 하는 일은 [`pipeline/README.md`](src/crg_stock_corr_matrix/pipeline/README.md)에 있다.

```bash
python scripts/run/stock_price.py
python scripts/run/stock_corr_matrix.py
python scripts/run/edge_relates_to.py
```

# 설정 (`config`)

실행에 필요한 환경 값과 설정 파일을 읽는다. 수집·분석 로직은 두지 않는다.

| 파일 | 역할 |
|---|---|
| `settings.py` | `.env`와 `DB_PROFILE`을 읽어 경로·데이터베이스·LLM 설정을 만든다 |
| `logging.yaml` | 로그 설정 |
| `llm_models.yaml` | 모델별 호출 설정 |

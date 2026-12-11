"""애플리케이션 설정."""

from __future__ import annotations

import os
import re
import sys
from functools import lru_cache
from pathlib import Path
from typing import TYPE_CHECKING

from dotenv import load_dotenv
from pydantic_settings import BaseSettings, SettingsConfigDict

if TYPE_CHECKING:
    from openai import OpenAI

# settings.py: src/crg_stock_corr_matrix/config/settings.py
# parents[0]=config, [1]=crg_stock_corr_matrix, [2]=src, [3]=project root
SRC_DIR = Path(__file__).resolve().parents[2]
PROJECT_ROOT = Path(__file__).resolve().parents[3]

_ENV_LOADED = False


def ensure_src_on_path() -> Path:
    """프로젝트 src 디렉터리를 sys.path에 등록합니다."""
    src = str(SRC_DIR)
    if src not in sys.path:
        sys.path.insert(0, src)
    return SRC_DIR


_DB_KEYS = ("DB_URLS", "DB_DATABASE", "DB_USER", "DB_PASSWORD")
_OLD_PROFILE_RE = re.compile(r"^DB_URLS_[A-Z0-9]+$")


def db_servers() -> dict[str, dict[str, str]]:
    """``.env``의 서버 — ``DB_SERVER_<이름>=postgresql://계정:비밀번호@호스트:포트``마다 하나. 이름(소문자) →
    ``DB_URLS``(호스트:포트) · ``DB_USER`` · ``DB_PASSWORD``. 디비는 서버마다 적지 않는다(``DB_PROFILE``이 고른다)."""
    from urllib.parse import unquote, urlsplit

    out = {}
    for key in sorted(os.environ):
        if not key.startswith("DB_SERVER_") or not os.environ[key].strip():
            continue
        u = urlsplit(os.environ[key].strip())
        if u.scheme not in ("postgresql", "postgres") or not u.hostname:
            raise ValueError(f"{key}는 postgresql://계정:비밀번호@호스트:포트 모양이어야 합니다")
        out[key[len("DB_SERVER_"):].lower()] = {
            "DB_URLS": f"{u.hostname}:{u.port or 5432}", "DB_USER": unquote(u.username or ""),
            "DB_PASSWORD": unquote(u.password or "")}
    return out


def db_target(profile: str) -> dict[str, str]:
    """``서버/디비``(예: ``local/dev4``) → 접속 네 값(``DB_URLS`` · ``DB_DATABASE`` · ``DB_USER`` · ``DB_PASSWORD``)."""
    server, _, database = (profile or "").strip().partition("/")
    servers = db_servers()
    if not database or not server:
        raise ValueError(f"DB_PROFILE은 서버/디비 모양이어야 합니다(예: local/dev4): {profile!r}")
    if server.lower() not in servers:
        raise ValueError(f"DB_PROFILE의 서버 {server!r}가 .env에 없습니다(DB_SERVER_{server.upper()}). "
                         f"있는 서버: {', '.join(servers) or '없음'}")
    return {**servers[server.lower()], "DB_DATABASE": database.strip()}


def _apply_db_profile() -> None:
    """``DB_PROFILE``(``서버/디비``)로 DB 접속 정보를 정한다.

    ``common.db.postgres.settings_from_env()``가 ``Settings``를 거치지 않고 ``os.getenv("DB_URLS")`` 등을 직접 읽으므로,
    pydantic 필드가 아니라 ``os.environ`` 자체를 덮어써야 두 경로(Settings / os.getenv) 모두에 반영된다.
    ``DB_PROFILE``이 비어 있으면 ``DB_URLS`` 등을 그대로 쓴다. 디비마다 네 값을 적던 옛 프로필(``DB_URLS_<이름>``)은
    받지 않는다 — 남아 있으면 바꾸는 법을 알린다.
    """
    old = sorted(k for k in os.environ if _OLD_PROFILE_RE.match(k))
    if old:
        raise ValueError(f".env의 옛 디비 프로필({', '.join(old)})은 받지 않습니다 — 서버마다 한 줄 "
                         "DB_SERVER_<이름>=postgresql://계정:비밀번호@호스트:포트로 적고, DB_PROFILE=서버/디비로 고릅니다"
                         "(.env.example 참고)")
    profile = (os.getenv("DB_PROFILE") or "").strip()
    if profile:
        os.environ.update(db_target(profile))


def load_project_env(*, override: bool = False) -> Path:
    """.env를 ``os.environ``에 로드한다.

    pydantic Settings만으로는 ``os.getenv``를 쓰는 외부 라이브러리(pykrx 등)에
    값이 전달되지 않으므로, 프로세스 환경에도 주입한다. 로드 직후 ``DB_PROFILE``
    기준으로 DB 접속 정보를 스위칭한다(``_apply_db_profile`` 참고).
    """
    global _ENV_LOADED
    env_path = PROJECT_ROOT / ".env"
    if not _ENV_LOADED or override:
        load_dotenv(env_path, override=override)
        _apply_db_profile()
        _ENV_LOADED = True
    return env_path


class Settings(BaseSettings):
    """환경 변수 기반 설정."""

    model_config = SettingsConfigDict(
        env_file=str(PROJECT_ROOT / ".env"),
        env_file_encoding="utf-8",
        extra="ignore",
    )

    log_level: str = "INFO"
    database_url: str = "postgresql://user:password@localhost:5432/hannah_dev"
    db_profile: str = "local"
    db_urls: str = "127.0.0.1:5432"
    db_database: str = "hannah_dev"
    db_schema_1: str = "public"
    db_schema_2: str = "public"
    db_database_backup: str = ""
    db_schema_1_backup: str = "public"
    db_user: str = "postgres"
    db_password: str = "postgres"

    # LLM provider: openai | groq | openrouter (OpenAI SDK 호환) | anthropic
    llm_provider: str = "openai"

    openai_api_key: str = ""
    openai_model: str = "gpt-4o-mini"
    openai_base_url: str = "https://api.openai.com/v1"

    anthropic_api_key: str = ""
    anthropic_model: str = "claude-sonnet-4-5"

    groq_api_key: str = ""
    groq_model: str = "openai/gpt-oss-20b"
    groq_base_url: str = "https://api.groq.com/openai/v1"

    openrouter_api_key: str = ""
    openrouter_model: str = "qwen/qwen3.8-flash"
    openrouter_base_url: str = "https://openrouter.ai/api/v1"

    # 사내 프록시 self-signed 인증서 대응 (False면 SSL 검증 생략)
    llm_verify_ssl: bool = True
    llm_timeout_seconds: float = 120.0

    # LLM 입력/병렬 최적화 (토큰·대기시간 단축)
    openai_max_section_chars: int = 6_000
    openai_max_total_chars: int = 36_000
    openai_chunk_chars: int = 12_000
    openai_max_workers: int = 4
    openai_max_tokens: int = 16_384
    data_dir: str = "./data"
    checkpoint_dir: str = "./checkpoints"
    dart_api_key: str = ""

    # data.krx.co.kr (os.environ에도 load_project_env로 주입됨)
    krx_id: str = ""
    krx_pw: str = ""

    # 뉴스 수집 동시 작업 수
    crawl_workers: int = 8

    @property
    def postgres_dsn(self) -> str:
        """DB_URLS 기반 Postgres DSN을 구성합니다."""
        host = self.db_urls
        port = "5432"
        if ":" in self.db_urls:
            host, port = self.db_urls.rsplit(":", 1)

        return (
            f"host={host} "
            f"port={port} "
            f"dbname={self.db_database} "
            f"user={self.db_user} "
            f"password={self.db_password}"
        )

    @property
    def postgres_backup_dsn(self) -> str:
        """백업 DB_URLS 기반 Postgres DSN을 구성합니다."""
        host = self.db_urls
        port = "5432"
        if ":" in self.db_urls:
            host, port = self.db_urls.rsplit(":", 1)

        database = (self.db_database_backup or "").strip() or self.db_database
        return (
            f"host={host} "
            f"port={port} "
            f"dbname={database} "
            f"user={self.db_user} "
            f"password={self.db_password}"
        )

    @property
    def llm_provider_name(self) -> str:
        """정규화된 LLM 공급자 이름."""
        name = (self.llm_provider or "openai").strip().lower()
        if name not in {"openai", "groq", "openrouter", "anthropic"}:
            raise ValueError(
                f"지원하지 않는 LLM_PROVIDER={self.llm_provider!r}. "
                "openai, groq, openrouter 또는 anthropic 만 허용됩니다."
            )
        return name

    @property
    def llm_api_key(self) -> str:
        """활성 LLM 공급자의 API 키."""
        if self.llm_provider_name == "groq":
            return self.groq_api_key or ""
        if self.llm_provider_name == "anthropic":
            return self.anthropic_api_key or ""
        if self.llm_provider_name == "openrouter":
            return self.openrouter_api_key or ""
        return self.openai_api_key or ""

    @property
    def llm_model(self) -> str:
        """활성 LLM 공급자의 모델명."""
        if self.llm_provider_name == "groq":
            return self.groq_model or "openai/gpt-oss-20b"
        if self.llm_provider_name == "anthropic":
            return self.anthropic_model or "claude-sonnet-4-5"
        if self.llm_provider_name == "openrouter":
            return self.openrouter_model or "qwen/qwen3.8-flash"
        return self.openai_model or "gpt-4o-mini"

    @property
    def llm_base_url(self) -> str:
        """활성 LLM 공급자의 OpenAI-compatible base URL. SDK가 `/chat/completions`를 붙이므로, 환경 값에 끝점까지
        적혀 있으면 떼어 낸다."""
        if self.llm_provider_name == "groq":
            url = self.groq_base_url or "https://api.groq.com/openai/v1"
        elif self.llm_provider_name == "openrouter":
            url = self.openrouter_base_url or "https://openrouter.ai/api/v1"
        else:
            url = self.openai_base_url or "https://api.openai.com/v1"
        url = url.rstrip("/")
        return url[: -len("/chat/completions")] if url.endswith("/chat/completions") else url

    def for_provider(self, provider: str | None) -> "Settings":
        """공급자만 바꾼 설정 — 키 · 주소 · 기본 모델이 그 공급자 것으로 바뀐다. None이면 그대로."""
        return self if not provider else self.model_copy(update={"llm_provider": provider})

    def llm_missing_key_message(self) -> str:
        if self.llm_provider_name == "groq":
            return "GROQ_API_KEY가 설정되어 있지 않습니다. (LLM_PROVIDER=groq)"
        if self.llm_provider_name == "anthropic":
            return "ANTHROPIC_API_KEY가 설정되어 있지 않습니다. (LLM_PROVIDER=anthropic)"
        if self.llm_provider_name == "openrouter":
            return "OPENROUTER_API_KEY가 설정되어 있지 않습니다. (LLM_PROVIDER=openrouter)"
        return "OPENAI_API_KEY가 설정되어 있지 않습니다."


def get_llm_client(settings: Settings | None = None) -> OpenAI:
    """이 프로젝트는 LLM 클라이언트를 만들지 않는다."""
    raise RuntimeError("이 프로젝트는 LLM 클라이언트를 포함하지 않습니다.")


@lru_cache
def get_settings() -> Settings:
    load_project_env()
    return Settings()


LLM_MODELS_YAML = Path(__file__).resolve().parent / "llm_models.yaml"
_KEEP = object()  # 목록에 없는 모델: 호출이 넘긴 값을 그대로 쓴다
INSTRUCTOR_MODES = ("json_schema", "tools", "tools_strict", "json", "anthropic_tools", "anthropic_json")


@lru_cache(maxsize=1)
def _model_tables() -> dict[str, tuple[tuple[str, object], ...]]:
    """`llm_models.yaml`의 표들을 {표 이름: ((이름 패턴, 값), …)}로, 적힌 순서 그대로 읽고 값을 검사한다."""
    import yaml

    with LLM_MODELS_YAML.open(encoding="utf-8") as fp:
        doc = yaml.safe_load(fp) or {}
    tables = {}
    for name in ("temperature", "instructor_mode", "reasoning_effort", "extra_body"):
        rules = []
        for pattern, value in (doc.get(name) or {}).items():
            if name == "temperature" and value is not None and not isinstance(value, (int, float)):
                raise ValueError(f"{LLM_MODELS_YAML.name}: {pattern}의 temperature는 숫자나 null이어야 합니다: {value!r}")
            if name == "extra_body" and not isinstance(value, dict):
                raise ValueError(f"{LLM_MODELS_YAML.name}: {pattern}의 extra_body는 객체여야 합니다: {value!r}")
            if name == "instructor_mode" and value not in INSTRUCTOR_MODES:
                raise ValueError(f"{LLM_MODELS_YAML.name}: {pattern}의 instructor_mode는 {INSTRUCTOR_MODES} 중 하나: {value!r}")
            rules.append((str(pattern), float(value) if name == "temperature" and value is not None else value))
        tables[name] = tuple(rules)
    return tables


@lru_cache(maxsize=1)
def model_choices() -> dict[str, list[str]]:
    """`llm_models.yaml`의 `choices` — 공급자마다 실행 화면에 보일 모델 이름. 적힌 순서 그대로."""
    import yaml

    with LLM_MODELS_YAML.open(encoding="utf-8") as fp:
        doc = yaml.safe_load(fp) or {}
    return {str(p): [str(m) for m in (models or [])] for p, models in (doc.get("choices") or {}).items()}


def model_provider(model: str | None) -> str | None:
    """모델 이름으로 공급자를 정한다 — `choices`에 적힌 공급자, 없으면 이름 모양(claude* → anthropic, gpt-* · o숫자 →
    openai, 조직/모델 → openrouter). 정할 수 없으면 None(환경의 LLM_PROVIDER를 쓴다)."""
    from fnmatch import fnmatchcase

    m = (model or "").strip()
    if not m:
        return None
    for provider, models in model_choices().items():
        if m in models:
            return provider
    for pattern, provider in (("claude*", "anthropic"), ("gpt-*", "openai"), ("o[0-9]*", "openai"), ("*/*", "openrouter")):
        if fnmatchcase(m, pattern):
            return provider
    return None


def model_setting(table: str, model: str | None, default=None):
    """`llm_models.yaml`의 `table`에서 `model`에 처음 맞는 패턴의 값. 맞는 것이 없으면 `default`."""
    from fnmatch import fnmatchcase

    for pattern, value in _model_tables()[table]:
        if model and fnmatchcase(model, pattern):
            return value
    return default


def model_temperature(model: str | None, requested: float | None) -> float | None:
    """`model`에 실제로 보낼 temperature. None이면 temperature를 보내지 않는다.

    `llm_models.yaml`에서 처음 맞는 패턴의 값을 쓰고, 맞는 패턴이 없으면 `requested`를 돌려준다.
    """
    value = model_setting("temperature", model, _KEEP)
    return requested if value is _KEEP else value


def model_instructor_mode(model: str | None) -> str:
    """`model`을 부를 instructor 방식. 환경 변수 `LLM_INSTRUCTOR_MODE`가 있으면 그것(실험용)."""
    env = os.getenv("LLM_INSTRUCTOR_MODE", "").strip().lower()
    if env:
        if env not in INSTRUCTOR_MODES:
            raise ValueError(f"LLM_INSTRUCTOR_MODE는 {INSTRUCTOR_MODES} 중 하나여야 합니다: {env!r}")
        return env
    return model_setting("instructor_mode", model, "json_schema")


def model_extra_body(model: str | None) -> dict:
    """`model`의 요청 본문에 합칠 인자(`llm_models.yaml`의 extra_body). 적지 않은 모델은 빈 객체.
    환경 변수 `LLM_EXTRA_BODY`는 호출 때 이 위에 합친다(llm.client)."""
    import copy

    return copy.deepcopy(model_setting("extra_body", model, {}))


def model_reasoning_effort(model: str | None) -> str | None:
    """`model`에 보낼 reasoning_effort. 환경 변수 `LLM_REASONING_EFFORT`가 있으면 그것. 없으면 보내지 않는다."""
    env = os.getenv("LLM_REASONING_EFFORT", "").strip()
    return env or model_setting("reasoning_effort", model)

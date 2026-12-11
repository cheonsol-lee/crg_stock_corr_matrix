"""로그와 경과 시간.

수집이 쓰는 파일 로그와, 파이프라인 실행이 쓰는 보고서 라벨 로그를 한곳에 둔다.
"""

from __future__ import annotations

import logging
import logging.config
import os
import re
import sys
import threading
import warnings
from collections.abc import Callable
from datetime import date, datetime
from functools import wraps
from pathlib import Path
import time
from typing import Any, TypeVar, overload

import yaml
from urllib3.exceptions import InsecureRequestWarning

from crg_stock_corr_matrix.config.settings import (
    PROJECT_ROOT,
    ensure_src_on_path,
    get_settings,
    load_project_env,
)

PIPELINE_LOGGER = logging.getLogger("crg_stock_corr_matrix.pipeline")

_LOGGING_YAML = Path(__file__).resolve().parents[2] / "config" / "logging.yaml"
_configured = False
_daily_log_date: str | None = None
_daily_log_handler: logging.Handler | None = None
_terminal_capture = False
_terminal_log_file: Path | None = None
_saved_streams: tuple[Any, Any, Any, Any] | None = None

# .env에서 로그 파일에 남기면 안 되는 값. 키·토큰·비밀번호.
_SENSITIVE_KEY = re.compile(
    r"(api[_-]?key|auth[_-]?key|secret|token|password|passwd|(?:^|_)(?:pw|pwd|key)(?:_|$))",
    re.IGNORECASE,
)
_REDACTED = "***"
_MIN_SECRET_LEN = 6


class FlushingDailyFileHandler(logging.FileHandler):
    """``logs/{YYYYMMDD}.log`` 에 기록하고, 날짜가 바뀌면 새 파일로 전환한다."""

    def __init__(
        self,
        filename: str,
        mode: str = "a",
        encoding: str | None = "utf-8",
        delay: bool = False,
        errors: str | None = None,
        **_ignored: Any,
    ) -> None:
        path = Path(filename)
        self._log_dir = path.parent if path.suffix else path
        self._log_dir.mkdir(parents=True, exist_ok=True)
        self._current_date = date.today()
        dated = self._dated_path(self._current_date)
        super().__init__(
            str(dated),
            mode=mode,
            encoding=encoding,
            delay=delay,
            errors=errors,
        )

    def _dated_path(self, day: date) -> Path:
        return self._log_dir / f"{day.strftime('%Y%m%d')}.log"

    def emit(self, record: logging.LogRecord) -> None:
        if _same_captured_file(getattr(self, "baseFilename", None)):
            return
        today = date.today()
        if today != self._current_date:
            self._rollover(today)
        super().emit(record)
        _fsync_handler(self)

    def _rollover(self, today: date) -> None:
        new_path = self._dated_path(today)
        self.acquire()
        try:
            if self.stream:
                self.flush()
                self.stream.close()
                self.stream = None
            self.baseFilename = os.path.abspath(str(new_path))
            self._current_date = today
            if not self.delay:
                self.stream = self._open()
        finally:
            self.release()


class FlushingTimedRotatingFileHandler(FlushingDailyFileHandler):
    """하위 호환 별칭. 실제 파일명은 ``logs/{YYYYMMDD}.log``."""


class FlushingFileHandler(logging.FileHandler):
    """레코드마다 flush·fsync 해서 중단 직전까지 파일에 남긴다."""

    def emit(self, record: logging.LogRecord) -> None:
        if _same_captured_file(getattr(self, "baseFilename", None)):
            return
        super().emit(record)
        _fsync_handler(self)


def _fsync_handler(handler: logging.Handler) -> None:
    try:
        handler.flush()
    except Exception:
        return
    stream = getattr(handler, "stream", None)
    fileno = getattr(stream, "fileno", None)
    if not callable(fileno):
        return
    try:
        os.fsync(fileno())
    except Exception:
        return


def flush_all_log_handlers() -> None:
    """열려 있는 로그 핸들러를 디스크에 반영한다."""
    loggers = [logging.getLogger()]
    loggers.extend(
        logging.getLogger(name)
        for name in logging.root.manager.loggerDict
    )
    seen: set[int] = set()
    for logger in loggers:
        for handler in getattr(logger, "handlers", []):
            handler_id = id(handler)
            if handler_id in seen:
                continue
            seen.add(handler_id)
            _fsync_handler(handler)


def setup_logging(level: str | None = None, force: bool = False) -> None:
    """``config/logging.yaml`` 기반 로깅을 초기화합니다."""
    global _configured

    ensure_src_on_path()
    load_project_env()

    if _configured and not force:
        return

    settings = get_settings()
    if _LOGGING_YAML.is_file():
        with _LOGGING_YAML.open(encoding="utf-8") as fp:
            config = yaml.safe_load(fp)
        log_dir = PROJECT_ROOT / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        daily_log = get_daily_log_path(log_dir=log_dir)
        for handler in (config.get("handlers") or {}).values():
            filename = handler.get("filename")
            if filename:
                handler["filename"] = str(daily_log)
        logging.config.dictConfig(config)
    else:
        root_level = (level or "WARNING").upper()
        logging.basicConfig(
            level=getattr(logging, root_level, logging.WARNING),
            format="%(asctime)s | %(message)s",
            force=True,
        )

    if (settings.log_level or "").upper() == "DEBUG":
        PIPELINE_LOGGER.setLevel(logging.DEBUG)

    if level:
        logging.getLogger().setLevel(getattr(logging, level.upper(), logging.WARNING))

    warnings.simplefilter("ignore", InsecureRequestWarning)
    _configured = True


def get_daily_log_path(*, log_dir: Path | str | None = None) -> Path:
    """오늘 날짜 기준 ``{yyyymmdd}.log`` 경로를 반환한다."""
    base = Path(log_dir) if log_dir is not None else PROJECT_ROOT / "logs"
    return base / f"{date.today().strftime('%Y%m%d')}.log"


def _same_captured_file(base_filename: str | None) -> bool:
    """터미널을 날짜 로그에 복사 중이면, 같은 파일에 로거가 한 번 더 쓰지 않는다."""
    if not _terminal_capture or not base_filename or _terminal_log_file is None:
        return False
    try:
        return Path(base_filename).resolve() == _terminal_log_file.resolve()
    except OSError:
        return False


def secret_values(env_file: Path | None = None) -> list[str]:
    """``.env``에서 키·토큰·비밀번호 값만 모은다. 짧은 값은 로그 문장과 겹치므로 빼지 않는다."""
    path = env_file if env_file is not None else PROJECT_ROOT / ".env"
    if not path.is_file():
        return []
    found: list[str] = []
    for raw in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.lower().startswith("export "):
            line = line[7:].strip()
        name, _, value = line.partition("=")
        name = name.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        else:
            value = value.split(" #", 1)[0].strip()
        if not _SENSITIVE_KEY.search(name) or len(value) < _MIN_SECRET_LEN:
            continue
        found.append(value)
    found.sort(key=len, reverse=True)
    return found


def redact_secrets(text: str, secrets: list[str] | None = None) -> str:
    """문자열 안의 비밀 값을 ``***``로 바꾼다."""
    cleaned = text
    for secret in secrets if secrets is not None else secret_values():
        if secret and secret in cleaned:
            cleaned = cleaned.replace(secret, _REDACTED)
    return cleaned


class _DailyLogFile:
    """``logs/{YYYYMMDD}.log``에 이어 쓴다. 날짜가 바뀌면 파일을 갈아탄다."""

    def __init__(self, log_dir: Path, secrets: list[str]) -> None:
        self._dir = log_dir
        self._secrets = secrets
        self._day: date | None = None
        self._file: Any = None
        self._lock = threading.Lock()
        self._dir.mkdir(parents=True, exist_ok=True)
        self._open(date.today())

    def _open(self, day: date) -> None:
        global _terminal_log_file
        path = self._dir / f"{day.strftime('%Y%m%d')}.log"
        self._file = path.open("a", encoding="utf-8", errors="replace")
        self._day = day
        _terminal_log_file = path

    @property
    def path(self) -> Path:
        assert self._day is not None
        return self._dir / f"{self._day.strftime('%Y%m%d')}.log"

    def write(self, text: str) -> None:
        cleaned = redact_secrets(text, self._secrets)
        with self._lock:
            today = date.today()
            if today != self._day:
                if self._file is not None:
                    self._file.flush()
                    self._file.close()
                self._open(today)
            self._file.write(cleaned)
            self._file.flush()
            if "\n" in cleaned:
                try:
                    os.fsync(self._file.fileno())
                except OSError:
                    return

    def close(self) -> None:
        with self._lock:
            if self._file is not None:
                self._file.flush()
                self._file.close()
                self._file = None


class _TerminalTee:
    """터미널에는 그대로 보내고, 날짜 로그에는 비밀 값을 뺀 뒤 남긴다."""

    def __init__(self, stream: Any, daily: _DailyLogFile, *, owns_file: bool) -> None:
        self._stream = stream
        self._daily = daily
        self._owns_file = owns_file
        self._crg_terminal_tee = True

    def write(self, data: str) -> int:
        text = data if isinstance(data, str) else str(data)
        self._stream.write(text)
        try:
            self._daily.write(text)
        except Exception:
            return len(text)
        return len(text)

    def flush(self) -> None:
        self._stream.flush()

    def isatty(self) -> bool:
        return self._stream.isatty()

    def fileno(self) -> int:
        return self._stream.fileno()

    @property
    def encoding(self) -> str:
        return getattr(self._stream, "encoding", None) or "utf-8"

    def writable(self) -> bool:
        return True

    def close(self) -> None:
        if self._owns_file:
            self._daily.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stream, name)


def capture_terminal_log(
    *,
    log_dir: Path | str | None = None,
    env_file: Path | None = None,
) -> Path:
    """stdout·stderr를 ``logs/{YYYYMMDD}.log``에 누적한다.

    터미널 출력은 바꾸지 않는다. 파일에는 ``.env``의 키·토큰·비밀번호를 남기지 않는다.
    """
    global _terminal_capture, _terminal_log_file, _saved_streams

    if getattr(sys.stdout, "_crg_terminal_tee", False):
        return _terminal_log_file or get_daily_log_path(log_dir=log_dir)

    if env_file is None:
        load_project_env()
    directory = Path(log_dir) if log_dir is not None else PROJECT_ROOT / "logs"
    daily = _DailyLogFile(directory, secret_values(env_file))
    command = redact_secrets(" ".join(sys.argv), daily._secrets)
    started = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    if daily.path.exists() and daily.path.stat().st_size:
        daily.write(f"\n===== {started} {command} =====\n")
    else:
        daily.write(f"===== {started} {command} =====\n")

    stdout_tee = _TerminalTee(sys.stdout, daily, owns_file=True)
    stderr_tee = _TerminalTee(sys.stderr, daily, owns_file=False)
    _saved_streams = (sys.stdout, sys.stderr, stdout_tee, stderr_tee)
    sys.stdout = stdout_tee
    sys.stderr = stderr_tee
    _terminal_capture = True
    _terminal_log_file = daily.path
    return daily.path


def restore_terminal_log() -> None:
    """``capture_terminal_log``가 갈아 끼운 스트림을 되돌린다."""
    global _terminal_capture, _terminal_log_file, _saved_streams
    saved = _saved_streams
    if saved is not None:
        original_out, original_err, stdout_tee, stderr_tee = saved
        sys.stdout = original_out
        sys.stderr = original_err
        stdout_tee.close()
        stderr_tee.close()
    _saved_streams = None
    _terminal_capture = False
    _terminal_log_file = None


def _find_handler_for_path(log_path: Path) -> logging.Handler | None:
    """이미 같은 파일로 열려 있는 핸들러가 있으면 재사용한다."""
    target = log_path.resolve()
    loggers = [logging.getLogger(), PIPELINE_LOGGER]
    loggers.extend(
        logging.getLogger(name)
        for name in logging.root.manager.loggerDict
    )
    seen: set[int] = set()
    for logger in loggers:
        for handler in getattr(logger, "handlers", []):
            handler_id = id(handler)
            if handler_id in seen:
                continue
            seen.add(handler_id)
            base = getattr(handler, "baseFilename", None)
            if base and Path(base).resolve() == target:
                return handler
    return None


def setup_daily_file_logging(
    *,
    log_dir: Path | str | None = None,
    level: int = logging.INFO,
) -> Path:
    """실행 로그를 ``logs/{yyyymmdd}.log`` 에 append로 기록한다.

    동일 날짜 파일이 있으면 이어 쓰고, 날짜가 바뀌면 새 파일 핸들러로 교체한다.
    """
    global _daily_log_date, _daily_log_handler

    setup_logging()
    log_path = get_daily_log_path(log_dir=log_dir)
    log_path.parent.mkdir(parents=True, exist_ok=True)
    today = log_path.stem
    resolved = log_path.resolve()

    root = logging.getLogger()
    existing = _find_handler_for_path(resolved)
    if existing is not None:
        _daily_log_handler = existing
        _daily_log_date = today
        return log_path

    if (
        _daily_log_handler is not None
        and _daily_log_date == today
        and _daily_log_handler in root.handlers
    ):
        return log_path

    if _daily_log_handler is not None:
        if _daily_log_handler in root.handlers:
            root.removeHandler(_daily_log_handler)
        if _daily_log_handler in PIPELINE_LOGGER.handlers:
            PIPELINE_LOGGER.removeHandler(_daily_log_handler)
        _daily_log_handler.close()
        _daily_log_handler = None

    handler = FlushingFileHandler(log_path, mode="a", encoding="utf-8")
    handler.setLevel(level)
    handler.setFormatter(
        logging.Formatter("%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    )
    root.addHandler(handler)
    PIPELINE_LOGGER.addHandler(handler)

    _daily_log_handler = handler
    _daily_log_date = today
    return log_path


def with_daily_file_log(func: Callable[..., Any]) -> Callable[..., Any]:
    """함수 실행 중 로그를 ``logs/{yyyymmdd}.log`` 에 누적 기록하는 decorator."""

    @wraps(func)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        log_path = setup_daily_file_logging()
        PIPELINE_LOGGER.info(
            "==== %s start (file=%s) ====",
            func.__name__,
            log_path.name,
        )
        try:
            return func(*args, **kwargs)
        except Exception:
            PIPELINE_LOGGER.exception("==== %s failed ====", func.__name__)
            raise
        finally:
            PIPELINE_LOGGER.info("==== %s end ====", func.__name__)
            # 파일에 바로 반영
            if _daily_log_handler is not None:
                _daily_log_handler.flush()

    return wrapper


def format_elapsed_hms(elapsed_seconds: float) -> str:
    """초 단위 경과 시간을 HH:MM:SS 문자열로 변환한다."""
    total = max(0, int(elapsed_seconds))
    hours = total // 3600
    minutes = (total % 3600) // 60
    seconds = total % 60
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def log_graph_node(func: Callable[..., Any]) -> Callable[..., Any]:
    """Node 시작/완료는 남기지 않고, 예외만 error로 기록한다."""

    @wraps(func)
    def wrapper(self: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            return func(self, *args, **kwargs)
        except Exception:
            PIPELINE_LOGGER.exception("✖ %s 실행 중 오류", type(self).__name__)
            raise

    return wrapper


def format_corp_progress(*, corp_code: str = "", corp_name: str = "") -> str:
    """로그용 회사 표기. 이름이 있으면 이름을 앞에 둔다."""
    code = str(corp_code or "").strip()
    name = str(corp_name or "").strip()
    if name and code:
        return f"{name} ({code})"
    return name or code or "-"


def format_corp_error_context(
    *,
    corp_code: str = "",
    corp_name: str = "",
    rcept_no: str = "",
) -> str:
    """DART 수집 오류 로그용 회사·접수번호 표기."""
    code = str(corp_code or "").strip()
    name = str(corp_name or "").strip()
    rcept = str(rcept_no or "").strip()
    if rcept.lower() in {"", "nan", "none", "null"}:
        rcept = ""
    parts: list[str] = []
    if name:
        parts.append(f"corp_name={name}")
    if code:
        parts.append(f"corp_code={code}")
    if rcept:
        parts.append(f"rcept_no={rcept}")
    return ", ".join(parts) or "-"


def log_corp_progress(*, corp_code: str = "", corp_name: str = "") -> None:
    """현재 진행 중인 회사만 한 줄로 남긴다 (콘솔 tqdm + 파일 로그)."""
    msg = format_corp_progress(corp_code=corp_code, corp_name=corp_name)
    try:
        from tqdm import tqdm

        tqdm.write(msg)
    except Exception:  # noqa: BLE001
        print(msg, flush=True)
    PIPELINE_LOGGER.info("%s", msg)


def update_corp_tqdm(
    progress: Any,
    *,
    corp_code: str = "",
    corp_name: str = "",
    log: bool = True,
) -> None:
    """tqdm postfix는 corp_code, ``log=True``일 때만 회사명 한 줄 로그를 남긴다."""
    code = str(corp_code or "").strip()
    progress.set_postfix(corp_code=code or "-", refresh=True)
    if log:
        log_corp_progress(corp_code=code, corp_name=corp_name)



F = TypeVar("F", bound=Callable[..., Any])


@overload
def log_elapsed(func: F) -> F: ...


@overload
def log_elapsed(*, label: str | None = None) -> Callable[[F], F]: ...


def log_elapsed(
    func: F | None = None,
    *,
    label: str | None = None,
) -> F | Callable[[F], F]:
    """함수 실행 시간을 측정해 완료 시 HH:MM:SS로 출력한다.

    ``@log_elapsed`` 또는 ``@log_elapsed(label="BM25")`` 형태로 쓴다.
    """

    def decorator(fn: F) -> F:
        @wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            started = time.perf_counter()
            try:
                return fn(*args, **kwargs)
            finally:
                name = label or fn.__name__
                elapsed = format_elapsed_hms(time.perf_counter() - started)
                print(f"[{name} 완료] (총 실행시간: {elapsed})", flush=True)

        return wrapper  # type: ignore[return-value]

    if func is not None:
        return decorator(func)
    return decorator


# --- 파이프라인 실행 로그 ---

ROOT_LOGGER = "crg_stock_corr_matrix"
FORMAT = "%(asctime)s %(levelname)-5s %(label)s%(message)s"
_run_configured: dict = {}


class _LabelFilter(logging.Filter):
    """줄마다 지금 스레드가 처리 중인 보고서 라벨을 붙인다."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.label = getattr(record, "label", "") or ""
        return True


def setup(*, debug: bool | None = None, log_file: str | Path | None = None) -> Path | None:
    """`crg_stock_corr_matrix` 로거에 stdout(과 파일) 출력을 붙인다. 여러 번 불러도 한 번만 붙는다. 로그 파일 경로.

    이미 설정됐고 `debug`를 주지 않았으면 수준을 바꾸지 않는다.
    """
    if "stream" in _run_configured and debug is None:
        return Path(_run_configured["file"].baseFilename) if "file" in _run_configured else None
    level_name = "DEBUG" if debug else os.getenv("CRG_LOG_LEVEL", "INFO").upper()
    level = getattr(logging, level_name, logging.INFO)
    logger = logging.getLogger(ROOT_LOGGER)
    logger.setLevel(level)
    logger.propagate = False
    formatter = logging.Formatter(FORMAT, datefmt="%H:%M:%S")
    if "stream" not in _run_configured:
        stream = logging.StreamHandler(sys.stdout)
        stream.addFilter(_LabelFilter())
        stream.setFormatter(formatter)
        logger.addHandler(stream)
        _run_configured["stream"] = stream
    _run_configured["stream"].setLevel(level)
    if log_file and "file" not in _run_configured:
        path = Path(log_file)
        path.parent.mkdir(parents=True, exist_ok=True)
        handler = logging.FileHandler(path, encoding="utf-8")
        handler.addFilter(_LabelFilter())
        handler.setFormatter(formatter)
        logger.addHandler(handler)
        _run_configured["file"] = handler
    if "file" in _run_configured:
        _run_configured["file"].setLevel(level)
        return Path(_run_configured["file"].baseFilename)
    return None


def summarize(value, *, width: int = 60) -> str:
    """LLM 응답 같은 값을 한 줄로 — 목록은 건수, 글은 앞부분."""
    if isinstance(value, dict):
        return ", ".join(f"{k}={summarize(v, width=24)}" for k, v in value.items()) or "{}"
    if isinstance(value, list):
        return f"{len(value)}건"
    if value is None:
        return "없음"
    text = " ".join(str(value).split())
    return text if len(text) <= width else text[:width] + "…"


def clip(text, limit: int = 3000) -> str:
    """DEBUG에 남길 긴 글을 자른다."""
    text = str(text)
    return text if len(text) <= limit else text[:limit] + f" …(+{len(text) - limit}자)"

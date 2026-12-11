"""LLM 응답 파싱."""

from __future__ import annotations

import json
import re
from typing import Any


def parse_llm_json_response(raw: str) -> dict[str, Any]:
    """LLM 응답 문자열에서 JSON object 를 파싱한다."""
    text = (raw or "").strip()
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    data = json.loads(text)
    if not isinstance(data, dict):
        raise ValueError("LLM 응답이 JSON object 가 아닙니다.")
    return data

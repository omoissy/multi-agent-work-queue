"""LLM adapters. The deterministic mock is the default so everything runs offline.

Select with the environment:

* ``AGENT_QUEUE_LLM=mock`` (default)
* ``AGENT_QUEUE_LLM=openai`` plus ``AGENT_QUEUE_LLM_MODEL`` and ``AGENT_QUEUE_LLM_API_KEY``;
  optionally ``AGENT_QUEUE_LLM_BASE_URL`` for any OpenAI-compatible endpoint.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import urllib.request
from collections import Counter
from collections.abc import Mapping
from typing import Any, Protocol


class LLM(Protocol):
    def complete(self, system: str, prompt: str) -> str: ...


_STOPWORDS = frozenset(
    re.split(
        r"\s+",
        "about above after again against among because before being between could during every "
        "first from further having their there these those through under using which while "
        "within without would other should shows show study paper results result method methods "
        "approach across also both each into more most only over same some such than that then "
        "this very when where with",
    )
)


def keywords(text: str, limit: int = 3) -> list[str]:
    """Most frequent content words, ties broken alphabetically (so output is deterministic)."""
    words = [w for w in re.findall(r"[a-z]{5,}", text.lower()) if w not in _STOPWORDS]
    ranked = sorted(Counter(words).items(), key=lambda kv: (-kv[1], kv[0]))
    return [w for w, _ in ranked[:limit]]


def _first_sentence(text: str, max_chars: int = 280) -> str:
    sentence = re.split(r"(?<=[.!?])\s", text.strip(), maxsplit=1)[0]
    return sentence[:max_chars]


class MockLLM:
    """Deterministic stand-in that summarizes extractively.

    To exercise the rework loop, it returns an incomplete answer (no key terms) the first
    time it sees roughly one record in four, and a correct one once the prompt carries
    ``REVISION FEEDBACK``. Which records are affected is a pure function of the record id.
    """

    @staticmethod
    def faulty(record_id: str) -> bool:
        return int(hashlib.sha256(record_id.encode()).hexdigest()[:8], 16) % 4 == 0

    def complete(self, system: str, prompt: str) -> str:
        record_id = _field(prompt, "Record")
        abstract = _field(prompt, "Abstract")
        terms = keywords(abstract)
        if self.faulty(record_id) and "REVISION FEEDBACK" not in prompt:
            terms = []
        return json.dumps({"summary": _first_sentence(abstract), "key_terms": terms})


def _field(prompt: str, name: str) -> str:
    match = re.search(rf"^{name}: (.*)$", prompt, flags=re.MULTILINE)
    return match.group(1).strip() if match else ""


class OpenAICompatibleLLM:
    """Minimal chat-completions client using only the standard library."""

    def __init__(self, model: str, api_key: str, base_url: str = "https://api.openai.com/v1"):
        self.model = model
        self.api_key = api_key
        self.base_url = base_url.rstrip("/")

    def _post(self, body: dict[str, Any]) -> dict[str, Any]:
        request = urllib.request.Request(
            f"{self.base_url}/chat/completions",
            data=json.dumps(body).encode(),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.api_key}",
            },
        )
        with urllib.request.urlopen(request, timeout=30) as response:  # noqa: S310
            return json.load(response)

    def complete(self, system: str, prompt: str) -> str:
        payload = self._post(
            {
                "model": self.model,
                "temperature": 0,
                "messages": [
                    {"role": "system", "content": system},
                    {"role": "user", "content": prompt},
                ],
            }
        )
        return str(payload["choices"][0]["message"]["content"])


def llm_from_env(env: Mapping[str, str] | None = None) -> LLM:
    env = os.environ if env is None else env
    kind = env.get("AGENT_QUEUE_LLM", "mock").lower()
    if kind == "mock":
        return MockLLM()
    if kind == "openai":
        model = env.get("AGENT_QUEUE_LLM_MODEL")
        key = env.get("AGENT_QUEUE_LLM_API_KEY")
        if not model or not key:
            raise SystemExit("AGENT_QUEUE_LLM=openai needs AGENT_QUEUE_LLM_MODEL and API key")
        base = env.get("AGENT_QUEUE_LLM_BASE_URL", "https://api.openai.com/v1")
        return OpenAICompatibleLLM(model, key, base)
    raise SystemExit(f"unknown AGENT_QUEUE_LLM value {kind!r} (use 'mock' or 'openai')")

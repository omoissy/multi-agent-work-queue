"""Input validation: item ids and the LLM base URL."""

from __future__ import annotations

import pytest

from agent_queue import FileQueueStore
from agent_queue.errors import QueueError
from agent_queue.llm import OpenAICompatibleLLM, check_base_url, llm_from_env


@pytest.mark.parametrize("item_id", ["a", "paper-1", "x.y_z-9", "A" * 64])
def test_valid_item_ids_are_accepted(store: FileQueueStore, item_id: str) -> None:
    assert store.enqueue(item_id, "ingest", {}).id == item_id


@pytest.mark.parametrize(
    "item_id",
    [
        "paper-1\n",
        "paper-1\nextra",
        "",
        "-leading-dash",
        ".hidden",
        "../escape",
        "a/b",
        "a b",
        "A" * 65,
    ],
)
def test_invalid_item_ids_are_rejected(store: FileQueueStore, item_id: str) -> None:
    with pytest.raises(QueueError, match="invalid item id"):
        store.enqueue(item_id, "ingest", {})
    assert list((store.root / "items").iterdir()) == []


@pytest.mark.parametrize(
    "url",
    [
        "https://api.openai.com/v1",
        "https://llm.internal.example/v1/",
        "http://localhost:8080/v1",
        "http://127.0.0.1:11434/v1",
        "http://[::1]:8000/v1",
    ],
)
def test_base_url_accepts_https_and_local_http(url: str) -> None:
    assert check_base_url(url) == url.rstrip("/")


@pytest.mark.parametrize(
    "url",
    [
        "http://api.openai.com/v1",
        "http://10.0.0.5:8000/v1",
        "http://localhost.evil.example/v1",
        "http://127.0.0.1.nip.io/v1",
        "ftp://localhost/v1",
        "file:///etc/passwd",
        "https://user:pw@api.openai.com/v1",
        "not a url",
    ],
)
def test_base_url_rejects_plain_http_to_remote_hosts(url: str) -> None:
    with pytest.raises(ValueError):
        check_base_url(url)
    with pytest.raises(ValueError):
        OpenAICompatibleLLM("m", "k", url)


def test_llm_from_env_refuses_remote_http() -> None:
    with pytest.raises(SystemExit, match="https"):
        llm_from_env(
            {
                "AGENT_QUEUE_LLM": "openai",
                "AGENT_QUEUE_LLM_MODEL": "some-model",
                "AGENT_QUEUE_LLM_API_KEY": "k",
                "AGENT_QUEUE_LLM_BASE_URL": "http://api.example.com/v1",
            }
        )

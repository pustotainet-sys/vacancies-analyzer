"""Повторы временных сбоев LLM и переход к резервной модели."""

from datetime import datetime, timezone
from types import SimpleNamespace

import httpx2
import pytest
import requests
from google import genai
from google.genai import errors as genai_errors

import llm


class FakeResponse:
    def __init__(self, body, status_code=200):
        self.body = body
        self.status_code = status_code
        self.text = "error"

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(response=self)

    def json(self):
        return self.body


class FakeGeminiError(Exception):
    def __init__(self, code):
        super().__init__(f"HTTP {code}")
        self.code = code


class FakeGeminiClient:
    def __init__(self, models):
        self.models = models

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception, traceback):
        return False


def _response(model, content):
    return FakeResponse({"model": model, "choices": [{"finish_reason": "stop",
                         "message": {"content": content}}]})


def test_openrouter_retries_empty_content_twice_then_uses_next_model(monkeypatch, capsys):
    calls = []
    used_models = []
    responses = iter([_response("routed/reasoning", None) for _ in range(3)]
                     + [_response("fallback/model", '{"vacancies":[]}')])

    def fake_post(url, headers, json, timeout):
        calls.append(json["model"])
        return next(responses)

    monkeypatch.setenv("OPENROUTER_API_KEY", "test-key")
    monkeypatch.setenv("OPENROUTER_MODELS", "openrouter/auto,fallback/model")
    monkeypatch.setattr(llm.requests, "post", fake_post)
    monkeypatch.setattr(llm.time, "sleep", lambda seconds: None)

    answer = llm._chat_openrouter([{"role": "user", "content": "test"}], 0.0, 10,
                                  used_models.append)

    assert answer == '{"vacancies":[]}'
    assert calls == ["openrouter/auto"] * 3 + ["fallback/model"]
    assert used_models == ["OpenRouter: fallback/model"]
    assert "OpenRouter выбрал routed/reasoning; finish_reason=stop" in capsys.readouterr().out


def test_openrouter_only_empty_content_raises_after_three_attempts(monkeypatch):
    calls = []

    def fake_post(url, headers, json, timeout):
        calls.append(json["model"])
        return _response("routed/reasoning", None)

    monkeypatch.setenv("OPENROUTER_API_KEY", "test-key")
    monkeypatch.setenv("OPENROUTER_MODELS", "openrouter/auto")
    monkeypatch.setattr(llm.requests, "post", fake_post)
    monkeypatch.setattr(llm.time, "sleep", lambda seconds: None)

    with pytest.raises(RuntimeError, match="пустой текст от routed/reasoning"):
        llm._chat_openrouter([{"role": "user", "content": "test"}], 0.0, 10)

    assert calls == ["openrouter/auto"] * 3


def test_openrouter_permanent_400_skips_retries(monkeypatch):
    calls = []
    responses = iter([FakeResponse({}, status_code=400), _response("fallback/model", "OK")])

    def fake_post(url, headers, json, timeout):
        calls.append(json["model"])
        return next(responses)

    monkeypatch.setenv("OPENROUTER_API_KEY", "test-key")
    monkeypatch.setenv("OPENROUTER_MODELS", "openrouter/auto,fallback/model")
    monkeypatch.setattr(llm.requests, "post", fake_post)
    monkeypatch.setattr(llm.time, "sleep", lambda seconds: None)

    assert llm._chat_openrouter([{"role": "user", "content": "test"}], 0.0, 10) == "OK"
    assert calls == ["openrouter/auto", "fallback/model"]


def test_gemini_retries_503_twice_then_succeeds(monkeypatch):
    calls = []

    class FakeModels:
        def generate_content(self, model, contents, config):
            calls.append(model)
            if len(calls) < 3:
                raise FakeGeminiError(503)
            return SimpleNamespace(text="OK")

    monkeypatch.setenv("GEMINI_MODELS", "gemini/test")
    monkeypatch.setattr(genai, "Client", lambda **kwargs: FakeGeminiClient(FakeModels()))
    monkeypatch.setattr(llm.time, "sleep", lambda seconds: None)

    assert llm._chat_gemini([{"role": "user", "content": "test"}], 0.0) == "OK"
    assert calls == ["gemini/test"] * 3


def test_gemini_permanent_400_moves_to_next_model(monkeypatch):
    calls = []

    class FakeModels:
        def generate_content(self, model, contents, config):
            calls.append(model)
            if model == "gemini/blocked":
                raise FakeGeminiError(400)
            return SimpleNamespace(text="OK")

    monkeypatch.setenv("GEMINI_MODELS", "gemini/blocked,gemini/working")
    monkeypatch.setattr(genai, "Client", lambda **kwargs: FakeGeminiClient(FakeModels()))
    monkeypatch.setattr(llm.time, "sleep", lambda seconds: None)

    assert llm._chat_gemini([{"role": "user", "content": "test"}], 0.0) == "OK"
    assert calls == ["gemini/blocked", "gemini/working"]


def test_gemini_ipv4_transport_is_scoped_to_client(monkeypatch):
    client_options = []

    class FakeModels:
        def generate_content(self, model, contents, config):
            return SimpleNamespace(text="OK")

    def fake_client(**kwargs):
        client_options.append(kwargs.get("http_options"))
        return FakeGeminiClient(FakeModels())

    monkeypatch.setenv("GEMINI_MODELS", "gemini/test")
    monkeypatch.setenv("GEMINI_FORCE_IPV4", "1")
    monkeypatch.setattr(genai, "Client", fake_client)

    assert llm._chat_gemini([{"role": "user", "content": "test"}], 0.0) == "OK"
    assert len(client_options) == 1
    assert isinstance(client_options[0].httpx_client, httpx2.Client)
    assert client_options[0].httpx_client.is_closed


# --- квоты Gemini: минутный лимит против суточной квоты ------------------------
RATE_7S = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "quota", "details": [
    {"@type": "type.googleapis.com/google.rpc.QuotaFailure",
     "violations": [{"quotaId": "GenerateRequestsPerMinutePerProjectPerModel-FreeTier"}]},
    {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "7s"},
]}}
DAILY_QUOTA = {"error": {"code": 429, "status": "RESOURCE_EXHAUSTED", "message": "quota", "details": [
    {"@type": "type.googleapis.com/google.rpc.QuotaFailure",
     "violations": [{"quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier"}]},
    {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "40s"},
]}}


def _api_error(body, code=429):
    return genai_errors.ClientError(code, body)


@pytest.fixture
def gemini(monkeypatch):
    """Скрипт ответов по моделям; паузы записываются, отметки квот — свежие."""
    script = {}
    calls, sleeps = [], []

    class FakeModels:
        def generate_content(self, model, contents, config):
            calls.append(model)
            outcome = script[model].pop(0) if script.get(model) else "OK"
            if isinstance(outcome, Exception):
                raise outcome
            return SimpleNamespace(text=outcome)

    monkeypatch.setattr(llm, "_exhausted_models", llm.ExhaustedModels())
    monkeypatch.setattr(genai, "Client", lambda **kwargs: FakeGeminiClient(FakeModels()))
    monkeypatch.setattr(llm.time, "sleep", sleeps.append)
    monkeypatch.setenv("GEMINI_MODELS", "gemini/main,gemini/lite")
    return SimpleNamespace(script=script, calls=calls, sleeps=sleeps)


def _ask():
    return llm._chat_gemini([{"role": "user", "content": "test"}], 0.0)


def test_daily_quota_skips_model_until_reset(gemini):
    # Arrange
    gemini.script["gemini/main"] = [_api_error(DAILY_QUOTA)]
    # Act
    first, second = _ask(), _ask()
    # Assert
    assert (first, second) == ("OK", "OK")
    assert gemini.calls == ["gemini/main", "gemini/lite", "gemini/lite"], (
        f"исчерпанную модель вызвали снова: {gemini.calls}")
    assert gemini.sleeps == [], f"на суточной квоте не нужно ждать: {gemini.sleeps}"


def test_rate_limit_waits_and_stays_on_model(gemini):
    # Arrange
    gemini.script["gemini/main"] = [_api_error(RATE_7S), _api_error(RATE_7S), "MAIN"]
    # Act
    answer = _ask()
    # Assert
    assert answer == "MAIN", "после минутного лимита ответ должен дать та же модель"
    assert gemini.calls == ["gemini/main"] * 3, gemini.calls
    assert gemini.sleeps == [7.0, 7.0], gemini.sleeps


def test_endless_rate_limit_falls_back(gemini):
    # Arrange
    gemini.script["gemini/main"] = [_api_error(RATE_7S)] * (llm.MAX_RATE_LIMIT_WAITS + 1)
    # Act
    answer = _ask()
    # Assert
    assert answer == "OK"
    assert gemini.calls == ["gemini/main"] * (llm.MAX_RATE_LIMIT_WAITS + 1) + ["gemini/lite"], (
        gemini.calls)
    assert llm._exhausted_models.until("gemini/main", llm._now()) is None, (
        "минутный лимит не должен отключать модель на сутки")


@pytest.mark.parametrize(("body", "expected_wait"), [
    pytest.param(RATE_7S, 7.0, id="retry-info"),
    pytest.param({"error": {"code": 429}}, 60.0, id="default"),
    pytest.param({"error": {"details": [{"retryDelay": "900s"}]}}, 120.0, id="capped"),
    pytest.param({"error": {"details": [{"retryDelay": "1.5s"}]}}, 1.5, id="fractional"),
    pytest.param({"error": {"details": [{"retryDelay": "soon"}]}}, 60.0, id="garbage"),
    pytest.param({"error": {"details": "oops"}}, 60.0, id="details-not-list"),
    pytest.param(["not", "a", "dict"], 60.0, id="body-not-dict"),
])
def test_rate_limit_wait_comes_from_retry_info(body, expected_wait):
    # Act
    wait = llm._gemini_retry_delay(_api_error(body))
    # Assert
    assert wait == expected_wait, f"ожидание для {body}: {wait}"


@pytest.mark.parametrize(("body", "expected"), [
    pytest.param(DAILY_QUOTA, True, id="per-day"),
    pytest.param(RATE_7S, False, id="per-minute"),
    pytest.param({"error": {"code": 429}}, False, id="no-details"),
    pytest.param({"error": {"details": [{"violations": "x"}]}}, False, id="violations-not-list"),
    pytest.param({"error": {"details": [{"violations": [{"quotaId": 5}]}]}}, False,
                 id="quota-id-not-str"),
])
def test_daily_quota_detection(body, expected):
    # Act
    exhausted = llm._gemini_daily_quota_exhausted(_api_error(body))
    # Assert
    assert exhausted is expected, f"суточная квота для {body}: {exhausted}"


@pytest.mark.parametrize(("marked_at", "checked_at", "expected_exhausted"), [
    pytest.param("2026-12-14T07:00:00+00:00", "2026-12-14T07:30:00+00:00", True,
                 id="same-pacific-day"),
    pytest.param("2026-12-14T07:00:00+00:00", "2026-12-14T08:00:00+00:00", False,
                 id="after-pacific-midnight"),
    pytest.param("2026-12-14T09:00:00+00:00", "2026-12-15T07:59:00+00:00", True,
                 id="just-before-reset"),
    pytest.param("2026-12-14T09:00:00+00:00", "2026-12-15T08:00:00+00:00", False,
                 id="exactly-at-reset"),
])
def test_exhausted_model_returns_after_quota_reset(marked_at, checked_at, expected_exhausted):
    # Arrange
    models = llm.ExhaustedModels()
    models.mark("gemini/main", datetime.fromisoformat(marked_at))
    # Act
    until = models.until("gemini/main", datetime.fromisoformat(checked_at))
    # Assert
    assert (until is not None) is expected_exhausted, f"до {until}"


def test_server_errors_back_off_with_growing_pause(gemini):
    # Arrange
    gemini.script["gemini/main"] = [_api_error({"error": {"code": 503}}, 503)] * 3
    # Act
    answer = _ask()
    # Assert
    assert answer == "OK"
    assert gemini.calls == ["gemini/main"] * 3 + ["gemini/lite"], gemini.calls
    assert gemini.sleeps == [2.0, 4.0], f"паузы между повторами: {gemini.sleeps}"


def test_all_models_exhausted_raises_for_fallback(gemini):
    # Arrange
    now = datetime.now(timezone.utc)
    llm._exhausted_models.mark("gemini/main", now)
    llm._exhausted_models.mark("gemini/lite", now)
    # Act / Assert
    with pytest.raises(RuntimeError, match="все 2 Gemini-моделей не сработали"):
        _ask()
    assert gemini.calls == [], f"исчерпанные модели вызваны: {gemini.calls}"

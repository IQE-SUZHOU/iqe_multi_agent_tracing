import asyncio
from types import SimpleNamespace

import pytest
from fastapi import HTTPException

from iqe_c6_trace.auth import require_token


def _request(*, allow_insecure: bool, tokens: str = "") -> SimpleNamespace:
    token_set = {item.strip() for item in tokens.split(",") if item.strip()}
    settings = SimpleNamespace(allow_insecure=allow_insecure, token_set=token_set)
    return SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(settings=settings)))


def test_insecure_mode_skips_token_even_when_configured() -> None:
    request = _request(allow_insecure=True, tokens="secret")
    assert asyncio.run(require_token(request, authorization=None)) == "local-development"


def test_valid_bearer_token() -> None:
    request = _request(allow_insecure=False, tokens="alpha, beta")
    assert asyncio.run(require_token(request, authorization="Bearer beta")) == "api-client"


def test_missing_or_wrong_token_rejected() -> None:
    request = _request(allow_insecure=False, tokens="alpha")
    for header in (None, "Bearer wrong", "Basic alpha"):
        with pytest.raises(HTTPException) as caught:
            asyncio.run(require_token(request, authorization=header))
        assert caught.value.status_code == 401


def test_unconfigured_tokens_rejected_when_auth_enabled() -> None:
    request = _request(allow_insecure=False)
    with pytest.raises(HTTPException) as caught:
        asyncio.run(require_token(request, authorization="Bearer anything"))
    assert caught.value.status_code == 503

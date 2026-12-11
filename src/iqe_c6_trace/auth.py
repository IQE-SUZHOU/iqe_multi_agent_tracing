import secrets

from fastapi import Header, HTTPException, Request


async def require_token(request: Request, authorization: str | None = Header(default=None)) -> str:
    settings = request.app.state.settings
    # 内网部署总开关：开启后不校验令牌（即使同时配置了 C6_API_TOKENS）。
    if settings.allow_insecure:
        return "local-development"
    if not settings.token_set:
        raise HTTPException(503, "C6 API token is not configured")
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not any(
        secrets.compare_digest(token, configured) for configured in settings.token_set
    ):
        raise HTTPException(401, "invalid bearer token", headers={"WWW-Authenticate": "Bearer"})
    return "api-client"

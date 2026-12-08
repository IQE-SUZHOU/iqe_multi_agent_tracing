from fastapi import HTTPException, Request


async def read_limited_body(request: Request, max_bytes: int) -> bytes:
    declared_length = request.headers.get("content-length")
    if declared_length:
        try:
            if int(declared_length) > max_bytes:
                raise HTTPException(413, "request exceeds configured maximum size")
        except ValueError as exc:
            raise HTTPException(400, "invalid content-length header") from exc
    body = bytearray()
    async for chunk in request.stream():
        body.extend(chunk)
        if len(body) > max_bytes:
            raise HTTPException(413, "request exceeds configured maximum size")
    return bytes(body)

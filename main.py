
import os
import uuid
import time
import socket
import ipaddress
import json
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, HTTPException, Header, Request
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

app = FastAPI(title="HTTP Chunking Proxy")

CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "8000"))
MAX_RESPONSE_BYTES = int(os.getenv("MAX_RESPONSE_BYTES", "5242880"))
TTL_SECONDS = int(os.getenv("TTL_SECONDS", "600"))
API_KEY = os.getenv("API_KEY")

storage = {}


class SplitRequest(BaseModel):
    url: str
    chunk_size: int | None = Field(default=None, ge=1, le=9000)


def check_api_key(key):
    if API_KEY and key != API_KEY:
        raise HTTPException(401, "Invalid API key")


def validate_url(url):
    if not isinstance(url, str):
        raise HTTPException(400, "URL must be a string")

    parsed = urlparse(url)

    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise HTTPException(400, "Invalid HTTP/HTTPS URL")

    if parsed.username or parsed.password:
        raise HTTPException(400, "URL credentials are not allowed")

    try:
        addresses = socket.getaddrinfo(
            parsed.hostname,
            parsed.port or (443 if parsed.scheme == "https" else 80)
        )
        for address in addresses:
            ip = ipaddress.ip_address(address[4][0])
            if not ip.is_global:
                raise HTTPException(400, "Private/internal addresses blocked")
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(400, "Hostname resolution failed")

    return url


def cleanup():
    now = time.time()
    for key in list(storage):
        if storage[key]["expires"] < now:
            del storage[key]


@app.get("/")
def home():
    return {"status": "online", "service": "HTTP Chunking Proxy"}


@app.post("/split")
async def split(request: Request, x_api_key: str | None = Header(default=None)):
    check_api_key(x_api_key)

    raw = (await request.body()).decode("utf-8").strip()

    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        if raw.startswith('url":"'):
            raw = '{"' + raw + '}'
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            raise HTTPException(400, "Invalid JSON body")

    if isinstance(data, str):
        try:
            data = json.loads(data)
        except json.JSONDecodeError:
            raise HTTPException(400, "Invalid JSON body")

    if not isinstance(data, dict) or "url" not in data:
        raise HTTPException(400, 'Body must contain a "url" field')

    target_url = validate_url(data["url"])
    size = data.get("chunk_size") or CHUNK_SIZE

    if not isinstance(size, int) or size < 1 or size > 9000:
        raise HTTPException(400, "Invalid chunk_size")

    try:
        async with httpx.AsyncClient(
            timeout=30,
            follow_redirects=False,
            headers={"User-Agent": "ChunkingProxy/1.0"}
        ) as client:
            async with client.stream("GET", target_url) as response:
                response.raise_for_status()

                content = bytearray()
                async for part in response.aiter_bytes():
                    content.extend(part)
                    if len(content) > MAX_RESPONSE_BYTES:
                        raise HTTPException(413, "Response too large")

        text = bytes(content).decode("utf-8", errors="replace")

    except HTTPException:
        raise
    except httpx.HTTPStatusError as e:
        raise HTTPException(502, f"Original server returned HTTP {e.response.status_code}")
    except httpx.RequestError:
        raise HTTPException(502, "Failed to fetch original URL")

    chunks = [text[i:i + size] for i in range(0, len(text), size)] or [""]

    request_id = str(uuid.uuid4())
    storage[request_id] = {
        "chunks": chunks,
        "expires": time.time() + TTL_SECONDS
    }

    cleanup()

    return {
        "request_id": request_id,
        "total_chunks": len(chunks),
        "chunk_size": size,
        "expires_in_seconds": TTL_SECONDS,
        "urls": [f"/chunks/{request_id}/{i+1}" for i in range(len(chunks))]
    }


@app.get("/chunks/{request_id}/{number}")
def get_chunk(request_id: str, number: int,
               x_api_key: str | None = Header(default=None)):
    check_api_key(x_api_key)
    cleanup()

    data = storage.get(request_id)
    if not data:
        raise HTTPException(404, "Request not found or expired")

    if number < 1 or number > len(data["chunks"]):
        raise HTTPException(404, "Chunk number not found")

    return PlainTextResponse(data["chunks"][number - 1])


@app.get("/info/{request_id}")
def get_info(request_id: str, x_api_key: str | None = Header(default=None)):
    check_api_key(x_api_key)
    cleanup()

    data = storage.get(request_id)
    if not data:
        raise HTTPException(404, "Request not found or expired")

    return {
        "request_id": request_id,
        "total_chunks": len(data["chunks"]),
        "expires_in_seconds": max(0, int(data["expires"] - time.time()))
    }

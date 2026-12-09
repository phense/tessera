"""Credential-safe HTTP transport with bounded retries and multi-member gzip decoding."""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from dataclasses import dataclass

import httpx

from tessera.adapters.base import HttpRequest
from tessera.config import SecretRedactor
from tessera.errors import AdapterError
from tessera.ingest.receipts import decompress_gzip_all

__all__ = ["HttpTransport", "RawHttpResponse"]

_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


@dataclass(frozen=True, slots=True)
class RawHttpResponse:
    """Raw HTTP response returned by HttpTransport."""

    status_code: int
    content_type: str
    body: bytes


class HttpTransport:
    """Central HTTP client injecting credentials safely and redacting secrets (EC-08, EC-09)."""

    def __init__(
        self,
        *,
        redactor: SecretRedactor | None = None,
        transport: httpx.BaseTransport | None = None,
        timeout_s: float = 30.0,
        max_retries: int = 3,
        max_retry_after_s: float = 60.0,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.redactor = redactor or SecretRedactor()
        self._client = httpx.Client(
            transport=transport,
            timeout=timeout_s,
            follow_redirects=True,
        )
        self.max_retries = max_retries
        self.max_retry_after_s = max_retry_after_s
        self._sleep = sleep_fn

    def close(self) -> None:
        self._client.close()

    def _retry_delay(self, resp: httpx.Response, attempt: int) -> float:
        raw_ra = resp.headers.get("Retry-After")
        if raw_ra:
            try:
                parsed = float(raw_ra)
                if parsed >= 0:
                    return min(parsed, self.max_retry_after_s)
            except ValueError:
                pass
        return min(float(2**attempt), self.max_retry_after_s)

    def send(
        self,
        request: HttpRequest,
        *,
        credential_env: str | None = None,
    ) -> RawHttpResponse:
        """Send an HttpRequest, injecting credentials safely and retrying transient 429/5xx."""
        headers = dict(request.headers)
        params = dict(request.params)

        if credential_env:
            secret = os.environ.get(credential_env, "").strip()
            if not secret:
                raise AdapterError(
                    f"Missing required credential environment variable: {credential_env}"
                )
            self.redactor.register(secret)
            if request.auth_header_only:
                headers.setdefault("Authorization", f"Bearer {secret}")
            elif request.auth_param_name:
                params[request.auth_param_name] = secret
            else:
                headers.setdefault("Authorization", f"Bearer {secret}")

        last_err: Exception | None = None
        for attempt in range(self.max_retries):
            try:
                resp = self._client.request(
                    request.method,
                    request.url,
                    params=params,
                    headers=headers,
                )
            except httpx.HTTPError as exc:
                last_err = exc
                if attempt + 1 < self.max_retries:
                    self._sleep(min(float(2**attempt), self.max_retry_after_s))
                    continue
                raise AdapterError(
                    self.redactor.redact(f"HTTP error calling {request.url}: {exc}")
                ) from None

            if resp.status_code in _RETRYABLE_STATUS and attempt + 1 < self.max_retries:
                self._sleep(self._retry_delay(resp, attempt))
                continue

            if resp.status_code >= 400:
                snippet = self.redactor.redact(resp.text[:300])
                raise AdapterError(
                    f"Provider HTTP {resp.status_code} on {request.endpoint}: {snippet}"
                )

            body = decompress_gzip_all(resp.content)
            ctype = resp.headers.get("content-type", "").split(";")[0].strip().lower()
            return RawHttpResponse(status_code=resp.status_code, content_type=ctype, body=body)

        raise AdapterError(self.redactor.redact(f"Request failed after retries: {last_err}"))

"""Model configuration and the Ollama cloud JSON client."""

from __future__ import annotations

import base64
import os
import time
from dataclasses import dataclass
from typing import Any, Protocol, Self

import httpx
from prefect.blocks.system import Secret
from prefect.variables import Variable

DEFAULT_AI_MODEL_VARIABLE = "tabloid-ai-model"
DEFAULT_AI_MODEL = "mimo-v2.6-flash:cloud"
DEFAULT_OLLAMA_SECRET_BLOCK = "tabloid-ollama-cloud"
DEFAULT_OLLAMA_BASE_URL = "https://ollama.com"
DEFAULT_TIMEOUT_SECONDS = 240.0
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_RETRY_DELAY_SECONDS = 1.0
ERROR_BODY_LIMIT = 500


class AIConfigurationError(RuntimeError):
    """Raised when the model or Ollama connection settings are missing/invalid."""


class AIRequestError(RuntimeError):
    """Raised when an AI request fails."""

    def __init__(self, message: str, *, retryable: bool = False) -> None:
        super().__init__(message)
        self.retryable = retryable


@dataclass(frozen=True)
class ChatCompletion:
    content: str
    raw_response: dict[str, Any]
    usage: dict[str, Any] | None


class JsonVisionClient(Protocol):
    """Minimal model-adapter contract used by the page extractor."""

    def chat_json(
        self,
        *,
        model: str,
        system_prompt: str,
        user_prompt: str,
        image_bytes: bytes,
        json_schema: dict[str, Any],
    ) -> ChatCompletion: ...


def resolve_model(explicit_model: str | None = None) -> str:
    """Resolve explicit override, then Prefect Variable, env fallback, and default."""
    if explicit_model and explicit_model.strip():
        return explicit_model.strip()

    variable_name = os.environ.get(
        "TABLOID_AI_MODEL_VARIABLE", DEFAULT_AI_MODEL_VARIABLE
    )
    configured = Variable.get(variable_name, default=None)
    if isinstance(configured, str) and configured.strip():
        return configured.strip()

    environment_model = os.environ.get("TABLOID_AI_MODEL", "").strip()
    if environment_model:
        return environment_model
    return DEFAULT_AI_MODEL


def parse_ollama_secret(
    data: Any,
    *,
    default_base_url: str | None = None,
) -> tuple[str, str]:
    """Return ``(api_key, base_url)`` from the Ollama secret block value."""
    if not isinstance(data, dict):
        raise AIConfigurationError(
            "The Ollama secret block must hold an object with at least 'api_key'."
        )
    api_key = (
        data.get("api_key")
        or data.get("key")
        or data.get("OLLAMA_API_KEY")
    )
    if not isinstance(api_key, str) or not api_key.strip():
        raise AIConfigurationError("The Ollama secret block is missing 'api_key'.")

    raw_base_url = (
        data.get("base_url")
        or data.get("url")
        or os.environ.get("TABLOID_OLLAMA_BASE_URL")
        or default_base_url
        or DEFAULT_OLLAMA_BASE_URL
    )
    if not isinstance(raw_base_url, str) or not raw_base_url.strip():
        raise AIConfigurationError("The Ollama base URL is empty.")
    base_url = raw_base_url.strip().rstrip("/")
    if not base_url.startswith(("https://", "http://")):
        raise AIConfigurationError("The Ollama base URL must use http or https.")
    return api_key.strip(), base_url


def load_ollama_settings(block_name: str | None = None) -> tuple[str, str]:
    name = block_name or os.environ.get(
        "TABLOID_OLLAMA_SECRET_BLOCK", DEFAULT_OLLAMA_SECRET_BLOCK
    )
    secret = Secret.load(name)
    return parse_ollama_secret(secret.get())


class OllamaCloudClient:
    """Ollama native chat API client with bounded retries for transient errors."""

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = DEFAULT_OLLAMA_BASE_URL,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        http_client: httpx.Client | None = None,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        retry_delay_seconds: float = DEFAULT_RETRY_DELAY_SECONDS,
        sleep: Any = time.sleep,
    ) -> None:
        if not api_key.strip():
            raise AIConfigurationError("The Ollama API key is empty.")
        self.api_key = api_key.strip()
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.max_attempts = max(1, max_attempts)
        self.retry_delay_seconds = max(0.0, retry_delay_seconds)
        self._sleep = sleep
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(timeout=timeout)

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    @property
    def chat_url(self) -> str:
        if self.base_url.endswith("/api"):
            return f"{self.base_url}/chat"
        return f"{self.base_url}/api/chat"

    def chat_json(
        self,
        *,
        model: str,
        system_prompt: str,
        user_prompt: str,
        image_bytes: bytes,
        json_schema: dict[str, Any],
    ) -> ChatCompletion:
        encoded_image = base64.b64encode(image_bytes).decode("ascii")
        payload = {
            "model": model,
            "messages": [
                {"role": "system", "content": system_prompt},
                {
                    "role": "user",
                    "content": user_prompt,
                    "images": [encoded_image],
                },
            ],
            "stream": False,
            "format": json_schema,
            "options": {"temperature": 0},
        }
        headers = {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        }
        last_error = "AI request failed"
        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self._client.post(
                    self.chat_url,
                    headers=headers,
                    json=payload,
                    timeout=self.timeout,
                )
            except httpx.HTTPError as exc:
                last_error = f"Ollama request failed: {exc}"
                if attempt < self.max_attempts:
                    self._sleep(self.retry_delay_seconds * (2 ** (attempt - 1)))
                    continue
                raise AIRequestError(last_error, retryable=True) from exc

            if response.status_code in {401, 403}:
                raise AIRequestError(
                    f"Ollama rejected the credentials with HTTP {response.status_code}."
                )
            if response.status_code == 429 or response.status_code >= 500:
                last_error = (
                    f"Ollama returned HTTP {response.status_code}: "
                    f"{response.text[:ERROR_BODY_LIMIT]}"
                )
                if attempt < self.max_attempts:
                    self._sleep(self.retry_delay_seconds * (2 ** (attempt - 1)))
                    continue
                raise AIRequestError(last_error, retryable=True)
            if response.status_code >= 400:
                raise AIRequestError(
                    f"Ollama returned HTTP {response.status_code}: "
                    f"{response.text[:ERROR_BODY_LIMIT]}"
                )

            try:
                data = response.json()
                message = data["message"]
                content = message["content"]
                if not isinstance(content, str) or not content.strip():
                    raise AIRequestError("Ollama returned an empty message.")
            except AIRequestError as exc:
                last_error = str(exc)
                if attempt < self.max_attempts:
                    self._sleep(self.retry_delay_seconds * (2 ** (attempt - 1)))
                    continue
                raise
            except (ValueError, KeyError, TypeError) as exc:
                last_error = "Ollama returned a response without message.content."
                if attempt < self.max_attempts:
                    self._sleep(self.retry_delay_seconds * (2 ** (attempt - 1)))
                    continue
                raise AIRequestError(last_error, retryable=True) from exc

            usage = data.get("usage")
            if not isinstance(usage, dict):
                usage_keys = {
                    key: data[key]
                    for key in (
                        "prompt_eval_count",
                        "eval_count",
                        "total_duration",
                        "load_duration",
                    )
                    if key in data
                }
                usage = usage_keys or None
            return ChatCompletion(
                content=content,
                raw_response=data,
                usage=usage,
            )

        raise AIRequestError(last_error, retryable=True)


def create_ollama_client(block_name: str | None = None) -> OllamaCloudClient:
    api_key, base_url = load_ollama_settings(block_name)
    return OllamaCloudClient(api_key=api_key, base_url=base_url)

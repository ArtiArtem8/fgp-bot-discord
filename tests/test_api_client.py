"""API queue, validation and lifecycle tests without network access."""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import aiohttp
import pytest
from aiolimiter import AsyncLimiter
from pydantic import ValidationError

from core.api_client import APIConfig, ContentParams, MediaAPIClient
from core.exceptions import APIError, EnvVarError
from core.models import TagResponse
from core.models.enums import Category, DateRange, FileType, Rating, SortOrder
from tests.doubles import double


@dataclass(slots=True)
class Transport:
    """HTTP boundary recording credentials and streaming controlled bytes."""

    body: bytes = b'{"posts": []}'
    content_type: str = "application/json"
    status: int = 200
    headers: list[dict[str, str]] = field(default_factory=list)
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    wait_for_release: bool = False

    async def chunks(self, chunk_size: int) -> AsyncGenerator[bytes]:
        """Mimic a streamed response in bounded chunks."""
        for offset in range(0, len(self.body), chunk_size):
            yield self.body[offset : offset + chunk_size]

    @asynccontextmanager
    async def get(
        self, *, url: str, params: Mapping[str, str | int], headers: dict[str, str]
    ) -> AsyncGenerator[aiohttp.ClientResponse]:
        """Record headers and optionally block to exercise cancellation."""
        assert url.startswith("https://")
        assert all(isinstance(key, str) for key in params)
        self.headers.append(headers)
        self.entered.set()
        if self.wait_for_release:
            _ = await self.release.wait()
        yield double(
            aiohttp.ClientResponse,
            status=self.status,
            headers={"Content-Type": self.content_type},
            content=double(aiohttp.StreamReader, iter_chunked=self.chunks),
        )


@pytest.fixture(name="client")
async def client_fixture(
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[tuple[MediaAPIClient, Transport]]:
    """Own a real client and session while replacing only HTTP requests."""
    config = APIConfig(
        "name", "key", "tests", "https://api.example.invalid", request_timeout=1
    )
    api = MediaAPIClient(config)
    api.limiter = AsyncLimiter(1000, 1)
    transport = Transport()
    monkeypatch.setattr(api.session, "get", transport.get)
    try:
        yield api, transport
    finally:
        await api.close()


async def test_content_tags_and_download(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """API JSON is validated and CDN downloads do not receive API credentials."""
    api, transport = client
    assert (await api.get_content(page="b10")).posts == []
    assert "Authorization" in transport.headers[-1]
    transport.body = b'[{"id":1,"name":"cat","post_count":2,"category":0}]'
    tags = await api.get_tags(search="cat", category=Category.GENERAL, page=2)
    assert str(tags) == "cat"
    transport.body = b"image"
    transport.content_type = "image/png"
    assert await api.download_file("https://cdn.example.invalid/image.png") == b"image"
    assert "Authorization" not in transport.headers[-1]


@pytest.mark.parametrize(
    "url",
    [
        "file:///private",
        "http://example.invalid/image",
        "https:///missing-host",
        "https://user:secret@example.invalid/image",
    ],
)
async def test_media_url_policy(
    *,
    client: tuple[MediaAPIClient, Transport],
    url: str,
) -> None:
    """Invalid schemes and embedded credentials fail before any network request."""
    api, transport = client
    with pytest.raises(APIError, match="absolute HTTPS"):
        _ = await api.download_file(url)
    assert transport.headers == []


@pytest.mark.parametrize("status", [429, 503])
async def test_rate_limit_errors_settle_waiters(
    *, client: tuple[MediaAPIClient, Transport], status: int
) -> None:
    """Transient API rejection propagates as a domain error without retry loops."""
    api, transport = client
    transport.status = status
    with pytest.raises(APIError, match="rate limit"):
        _ = await api.get_content()


@pytest.mark.parametrize(
    ("body", "method", "error"),
    [
        (b"[]", "get_content", APIError),
        (b"1", "get_tags", APIError),
        (b"{}", "get_content", ValidationError),
        (b"bad json", "get_content", ValidationError),
    ],
)
async def test_invalid_responses(
    *,
    client: tuple[MediaAPIClient, Transport],
    body: bytes,
    method: str,
    error: type[Exception],
) -> None:
    """Malformed responses never become domain objects by annotation alone."""
    api, transport = client
    transport.body = body
    request = api.get_tags if method == "get_tags" else api.get_content
    with pytest.raises(error):
        _ = await request()


async def test_download_rejects_json(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """A JSON error document must not be treated as file bytes."""
    api, _transport = client
    with pytest.raises(APIError, match="Invalid response"):
        _ = await api.download_file("https://cdn.example.invalid/file")


async def test_response_limit(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """Streamed bytes are bounded before response validation."""
    api = MediaAPIClient(
        APIConfig(
            "n", "k", "tests", "https://api.example.invalid", max_response_bytes=2
        )
    )
    transport = Transport()
    monkeypatch.setattr(api.session, "get", transport.get)
    try:
        with pytest.raises(APIError, match="size limit"):
            _ = await api.get_content()
    finally:
        await api.close()


async def test_shutdown_settles_active_and_queued_requests(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """Shutdown completes promptly and rejects requests after close."""
    api, transport = client
    transport.wait_for_release = True
    async with asyncio.timeout(3):
        requests = [asyncio.create_task(api.get_content()) for _ in range(2)]
        _ = await transport.entered.wait()
        await api.close()
        results = await asyncio.gather(*requests, return_exceptions=True)
        assert all(isinstance(result, asyncio.CancelledError) for result in results)
        assert api.session.closed
        assert all(worker.done() for worker in api.workers)
        await api.close()
        with pytest.raises(APIError, match="closed"):
            _ = await api.get_tags()


async def test_deadline_and_late_response(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """A caller deadline does not kill the worker when a late response arrives."""
    api, transport = client
    transport.wait_for_release = True
    with pytest.raises(TimeoutError):
        _ = await api.get_content()
    transport.release.set()
    async with asyncio.timeout(2):
        await api.queue.join()
    assert (await api.get_content()).posts == []


@pytest.mark.parametrize("tags", [["cat"], ("cat",)])
def test_content_filters_do_not_mutate_input(*, tags: Sequence[str]) -> None:
    """All filters compose deterministically without changing the supplied tags."""
    params = ContentParams(
        tags, Rating.SAFE, FileType.PNG, SortOrder.ID, DateRange.WEEK, 2
    )
    assert (
        params.build_tags() == "cat rating:s type:png order:id date:week filesize:<=2MB"
    )
    assert tuple(tags) == ("cat",)
    assert ContentParams().build_tags() == ""


@pytest.mark.parametrize(
    "values", [{"max_workers": 0}, {"request_timeout": -1}, {"max_requests": 0}]
)
def test_configuration_rejects_invalid_limits(*, values: dict[str, int]) -> None:
    """Zero workers or unbounded timeouts must fail before creating tasks."""
    with pytest.raises(ValueError, match="positive"):
        _ = APIConfig("n", "k", "tests", "https://example.invalid", **values)


def test_configuration_from_environment(*, monkeypatch: pytest.MonkeyPatch) -> None:
    """Required values fail explicitly and legacy numeric defaults remain usable."""
    for name in (
        "MEDIA_USERNAME",
        "MEDIA_API_KEY",
        "MEDIA_USER_AGENT",
        "MEDIA_BASE_URL",
    ):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(EnvVarError):
        _ = APIConfig.from_env()
    for name in ("MEDIA_USERNAME", "MEDIA_API_KEY", "MEDIA_USER_AGENT"):
        monkeypatch.setenv(name, "test")
    monkeypatch.setenv("MEDIA_BASE_URL", "https://example.invalid/")
    monkeypatch.setenv("MEDIA_MAX_WORKERS", "bad")
    monkeypatch.setenv("MEDIA_REQUEST_TIMEOUT", "4")
    config = APIConfig.from_env()
    assert config.base_url == "https://example.invalid"
    assert config.max_workers == 2
    assert config.request_timeout == 4
    with pytest.raises(ValueError, match="https"):
        _ = APIConfig("n", "k", "tests", "http://example.invalid")


def test_tag_response_formats() -> None:
    """The two supported API envelopes produce identical tag models."""
    row = {"id": 1, "name": "cat", "post_count": 2, "category": 0}
    assert TagResponse.model_validate([row]) == TagResponse.model_validate(
        {"tags": [row]}
    )
    assert not TagResponse.model_validate({})

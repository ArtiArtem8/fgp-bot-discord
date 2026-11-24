"""API queue, validation and lifecycle tests without network access."""

import asyncio
import json
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import aiohttp
import pytest
from aiolimiter import AsyncLimiter

from core.api_client import APIConfig, ContentParams, MediaAPIClient
from core.exceptions import APIError, EnvVarError, MediaError
from core.models.enums import Category, DateRange, FileType, Rating, SortOrder
from tests.doubles import double


@pytest.mark.parametrize(
    ("base_url", "expected"),
    [
        ("https://posts.example.invalid/", "https://posts.example.invalid/posts/42"),
        ("https://posts.example.invalid:443", "https://posts.example.invalid/posts/42"),
        ("https://user:synthetic_key@posts.example.invalid", None),
        ("https://posts.example.invalid/?key=synthetic_key", None),
        ("https://posts.example.invalid/api", None),
        ("https://posts.example.invalid/#token", None),
        ("https://posts.example.invalid:invalid", None),
        ("https://posts.example.invalid:8080", None),
    ],
)
async def test_canonical_post_uses_api_site_root(
    *, base_url: str, expected: str | None
) -> None:
    """Use the API host for post pages and omit links for non-root URLs."""
    config = APIConfig(
        "synthetic_username",
        "synthetic_key",
        "tests",
        base_url,
    )
    client = MediaAPIClient(config)
    try:
        assert client.canonical_post_url(42) == expected
        assert client.canonical_post_url(0) is None
        assert "synthetic" not in repr(config)
    finally:
        await client.close()


@dataclass(frozen=True, slots=True)
class Request:
    """A request observed at the HTTP boundary."""

    url: str
    params: Mapping[str, str | int]
    headers: Mapping[str, str]


@dataclass(slots=True)
class Transport:
    """HTTP boundary recording credentials and streaming controlled bytes."""

    body: bytes = b"[]"
    content_type: str = "application/json"
    status: int = 200
    requests: list[Request] = field(default_factory=list)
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
        self.requests.append(Request(url, dict(params), dict(headers)))
        self.entered.set()
        if self.wait_for_release:
            _ = await self.release.wait()

        def raise_for_status() -> None:
            if self.status >= 400:
                raise aiohttp.ClientResponseError(
                    double(aiohttp.RequestInfo), (), status=self.status
                )

        yield double(
            aiohttp.ClientResponse,
            status=self.status,
            headers={"Content-Type": self.content_type},
            content=double(aiohttp.StreamReader, iter_chunked=self.chunks),
            raise_for_status=raise_for_status,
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
    assert await api.get_content(page="b10") == []
    posts_request = transport.requests[-1]
    assert posts_request.url == "https://api.example.invalid/posts.json"
    assert posts_request.params == {"limit": 10, "tags": "", "page": "b10"}
    assert "Authorization" in posts_request.headers
    transport.body = b'[{"id":1,"name":"artist_credit","post_count":2,"category":2}]'
    tags = await api.get_tags(search="credit", category=Category.CONTRIBUTOR, page=2)
    assert [(tag.name, tag.category) for tag in tags] == [
        ("artist_credit", Category.CONTRIBUTOR),
    ]
    tags_request = transport.requests[-1]
    assert tags_request.url == "https://api.example.invalid/tags.json"
    assert tags_request.params == {
        "search[order]": "count",
        "search[hide_empty]": "true",
        "search[name_matches]": "credit",
        "search[category]": 2,
        "limit": 75,
        "page": 2,
    }
    assert "Authorization" in tags_request.headers
    transport.body = b"image"
    transport.content_type = "image/png"
    assert await api.download_file("https://cdn.example.invalid/image.png") == b"image"
    assert "Authorization" not in transport.requests[-1].headers
    assert await api.download_file("https://api.example.invalid/image.png") == b"image"
    assert "Authorization" not in transport.requests[-1].headers


async def test_posts_keep_downloadable_originals(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """A hidden original cannot prevent delivery of a visible candidate."""
    api, transport = client
    visible = {
        "id": 10,
        "rating": "s",
        "files": {
            "meta": {"size": 128, "md5": "a" * 32, "ext": "png"},
            "original": {"url": "https://cdn.example.invalid/image.png"},
        },
        "tags": ["landscape"],
    }
    hidden = {
        "id": 11,
        "rating": "s",
        "files": {
            "meta": {"size": 256, "md5": "b" * 32, "ext": "png"},
            "original": {"url": None},
        },
    }
    transport.body = json.dumps([hidden, visible]).encode()
    (post,) = await api.get_content(content_params=ContentParams(rating=Rating.SAFE))
    assert post.content_id == 10
    assert post.file.url == "https://cdn.example.invalid/image.png"
    assert (post.file.hash, post.file.extension, post.file.size) == (
        "a" * 32,
        "png",
        128,
    )
    assert transport.requests[-1].params["tags"] == "rating:s"
    transport.body = json.dumps([hidden]).encode()
    assert await api.get_content() == []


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
    with pytest.raises(MediaError, match="download_failed"):
        _ = await api.download_file(url)
    assert transport.requests == []


@pytest.mark.parametrize(
    ("status", "message"),
    [(429, "rate limit"), (503, "rate limit"), (304, "HTTP 304")],
)
async def test_http_rejection_settles_waiter(
    *, client: tuple[MediaAPIClient, Transport], status: int, message: str
) -> None:
    """A response without a successful status cannot become a search result."""
    api, transport = client
    transport.status = status
    with pytest.raises(APIError, match=message):
        _ = await api.get_content()


@pytest.mark.parametrize(
    ("body", "method"),
    [
        (b'{"posts": []}', "get_content"),
        (b'{"tags": []}', "get_tags"),
        (b"{}", "get_tags"),
        (b"bad json", "get_content"),
    ],
)
async def test_invalid_responses(
    *,
    client: tuple[MediaAPIClient, Transport],
    body: bytes,
    method: str,
) -> None:
    """Malformed responses never become domain objects by annotation alone."""
    api, transport = client
    transport.body = body
    request = api.get_tags if method == "get_tags" else api.get_content
    with pytest.raises(APIError, match="Invalid media"):
        _ = await request()


async def test_download_rejects_json(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """A JSON error document must not be treated as file bytes."""
    api, _transport = client
    with pytest.raises(MediaError, match="download_failed"):
        _ = await api.download_file("https://cdn.example.invalid/file")


@pytest.mark.parametrize("download", [True, False])
async def test_response_limit(
    *, monkeypatch: pytest.MonkeyPatch, download: bool
) -> None:
    """Streamed bytes are bounded before response validation."""
    api = MediaAPIClient(
        APIConfig(
            "n", "k", "tests", "https://api.example.invalid", max_response_bytes=2
        )
    )
    transport = Transport(body=b"[ ]")
    monkeypatch.setattr(api.session, "get", transport.get)
    try:
        if download:
            with pytest.raises(MediaError, match="download_limit_exceeded"):
                _ = await api.download_file("https://cdn.example.invalid/file")
        else:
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
    assert await api.get_content() == []


@pytest.mark.parametrize(
    ("status", "reason"), [(404, "source_missing"), (403, "download_failed")]
)
async def test_download_distinguishes_missing_media_from_refusal(
    *, client: tuple[MediaAPIClient, Transport], status: int, reason: str
) -> None:
    """A candidate that disappeared permits a different recovery action."""
    api, transport = client
    transport.status = status
    with pytest.raises(MediaError, match=reason):
        _ = await api.download_file("https://cdn.example.invalid/media?key=synthetic")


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
        _ = APIConfig(
            "n",
            "k",
            "tests",
            "https://example.invalid",
            max_workers=values.get("max_workers", 2),
            max_requests=values.get("max_requests", 2),
            request_timeout=values.get("request_timeout", 10),
            max_response_bytes=values.get("max_response_bytes", 1024),
        )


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
    with pytest.raises(ValueError, match="HTTPS"):
        _ = APIConfig("n", "k", "tests", "http://example.invalid")

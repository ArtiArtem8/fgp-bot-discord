"""API queue, validation and lifecycle tests without network access."""

import asyncio
import gc
import json
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from unittest.mock import AsyncMock

import aiohttp
import pytest
from aiolimiter import AsyncLimiter

from core.api_client import APIConfig, ContentParams, MediaAPIClient
from core.exceptions import APIError, EnvVarError, MediaError
from core.models import MediaContent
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


async def test_show_post_uses_one_authenticated_extended_request(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """Parse the modern show object even when the original URL is unavailable."""
    api, transport = client
    transport.body = b"""{
        "id": 42, "rating": "s", "created_at": "2026-10-01T12:15:17.000+00:00",
        "uploader_name": "neutral_uploader",
        "files": {
            "meta": {"size": 1500, "ext": "webm", "duration": 3.953},
            "original": {"width": 32, "height": 18, "url": null}
        },
        "stats": {"score": {"up": 8, "down": -3, "total": 5}, "fav_count": 0,
                  "comment_count": 2},
        "tags": {"artist": ["neutral_artist"], "character": ["sample_character"],
                 "copyright": ["sample_series"], "species": ["sample_species"],
                 "general": ["sample_tag"]},
        "sources": ["https://art.example.invalid/work?token=synthetic",
                    "http://ART.example.invalid/another", "file:///unavailable",
                    "https://credential@hidden.example.invalid/",
                    "https://[broken",
                    "https://other.example.invalid/work"],
        "flags": {"deleted": false}
    }"""
    post = await api.get_post_details(42)
    assert post is not None
    assert (post.content_id, post.rating, post.artists) == (
        42,
        "s",
        ("neutral_artist",),
    )
    assert (post.width, post.height, post.size, post.extension) == (
        32,
        18,
        1500,
        "webm",
    )
    assert post.duration == pytest.approx(3.953)
    assert (post.score, post.favorites, post.comments) == (5, 0, 2)
    assert (post.up_score, post.down_score) == (8, -3)
    assert post.uploader_name == "neutral_uploader"
    assert post.characters == ("sample_character",)
    assert post.series == ("sample_series",)
    assert post.species == ("sample_species",)
    assert post.general_tags == ("sample_tag",)
    assert post.source_sites == ("art.example.invalid", "other.example.invalid")
    assert post.created_at is not None
    assert post.created_at.isoformat() == "2026-10-01T12:15:17+00:00"
    (request,) = transport.requests
    assert request.url == "https://api.example.invalid/posts/42.json"
    assert request.params == {"mode": "extended"}
    assert request.headers["Authorization"].startswith("Basic ")


@pytest.mark.parametrize("status", [403, 404, 410, 200])
async def test_show_post_honors_unavailability(
    *, client: tuple[MediaAPIClient, Transport], status: int
) -> None:
    """Respect refusal, absence and explicit deleted metadata."""
    api, transport = client
    transport.status = status
    transport.body = b'{"id":42,"rating":"s","flags":{"deleted":true}}'
    assert await api.get_post_details(42) is None
    assert len(transport.requests) == 1


@pytest.mark.parametrize(
    "body",
    [
        b'{"post":{"id":42,"rating":"s"}}',
        b'{"id":true,"rating":"s"}',
        b'{"id":42,"rating":"invalid","token":"synthetic-response-key"}',
        b'{"id":42,"rating":"s","stats":{"fav_count":false}}',
        b'{"id":42,"rating":"s","files":{"meta":{"duration":true}}}',
        b'{"id":42,"rating":"s","created_at":1849912800}',
        b'{"id":41,"rating":"s"}',
    ],
)
async def test_show_post_rejects_incompatible_payload(
    *, client: tuple[MediaAPIClient, Transport], body: bytes
) -> None:
    """Reject the legacy envelope, mismatched identity and invalid field types."""
    api, transport = client
    transport.body = body
    with pytest.raises(APIError, match="post"):
        _ = await api.get_post_details(42)
    assert len(transport.requests) == 1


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
    [(429, "rate limit"), (503, "temporarily unavailable"), (304, "HTTP 304")],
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


async def test_cancelled_queued_request_does_not_consume_a_rate_slot(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A caller that leaves the queue consumes neither HTTP nor rate capacity."""
    api = MediaAPIClient(
        APIConfig("name", "key", "tests", "https://api.example.invalid", max_workers=1)
    )
    transport = Transport(wait_for_release=True)
    monkeypatch.setattr(api.session, "get", transport.get)
    acquire = AsyncMock()
    api.limiter = double(AsyncLimiter, acquire=acquire)
    queued = asyncio.Event()

    async def submit() -> list[MediaContent]:
        queued.set()
        return await api.get_content()

    try:
        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            first = tasks.create_task(api.get_content())
            _ = await transport.entered.wait()
            waiting = tasks.create_task(submit())
            _ = await queued.wait()
            _ = waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                _ = await waiting
            transport.release.set()
            assert await first == []
            assert await api.get_content() == []
        assert len(transport.requests) == 2
        assert acquire.await_count == 2
    finally:
        await api.close()


async def test_cancelled_rate_wait_does_not_hold_the_worker(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cancel a dequeued request while the limiter has no capacity."""
    api = MediaAPIClient(
        APIConfig("name", "key", "tests", "https://api.example.invalid", max_workers=1)
    )
    transport = Transport()
    monkeypatch.setattr(api.session, "get", transport.get)
    waiting_for_slot = asyncio.Event()
    release_slot = asyncio.Event()
    grants = 0

    async def acquire() -> None:
        nonlocal grants
        waiting_for_slot.set()
        _ = await release_slot.wait()
        grants += 1

    api.limiter = double(AsyncLimiter, acquire=acquire)
    try:
        async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
            request = tasks.create_task(api.get_content())
            _ = await waiting_for_slot.wait()
            _ = request.cancel()
            with pytest.raises(asyncio.CancelledError):
                _ = await request
            await api.queue.join()
            assert grants == 0
            assert not transport.requests
            release_slot.set()
            assert await api.get_content() == []
            assert grants == 1
            assert len(transport.requests) == 1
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


async def test_transport_failure_during_worker_cancellation_is_retrieved(
    *, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Closing the worker while the HTTP context fails leaves no orphan exception."""

    async def run_interrupted_request() -> None:
        api = MediaAPIClient(
            APIConfig("name", "key", "tests", "https://api.example.invalid")
        )
        transport = Transport()

        @asynccontextmanager
        async def fail_during_exit(
            *, url: str, params: Mapping[str, str | int], headers: dict[str, str]
        ) -> AsyncGenerator[aiohttp.ClientResponse]:
            async with transport.get(
                url=url, params=params, headers=headers
            ) as response:
                yield response
                for worker in api.workers:
                    _ = worker.cancel()
                msg = "HTTP response cleanup failed"
                raise ConnectionResetError(msg)

        with monkeypatch.context() as patch:
            patch.setattr(api.session, "get", fail_during_exit)
            try:
                async with asyncio.timeout(2):
                    with pytest.raises(asyncio.CancelledError):
                        _ = await api.get_content()
            finally:
                await api.close()

    loop = asyncio.get_running_loop()
    handler = loop.get_exception_handler()
    unhandled: list[object] = []

    def capture(_loop: asyncio.AbstractEventLoop, context: dict[str, object]) -> None:
        if context.get("message") == "Task exception was never retrieved":
            unhandled.append(context.get("exception"))

    loop.set_exception_handler(capture)
    try:
        await run_interrupted_request()
        _ = gc.collect()
        assert not unhandled
    finally:
        loop.set_exception_handler(handler)


@pytest.mark.parametrize("phase", ["headers", "body"])
async def test_cancelled_http_releases_the_worker(
    *,
    client: tuple[MediaAPIClient, Transport],
    phase: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled HTTP request closes even when the server sends nothing further."""
    api, transport = client
    transport.wait_for_release = phase == "headers"
    reading_body = asyncio.Event()
    read_chunks = Transport.chunks

    async def stalled_chunks(
        instance: Transport, chunk_size: int
    ) -> AsyncGenerator[bytes]:
        reading_body.set()
        _ = await instance.release.wait()
        async for chunk in read_chunks(instance, chunk_size):
            yield chunk

    if phase == "body":
        monkeypatch.setattr(Transport, "chunks", stalled_chunks)
    started = transport.entered if phase == "headers" else reading_body
    async with asyncio.timeout(2), asyncio.TaskGroup() as tasks:
        request = tasks.create_task(api.get_content())
        _ = await started.wait()
        _ = request.cancel()
        with pytest.raises(asyncio.CancelledError):
            _ = await request
        await api.queue.join()
        transport.release.set()
        assert await api.get_content() == []
    assert len(transport.requests) == 2


async def test_deadline_releases_http_request(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """A caller deadline frees the worker without a response from the server."""
    api, transport = client
    transport.wait_for_release = True
    with pytest.raises(TimeoutError):
        _ = await api.get_content()
    async with asyncio.timeout(2):
        await api.queue.join()
    transport.wait_for_release = False
    assert await api.get_content() == []


async def test_download_can_outlast_metadata_deadline(
    *, client: tuple[MediaAPIClient, Transport]
) -> None:
    """Downloading bytes can continue after a simultaneous search times out."""
    api, transport = client
    transport.content_type = "application/octet-stream"
    transport.body = b"original media"
    transport.wait_for_release = True

    async with asyncio.timeout(3), asyncio.TaskGroup() as tasks:
        download = tasks.create_task(api.download_file("https://cdn.invalid/file.png"))
        _ = await transport.entered.wait()
        with pytest.raises(TimeoutError):
            _ = await api.get_content()
        assert not download.done()
        transport.release.set()
        assert await download == b"original media"


@pytest.mark.parametrize("recovers", [False, True])
async def test_post_search_retries_a_connection_reset_once(
    *,
    client: tuple[MediaAPIClient, Transport],
    monkeypatch: pytest.MonkeyPatch,
    recovers: bool,
) -> None:
    """A transient search failure can recover with one additional attempt."""
    api, transport = client
    attempts = 0

    @asynccontextmanager
    async def reset_once(
        *, url: str, params: Mapping[str, str | int], headers: dict[str, str]
    ) -> AsyncGenerator[aiohttp.ClientResponse]:
        nonlocal attempts
        attempts += 1
        if attempts == 1 or not recovers:
            msg = "connection reset"
            raise ConnectionResetError(msg)
        async with transport.get(url=url, params=params, headers=headers) as response:
            yield response

    monkeypatch.setattr(api.session, "get", reset_once)
    if recovers:
        assert await api.get_content() == []
    else:
        with pytest.raises(aiohttp.ClientConnectionError):
            _ = await api.get_content()
    assert attempts == 2


async def test_transport_timeout_keeps_its_type_in_diagnostics(
    *,
    client: tuple[MediaAPIClient, Transport],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Report an HTTP timeout under the operation that timed out."""
    api, transport = client

    @asynccontextmanager
    async def time_out(
        *, url: str, params: Mapping[str, str | int], headers: dict[str, str]
    ) -> AsyncGenerator[aiohttp.ClientResponse]:
        async with asyncio.timeout(0):
            _ = await asyncio.Event().wait()
        async with transport.get(url=url, params=params, headers=headers) as response:
            yield response

    monkeypatch.setattr(api.session, "get", time_out)
    with pytest.raises(TimeoutError):
        _ = await api.get_content(
            content_params=ContentParams(tags=["synthetic-private-tag"])
        )
    assert "Media post search failed (TimeoutError" in caplog.text
    assert "caused by CancelledError" in caplog.text
    assert "synthetic-private-tag" not in caplog.text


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
    "values",
    [
        {"max_workers": 0},
        {"request_timeout": -1},
        {"max_requests": 0},
        {"download_timeout": 0},
    ],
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
            download_timeout=values.get("download_timeout", 120),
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
    monkeypatch.setenv("MEDIA_DOWNLOAD_TIMEOUT", "180")
    config = APIConfig.from_env()
    assert config.base_url == "https://example.invalid"
    assert config.max_workers == 2
    assert config.request_timeout == 4
    assert config.download_timeout == 180
    with pytest.raises(ValueError, match="HTTPS"):
        _ = APIConfig("n", "k", "tests", "http://example.invalid")

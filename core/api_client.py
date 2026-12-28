"""Module for interacting with the API asynchronously.

This module provides the MediaAPIClient class, which allows to get media and tags
from the API while respecting rate limits and handling authentication.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import os
import re
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import TYPE_CHECKING, Self
from urllib.parse import urlsplit

import aiohttp
from aiolimiter import AsyncLimiter
from pydantic import JsonValue, TypeAdapter, ValidationError

from core.diagnostics import log_operation_error
from core.exceptions import APIError, EnvVarError, MediaError, MediaFailure
from core.models import Tag
from core.models.media_content import PostDetails, is_media_url, parse_posts
from utils.media.errors import PreparationFailure
from utils.task_utils import cancel_owned_tasks

if TYPE_CHECKING:
    from collections.abc import Coroutine, Mapping, Sequence

    from core.models import MediaContent
    from core.models.enums import Category, DateRange, FileType, Rating, SortOrder

logger = logging.getLogger(__name__)

type ResponseData = JsonValue | bytes

_JSON = TypeAdapter[JsonValue](JsonValue)
_TAGS = TypeAdapter[list[Tag]](list[Tag])
_DEFAULT_DOWNLOAD_TIMEOUT = 120


@dataclass(frozen=True, slots=True)
class _QueueRequest:
    """Request details and the future receiving the result."""

    url: str = field(repr=False)
    params: Mapping[str, str | int] = field(repr=False)
    future: asyncio.Future[ResponseData]
    authenticated: bool
    operation: str


async def _wait_for_request_step[T](
    operation: Coroutine[object, object, T], future: asyncio.Future[ResponseData]
) -> T | None:
    """Run one owned step until it completes or the caller leaves."""
    task = asyncio.create_task(operation)
    try:
        _ = await asyncio.wait((task, future), return_when=asyncio.FIRST_COMPLETED)
        return task.result() if task.done() else None
    finally:
        if not task.done():
            await cancel_owned_tasks((task,))
        elif not task.cancelled():
            # The step can fail on the same turn that its worker is cancelled.
            _ = task.exception()


@dataclass(frozen=True, slots=True)
class ContentParams:
    """Class to hold the parameters for fetching content from the API.

    :param tags: Optional sequence of tags to filter posts.
    :param Rating | None rating: Content rating filter (default: None)
    :param FileType | None file_type: File type filter (default: None)
    :param SortOrder | None sort_order: Sort order for posts (default: None)
    :param DateRange | None date_range: Date range filter (default: None)
    :param int | None max_filesize_mb: Maximum file size in MB (default: None)
    """

    tags: Sequence[str] | None = field(default=None, repr=False)
    rating: Rating | None = None
    file_type: FileType | None = None
    sort_order: SortOrder | None = None
    date_range: DateRange | None = None
    max_filesize_mb: int | None = None

    def build_tags(self) -> str:
        """Build the combined tag string for API requests.

        :return str: formatted tags string
        """
        tags = list(self.tags) if self.tags is not None else []

        # Add new filters
        if self.rating is not None:
            tags.append(f"rating:{self.rating.lower()}")
        if self.file_type is not None:
            tags.append(f"type:{self.file_type.lower()}")
        if self.sort_order is not None:
            tags.append(f"order:{self.sort_order.lower()}")
        if self.date_range is not None:
            tags.append(f"date:{self.date_range.lower()}")
        if self.max_filesize_mb is not None and self.max_filesize_mb != 0:
            tags.append(f"filesize:<={self.max_filesize_mb}MB")

        return " ".join(tags).strip()


@dataclass(frozen=True, slots=True)
# Configuration fields are independent validated API settings.
# pylint: disable-next=too-many-instance-attributes
class APIConfig:
    """Configuration for API client interaction.

    Holds API credentials and settings for managing requests.

    :param str username: API username
    :param str api_key: API key for authentication
    :param str user_agent: User agent string for requests
    :param str base_url: Base URL of the API
    :param int max_workers: Maximum number of concurrent workers (default: 2)
    :param int max_requests: Maximum number of requests per session (default: 2)
    :param int request_timeout: Metadata request timeout in seconds (default: 10)
    :param int download_timeout: Media download timeout in seconds (default: 120)
    """

    username: str = field(repr=False)
    api_key: str = field(repr=False)
    user_agent: str = field(repr=False)
    base_url: str = field(repr=False)
    max_workers: int = 2
    max_requests: int = 2
    request_timeout: int = 10
    max_response_bytes: int = 100 * 1024 * 1024
    download_timeout: int = _DEFAULT_DOWNLOAD_TIMEOUT

    def __post_init__(self) -> None:
        """Validate the base URL format after initialization."""
        if not self.base_url.startswith("https://"):
            msg = "Media API base URL must use HTTPS"
            raise ValueError(msg)
        if (
            min(
                self.max_workers,
                self.max_requests,
                self.request_timeout,
                self.max_response_bytes,
                self.download_timeout,
            )
            <= 0
        ):
            msg = "API concurrency, timeouts and response limits must be positive"
            raise ValueError(msg)

    @classmethod
    def from_env(cls) -> Self:
        """Create config from environment variables.

        :return APIConfig: Config object
        :raises EnvVarError: If any required environment variable is missing
        """
        required_vars = [
            "MEDIA_USERNAME",
            "MEDIA_API_KEY",
            "MEDIA_USER_AGENT",
            "MEDIA_BASE_URL",
        ]
        env_vars = {var: os.getenv(var, "") for var in required_vars}
        if not all(env_vars.values()):
            raise EnvVarError(
                var_name=", ".join(var for var, value in env_vars.items() if not value),
            )

        if env_vars["MEDIA_BASE_URL"].endswith("/"):
            env_vars["MEDIA_BASE_URL"] = env_vars["MEDIA_BASE_URL"][:-1]
            logger.warning(
                "MEDIA_BASE_URL ends with a slash (removed at runtime).",
            )

        def env_int(name: str, default: int) -> int:
            """Get an integer value from an environment variable or a default value."""
            if (value := os.getenv(name)) is None:
                return default
            try:
                return int(value)
            except ValueError:
                logger.warning(
                    "Invalid value for %s. Using default: %d",
                    name,
                    default,
                )
                return default

        return cls(
            username=env_vars["MEDIA_USERNAME"],
            api_key=env_vars["MEDIA_API_KEY"],
            user_agent=env_vars["MEDIA_USER_AGENT"],
            base_url=env_vars["MEDIA_BASE_URL"],
            max_workers=env_int("MEDIA_MAX_WORKERS", 2),
            max_requests=env_int("MEDIA_MAX_REQUESTS", 2),
            request_timeout=env_int("MEDIA_REQUEST_TIMEOUT", 10),
            download_timeout=env_int(
                "MEDIA_DOWNLOAD_TIMEOUT", _DEFAULT_DOWNLOAD_TIMEOUT
            ),
        )


class MediaAPIClient:
    """Asynchronous client for interacting with API.

    ## Example Usage
    .. code:: python

        async def example_usage() -> None:
            client = MediaAPIClient(APIConfig.from_env())
            try:
                results = await client.get_content(
                    content_params=ContentParams(tags=["animal"], rating=Rating.SAFE),
                    limit=5,
                )
                for item in results:
                    print(f"Found media ID: {item.content_id}")
            finally:
                await client.close()
    """

    def __init__(self, config: APIConfig) -> None:
        """Initialize the MediaAPIClient with the given configuration.

        :param APIConfig config: Configuration object with API credentials and settings
        """
        self.config: APIConfig = config
        self.queue: asyncio.Queue[_QueueRequest] = asyncio.Queue(
            maxsize=config.max_requests
        )
        self.limiter: AsyncLimiter = AsyncLimiter(1, 3)
        self._close_task: asyncio.Task[None] | None = None
        self.session: aiohttp.ClientSession = aiohttp.ClientSession(
            headers={"User-Agent": config.user_agent},
            timeout=aiohttp.ClientTimeout(
                max(config.request_timeout, config.download_timeout)
            ),
        )
        self.workers: list[asyncio.Task[None]] = [
            asyncio.create_task(self._worker()) for _ in range(self.config.max_workers)
        ]
        logger.debug("API client initialized")

    def _auth_headers(self) -> dict[str, str]:
        """Create the Basic authorization header for API requests."""
        credentials = f"{self.config.username}:{self.config.api_key}".encode()
        encoded = base64.b64encode(credentials).decode()
        return {"Authorization": f"Basic {encoded}"}

    def canonical_post_url(self, content_id: int) -> str | None:
        """Build a post page URL from the API's HTTPS site root."""
        origin = self.config.base_url
        if content_id <= 0 or not is_media_url(origin):
            return None
        try:
            site = urlsplit(origin)
            if site.port not in (None, 443):
                return None
        except ValueError:
            return None
        host = site.hostname
        if (
            site.path not in ("", "/")
            or "?" in origin
            or "#" in origin
            or host is None
            or not re.fullmatch(r"[a-zA-Z0-9.-]+", host)
        ):
            return None
        return f"https://{host}/posts/{content_id}"

    async def _worker(self) -> None:
        """Own dequeued requests and settle their futures on every exit."""
        while True:
            request = await self.queue.get()
            try:
                if request.future.done():
                    continue
                await _wait_for_request_step(self.limiter.acquire(), request.future)
                if not request.future.done():
                    data = await _wait_for_request_step(
                        self._process_request(request), request.future
                    )
                    if not request.future.done():
                        request.future.set_result(data)
            except asyncio.CancelledError:
                _ = request.future.cancel()
                raise
            # The worker supervisor must settle the future even for unexpected failures.
            except Exception as error:  # noqa: BLE001  # pylint: disable=broad-exception-caught
                self._handle_worker_error(request, error)
            finally:
                self.queue.task_done()

    def _handle_worker_error(
        self,
        request: _QueueRequest,
        error: Exception,
    ) -> None:
        """Log worker errors and propagate them to the waiting future."""
        log_operation_error(
            logger,
            request.operation,
            error,
            unexpected=not isinstance(
                error, (APIError, MediaError, aiohttp.ClientError, OSError)
            ),
        )
        if not request.future.done():
            request.future.set_exception(error)

    async def _process_request(self, request: _QueueRequest) -> ResponseData:
        """Read a bounded response and classify HTTP transport failures."""
        headers = self._auth_headers() if request.authenticated else {}
        try:
            async with self.session.get(
                url=request.url, params=request.params, headers=headers
            ) as response:
                return await self._read_response(
                    response, authenticated=request.authenticated
                )
        except (aiohttp.ClientError, TimeoutError):
            raise
        except OSError as error:
            msg = "Media HTTP transport failed"
            raise aiohttp.ClientConnectionError(msg) from error

    async def _read_response(
        self, response: aiohttp.ClientResponse, *, authenticated: bool
    ) -> ResponseData:
        """Validate response status and decode a bounded payload."""
        if response.status == HTTPStatus.TOO_MANY_REQUESTS:
            msg = "Media API rate limit exceeded (HTTP 429)"
            raise APIError(msg, status=response.status)
        if response.status == HTTPStatus.SERVICE_UNAVAILABLE:
            msg = "Media API temporarily unavailable (HTTP 503)"
            raise APIError(msg, status=response.status)
        response.raise_for_status()
        if not HTTPStatus.OK <= response.status < HTTPStatus.MULTIPLE_CHOICES:
            msg = f"Unexpected media API status: HTTP {response.status}"
            raise APIError(msg, status=response.status)

        content_type: str = response.headers.get("Content-Type", "")
        body = await self._read_body(response, authenticated=authenticated)
        try:
            return (
                _JSON.validate_json(body)
                if "application/json" in content_type
                else bytes(body)
            )
        except ValidationError:
            msg = "Invalid media API JSON response"
            raise APIError(msg) from None

    async def _read_body(
        self, response: aiohttp.ClientResponse, *, authenticated: bool
    ) -> bytearray:
        """Read a bounded number of bytes from the response."""
        body = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            if len(body) + len(chunk) > self.config.max_response_bytes:
                if not authenticated:
                    raise MediaError(MediaFailure.DOWNLOAD_LIMIT_EXCEEDED)
                msg = "API response exceeds the configured size limit"
                raise APIError(msg)
            body.extend(chunk)
        return body

    async def get_content(
        self,
        limit: int = 10,
        content_params: ContentParams | None = None,
        page: str | None = None,
    ) -> list[MediaContent]:
        """Fetch content from the API with the specified parameters.

        :param int limit: Maximum number of posts to retrieve (default: 10, max: 320)
        :param ContentParams | None content_params: Content parameters (default: None)
        :param str | None page: Page number or cursor for pagination (default: None)
        :return: Validated posts with downloadable originals.
        :raises APIError: If the response is invalid or the API limits the request.
        :raises aiohttp.ClientError: If the HTTP request fails.
        :raises TimeoutError: If the request deadline expires.
        """
        if content_params is None:
            content_params = ContentParams()
        params: dict[str, int | str] = {
            "limit": min(limit, 320),
            "tags": content_params.build_tags(),
        }
        if page is not None:
            params["page"] = page
        data = await self._search_posts(params)
        try:
            return parse_posts(data)
        except ValidationError:
            msg = "Invalid media posts response"
            raise APIError(msg) from None

    async def _search_posts(self, params: Mapping[str, str | int]) -> ResponseData:
        """Allow one transport retry within the original search deadline."""
        deadline = asyncio.get_running_loop().time() + self.config.request_timeout
        try:
            return await self._enqueue_request(
                "posts.json", params, "Media post search", deadline_at=deadline
            )
        except (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError) as error:
            if isinstance(
                error, (aiohttp.ClientSSLError, aiohttp.ServerFingerprintMismatch)
            ):
                raise
        return await self._enqueue_request(
            "posts.json", params, "Media post search retry", deadline_at=deadline
        )

    async def get_tags(
        self,
        search: str | None = None,
        category: Category | None = None,
        order: str = "count",
        limit: int = 75,
        page: int | str | None = None,
    ) -> list[Tag]:
        """Fetch tags from the API with the specified parameters.

        :param str | None search: Search term for tag names (default: None)
        :param Category | None category: Category filter for tags (default: None)
        :param str order: Order of the tags (default: "count")
        :param int limit: Maximum number of tags to retrieve (default: 75, max: 320)
        :param int | str | None page: Page number for pagination (default: None)
        :return: Validated tags matching the query.
        :raises APIError: If the response is invalid or the API limits the request.
        :raises aiohttp.ClientError: If the HTTP request fails.
        :raises TimeoutError: If the request deadline expires.
        """
        params: dict[str, int | str] = {
            "search[order]": order,
            "search[hide_empty]": "true",
            "limit": min(limit, 320),
        }
        if search is not None:
            params["search[name_matches]"] = search
        if category is not None:
            params["search[category]"] = category
        if page is not None:
            params["page"] = page
        data = await self._enqueue_request("tags.json", params, "Media tag search")
        try:
            return _TAGS.validate_python(data)
        except ValidationError:
            msg = "Invalid media tags response"
            raise APIError(msg) from None

    async def get_post_details(self, post_id: int) -> PostDetails | None:
        """Look up current metadata for one known post using the shared API queue.

        :param post_id: The expected source post ID.
        :return: Validated metadata, or None if removed or inaccessible.
        :raises APIError: If the response is invalid or the service is unavailable.
        """
        try:
            data = await self._enqueue_request(
                f"posts/{post_id}.json", {"mode": "extended"}, "Media post details"
            )
        except aiohttp.ClientResponseError as error:
            if error.status in (
                HTTPStatus.FORBIDDEN,
                HTTPStatus.NOT_FOUND,
                HTTPStatus.GONE,
            ):
                return None
            raise
        try:
            post = PostDetails.model_validate(data)
        except ValidationError:
            msg = "Invalid media post details response"
            raise APIError(msg) from None
        if post.content_id != post_id:
            msg = "Unexpected post ID in media API response"
            raise APIError(msg)
        return None if post.deleted is True else post

    async def download_file(self, url: str) -> bytes:
        """Download the binary data of a media original.

        :param str url: URL of the file to download
        :return bytes: Binary data of the downloaded file
        :raises APIError: If the URL or response is invalid.
        :raises aiohttp.ClientError: If the HTTP request fails.
        :raises TimeoutError: If the request deadline expires.
        """
        if not is_media_url(url):
            raise MediaError(MediaFailure.DOWNLOAD_FAILED)
        try:
            response = await self._submit(
                url, {}, "Media download", authenticated=False
            )
        except TimeoutError as error:
            raise MediaError(MediaFailure.DOWNLOAD_TIMEOUT) from error
        except aiohttp.ClientResponseError as error:
            reason = (
                PreparationFailure.SOURCE_MISSING
                if error.status in (HTTPStatus.NOT_FOUND, HTTPStatus.GONE)
                else MediaFailure.DOWNLOAD_FAILED
            )
            raise MediaError(reason) from error
        except (APIError, aiohttp.ClientError) as error:
            raise MediaError(MediaFailure.DOWNLOAD_FAILED) from error
        if not isinstance(response, bytes):
            raise MediaError(MediaFailure.DOWNLOAD_FAILED)
        return response

    async def _enqueue_request(
        self,
        endpoint: str,
        params: Mapping[str, str | int],
        operation: str,
        *,
        deadline_at: float | None = None,
    ) -> ResponseData:
        """Queue an authenticated request to an API endpoint."""
        url = f"{self.config.base_url}/{endpoint}"
        return await self._submit(
            url, params, operation, authenticated=True, deadline_at=deadline_at
        )

    async def _submit(
        self,
        url: str,
        params: Mapping[str, str | int],
        operation: str,
        *,
        authenticated: bool,
        deadline_at: float | None = None,
    ) -> ResponseData:
        """Bound queued work and apply a deadline covering queueing and network I/O."""
        if self._close_task is not None:
            msg = "API client is closed"
            raise APIError(msg)
        future = asyncio.Future[ResponseData]()
        try:
            self.queue.put_nowait(
                _QueueRequest(url, params, future, authenticated, operation)
            )
        except asyncio.QueueFull as error:
            msg = "API request queue is full"
            raise APIError(msg) from error
        timeout = (
            self.config.request_timeout
            if authenticated
            else self.config.download_timeout
        )
        deadline = (
            asyncio.timeout(timeout)
            if deadline_at is None
            else asyncio.timeout_at(deadline_at)
        )
        try:
            async with deadline:
                return await future
        except TimeoutError as error:
            if deadline.expired():
                log_operation_error(
                    logger, f"{operation} deadline", error, unexpected=False
                )
            raise

    async def close(self) -> None:
        """Stop accepting requests and finish cleanup even if a caller is cancelled."""
        if self._close_task is None:
            self._close_task = asyncio.create_task(self._close_resources())
        await asyncio.shield(self._close_task)

    async def _close_resources(self) -> None:
        """Cancel pending work, settle callers, and release the HTTP session."""
        for worker in self.workers:
            _ = worker.cancel()
        try:
            _ = await asyncio.gather(*self.workers, return_exceptions=True)
            while not self.queue.empty():
                future = self.queue.get_nowait().future
                if not future.done():
                    _ = future.cancel()
                self.queue.task_done()
        finally:
            await self.session.close()

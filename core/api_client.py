"""Module for interacting with the API asynchronously.

This module provides the MediaAPIClient class, which allows to get media and tags
from the API while respecting rate limits and handling authentication.
"""

import asyncio
import base64
import logging
import os
from collections.abc import Mapping
from dataclasses import dataclass
from http import HTTPStatus
from typing import Self
from urllib.parse import urlsplit

import aiohttp
from aiolimiter import AsyncLimiter
from pydantic import JsonValue, TypeAdapter

from core.exceptions import APIError, EnvVarError
from core.models import ContentResponse, TagResponse
from core.models.enums import Category, DateRange, FileType, Rating, SortOrder

logger = logging.getLogger(__name__)

type ResponseData = JsonValue | bytes
type ResponseResult = tuple[int, ResponseData]
type QueueRequest = tuple[str, Mapping[str, str | int], asyncio.Future[ResponseResult]]


@dataclass(frozen=True, slots=True)
class ContentParams:
    """Class to hold the parameters for fetching content from the API.

    :param list[str] | None tags: List of tags to filter posts (default: None)
    :param Rating | None rating: Content rating filter (default: None)
    :param FileType | None file_type: File type filter (default: None)
    :param SortOrder | None sort_order: Sort order for posts (default: None)
    :param DateRange | None date_range: Date range filter (default: None)
    :param int | None max_filesize_mb: Maximum file size in MB (default: None)
    """

    tags: list[str] | None = None
    rating: Rating | None = None
    file_type: FileType | None = None
    sort_order: SortOrder | None = None
    date_range: DateRange | None = None
    max_filesize_mb: int | None = None

    def build_tags(self) -> str:
        """Build the combined tag string for API requests.

        :return str: formatted tags string
        """
        tags = self.tags.copy() if self.tags else []

        # Add new filters
        if self.rating:
            tags.append(f"rating:{self.rating.lower()}")
        if self.file_type:
            tags.append(f"type:{self.file_type.lower()}")
        if self.sort_order:
            tags.append(f"order:{self.sort_order.lower()}")
        if self.date_range:
            tags.append(f"date:{self.date_range.lower()}")
        if self.max_filesize_mb:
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
    :param int request_timeout: Request timeout in seconds (default: 10)
    """

    username: str
    api_key: str
    user_agent: str
    base_url: str
    max_workers: int = 2
    max_requests: int = 2
    request_timeout: int = 10
    max_response_bytes: int = 100 * 1024 * 1024

    def __post_init__(self) -> None:
        """Validate the base URL format after initialization."""
        if not self.base_url.startswith("https://"):
            msg = "Base URL must start with https:// (got %s)"
            logger.error(msg, self.base_url)
            raise ValueError(msg % self.base_url)
        if (
            min(
                self.max_workers,
                self.max_requests,
                self.request_timeout,
                self.max_response_bytes,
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
                for item in results.posts:
                    print(f"Found media ID: {item.content_id}")
            finally:
                await client.close()
    """

    def __init__(self, config: APIConfig) -> None:
        """Initialize the MediaAPIClient with the given configuration.

        :param APIConfig config: Configuration object with API credentials and settings
        """
        self.config: APIConfig = config
        self.queue: asyncio.Queue[QueueRequest] = asyncio.Queue(
            maxsize=config.max_requests
        )
        self.limiter: AsyncLimiter = AsyncLimiter(1, 3)
        self._closed: bool = False
        self._close_task: asyncio.Task[None] | None = None
        self.session: aiohttp.ClientSession = aiohttp.ClientSession(
            headers={"User-Agent": config.user_agent},
            timeout=aiohttp.ClientTimeout(self.config.request_timeout),
        )
        self.workers: list[asyncio.Task[None]] = [
            asyncio.create_task(self._worker()) for _ in range(self.config.max_workers)
        ]
        logger.debug("API client initialized")

    def _create_headers(self) -> dict[str, str]:
        """Create headers for API requests, including authentication.

        :return Dict[str, str]: Headers with User-Agent and Authorization
        :raises ValueError: If username or API key is missing
        """
        auth: str = base64.b64encode(
            f"{self.config.username}:{self.config.api_key}".encode(),
        ).decode()
        return {
            "User-Agent": self.config.user_agent,
            "Authorization": f"Basic {auth}",
        }

    async def _worker(self) -> None:
        """Process requests from the queue indefinitely.

        This method runs a worker loop that handles queued requests while respecting
        rate limits and concurrency constraints.
        """
        while True:
            request: QueueRequest | None = None
            try:
                request = await self.queue.get()
                await self._execute_request(request)
            except asyncio.CancelledError:
                self._handle_worker_cancellation(request)
                raise
            # The worker supervisor must settle the future even for unexpected failures.
            except Exception as error:  # noqa: BLE001  # pylint: disable=broad-exception-caught
                self._handle_worker_error(request, error)
            finally:
                if request is not None:
                    self.queue.task_done()

    async def _execute_request(self, request: QueueRequest) -> None:
        """Process a queued request while respecting worker and rate limits."""
        url, params, future = request
        async with self.limiter:
            if future.done():
                return
            await self._process_request(url, params, future)

    def _handle_worker_cancellation(self, request: QueueRequest | None) -> None:
        """Clean up a request when the worker is cancelled."""
        if request is None:
            return
        url, _, future = request
        logger.debug("Worker cancelled while processing %s.", url)
        if not future.done():
            _ = future.cancel()

    def _handle_worker_error(
        self,
        request: QueueRequest | None,
        error: Exception,
    ) -> None:
        """Log worker errors and propagate them to the waiting future."""
        url = request[0] if request else None
        logger.error("Worker error on %s.", url, exc_info=error)
        if request is None:
            return
        future = request[2]
        if not future.done():
            future.set_exception(error)

    async def _process_request(
        self,
        url: str,
        params: Mapping[str, str | int],
        future: asyncio.Future[ResponseResult],
    ) -> None:
        """Process a single API request and set the result on the future.

        :param str url: The API endpoint URL
        :param dict[str, Any] params: Query parameters for the request
        :param asyncio.Future future: Future to set the result or exception
        """
        logger.debug("Processing request: %s", url)
        # Media URLs can point to a separate CDN; never forward API credentials there.
        headers = (
            self._create_headers()
            if urlsplit(url).netloc == urlsplit(self.config.base_url).netloc
            and urlsplit(url).scheme == "https"
            else {}
        )
        async with self.session.get(
            url=url, params=params, headers=headers
        ) as response:
            if response.status in (
                HTTPStatus.TOO_MANY_REQUESTS,
                HTTPStatus.SERVICE_UNAVAILABLE,
            ):
                if not future.done():
                    future.set_exception(APIError("API rate limit exceeded"))
                return
            response.raise_for_status()

            content_type: str = response.headers.get("Content-Type", "")
            body = bytearray()
            async for chunk in response.content.iter_chunked(65536):
                if len(body) + len(chunk) > self.config.max_response_bytes:
                    msg = "API response exceeds the configured size limit"
                    raise APIError(msg)
                body.extend(chunk)
            data: ResponseData = (
                TypeAdapter[JsonValue](JsonValue).validate_json(body)
                if "application/json" in content_type
                else bytes(body)
            )
            if not future.done():
                future.set_result((response.status, data))

    async def get_content(
        self,
        limit: int = 10,
        content_params: ContentParams | None = None,
        page: str | None = None,
    ) -> ContentResponse:
        """Fetch content from the API with the specified parameters.

        :param int limit: Maximum number of posts to retrieve (default: 10, max: 320)
        :param ContentParams | None content_params: Content parameters (default: None)
        :param str | None page: Page number or cursor for pagination (default: None)
        :return ContentResponse: Model containing the API response
        :raises APIError: If the API response is not a dictionary
        :raises ClientConnectorError: If cannot connect to the API
        :raises Exception: (also) If the API request fails or returns an error
        """
        if content_params is None:
            content_params = ContentParams()  # defaults are none
        params: dict[str, int | str] = {
            "limit": min(limit, 320),
            "tags": content_params.build_tags(),
        }
        if page is not None:
            params["page"] = page
        logger.debug("Fetching posts with params: %s", params)
        data = await self._enqueue_request("posts.json", params)
        if not isinstance(data, dict):
            msg = "API response is not a dictionary"
            raise APIError(msg)
        logger.debug("Fetched posts: %s", data)
        return ContentResponse.model_validate(data)

    async def get_tags(
        self,
        search: str | None = None,
        category: Category | None = None,
        order: str = "count",
        limit: int = 75,
        page: int | str | None = None,
    ) -> TagResponse:
        """Fetch tags from the API with the specified parameters.

        :param str | None search: Search term for tag names (default: None)
        :param Category | None category: Category filter for tags (default: None)
        :param str order: Order of the tags (default: "count")
        :param int limit: Maximum number of tags to retrieve (default: 75, max: 320)
        :param int | str | None page: Page number for pagination (default: None)
        :return TagResponse: TagResponse containing the API response
        :raises Exception: If the API request fails or returns an error
        :raises APIError: If the API response is not a dictionary
        """
        params: dict[str, bool | int | str] = {
            "search[order]": order,
            "search[hide_empty]": "true",
            # "search[status]": "active",
            "limit": min(limit, 320),
        }
        if search is not None:
            params["search[name_matches]"] = search
        if category is not None:
            params["search[category]"] = category
        if page is not None:
            params["page"] = page
        data = await self._enqueue_request("tags.json", params)
        if not isinstance(data, (dict, list)):
            msg = "API response is not a dictionary"
            raise APIError(msg)
        logger.debug("Fetched tags: %s", data)
        return TagResponse.model_validate(data)

    async def download_file(self, url: str) -> bytes:
        """Download a file from the API and return the binary data.

        :param str url: URL of the file to download
        :return bytes: Binary data of the downloaded file
        :raises Exception: If the API request fails or returns an error
        :raises APIError: If the response is not bytes
        """
        parsed = urlsplit(url)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
        ):
            msg = "Media URL must be an absolute HTTPS URL without credentials"
            raise APIError(msg)
        response = await self._enqueue_url_request(url)
        if not isinstance(response, bytes):
            msg = "Invalid response"
            raise APIError(msg)
        return response

    async def _enqueue_request(
        self,
        endpoint: str | None,
        params: Mapping[str, str | int],
    ) -> ResponseData:
        """Enqueue a request and await the response.

        :param str endpoint: API endpoint (e.g., "posts.json")
        :param dict[str, Any] params: Query parameters for the request
        :return ResponseData: Processed API response
        :raises APIError: If the API status code indicates an error
        :raises ClientConnectorError: If cannot connect to the API
        """
        url = f"{self.config.base_url}/{endpoint}"
        return await self._submit(url, params)

    async def _enqueue_url_request(self, url: str) -> ResponseData:
        return await self._submit(url, {})

    async def _submit(self, url: str, params: Mapping[str, str | int]) -> ResponseData:
        """Bound queued work and apply a deadline covering queueing and network I/O."""
        if self._closed:
            msg = "API client is closed"
            raise APIError(msg)
        future = asyncio.Future[ResponseResult]()
        try:
            self.queue.put_nowait((url, params, future))
        except asyncio.QueueFull as error:
            msg = "API request queue is full"
            raise APIError(msg) from error
        async with asyncio.timeout(self.config.request_timeout):
            status, data = await future
        return self._process_response(data, status)

    def _process_response(self, data: ResponseData, status: int) -> ResponseData:
        """Process the API response and handle errors.

        :param ResponseData data: Response data from the API
        :param int status: HTTP status code
        :return ResponseData: Parsed response data
        :raises APIError: If the status code indicates an error

        """
        if HTTPStatus(status).is_success:
            return data
        reason = (
            data.get("reason", "Unknown error")
            if isinstance(data, dict)
            else "Unknown error"
        )
        msg = f"API Error {HTTPStatus(status)}: {reason}"
        raise APIError(msg)

    async def close(self) -> None:
        """Stop accepting requests and finish cleanup even if a caller is cancelled."""
        if self._close_task is None:
            self._closed = True
            self._close_task = asyncio.create_task(self._close_resources())
        await asyncio.shield(self._close_task)

    async def _close_resources(self) -> None:
        """Cancel pending work, settle callers, and release the HTTP session."""
        for worker in self.workers:
            _ = worker.cancel()
        try:
            _ = await asyncio.gather(*self.workers, return_exceptions=True)
            while not self.queue.empty():
                _, _, future = self.queue.get_nowait()
                if not future.done():
                    _ = future.cancel()
                self.queue.task_done()
        finally:
            await self.session.close()

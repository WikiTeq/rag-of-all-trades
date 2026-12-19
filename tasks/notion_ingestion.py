# Standard library imports
import logging
import time
from collections.abc import Iterator
from datetime import datetime
from typing import Any

# Third-party imports
from notion_client import Client
from notion_client.errors import APIResponseError
from pydantic import BaseModel, Field

# Local imports
from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.parse import parse_list, parse_timestamp
from utils.text import slugify

logger = logging.getLogger(__name__)


class NotionMetadataSchema(BaseModel):
    id: str = Field(description="ID of the Notion page")
    title: str = Field(description="Notion page title, empty when unavailable")
    url: str = Field(description="Notion page URL, derived from the page ID when unavailable")
    created_time: datetime | None = Field(description="Page creation timestamp, or null when unavailable")
    parent_type: str | None = Field(description="Notion parent type, or null when unavailable")
    parent_id: str | None = Field(description="Parent ID, or null for workspace parents or when unavailable")
    created_by: str | None = Field(description="Creator display name, or null when unresolved")
    last_edited_by: str | None = Field(description="Last editor display name, or null when unresolved")
    public_url: str | None = Field(
        default=None, description="Public page URL, omitted when unavailable", exclude_if=lambda value: not value
    )


class NotionIngestionJob(IngestionJob):
    """Ingestion connector for Notion workspaces.

    Uses the official Notion SDK (notion-client 3.0.0) for all API interactions:
    page discovery via Search API, content fetching via Blocks API,
    database querying via DataSources API, and user resolution via Users API.

    Configuration (config.yaml):
        - config.integration_token: Notion integration token (required)
        - config.page_ids: Comma-separated list of page IDs to ingest (optional)
        - config.database_ids: Comma-separated list of database IDs to ingest (optional)
        - config.request_delay: Seconds to sleep between page reads, default 0 (optional)

    If neither page_ids nor database_ids are provided, all accessible pages and
    databases in the workspace are ingested (load-all mode).
    """

    metadata_schemas = (NotionMetadataSchema,)

    LOAD_MODE_ALL = "all"
    LOAD_MODE_SELECTIVE = "selective"

    @property
    def source_type(self) -> str:
        return "notion"

    def __init__(self, config: dict):
        super().__init__(config)
        self._user_cache: dict[str, str | None] = {}

        cfg = config.get("config", {})

        self.integration_token = cfg.get("integration_token", "").strip()
        if not self.integration_token:
            raise ValueError("integration_token is required in Notion connector config")

        self.page_ids: list[str] = parse_list(cfg.get("page_ids", ""))
        self.database_ids: list[str] = parse_list(cfg.get("database_ids", ""))

        self.request_delay = float(cfg.get("request_delay", 0))
        if self.request_delay < 0:
            raise ValueError("request_delay must be non-negative")

        self._client = Client(auth=self.integration_token)

        load_mode = self.LOAD_MODE_ALL if not self.page_ids and not self.database_ids else self.LOAD_MODE_SELECTIVE
        logger.info(
            f"Initialized Notion connector "
            f"(mode={load_mode}, page_ids={self.page_ids}, "
            f"database_ids={self.database_ids}, request_delay={self.request_delay})"
        )

    def list_items(self) -> Iterator[IngestionItem]:
        """Discover Notion pages and yield one IngestionItem per page.

        In load-all mode uses the Search API to discover all accessible pages.
        In selective mode resolves configured page_ids and database_ids.
        Trashed pages are always skipped.
        """
        logger.info(f"[{self.source_name}] Discovering Notion pages")

        if not self.page_ids and not self.database_ids:
            yield from self._search_all_pages()
        else:
            yield from self._selective_pages()

    def get_raw_content(self, item: IngestionItem) -> str:
        """Fetch and return the full text content of a Notion page by
        recursively reading all blocks via the Blocks API.

        An optional request_delay is applied after each page read.
        """
        page_id: str = item.source_ref
        try:
            text = self._read_page(page_id)
        except (APIResponseError, KeyError, TypeError, RecursionError) as e:  # noqa: BLE001
            logger.error(f"[{self.source_name}] Failed to read page {page_id}: {e}")
            return ""
        finally:
            if self.request_delay > 0:
                time.sleep(self.request_delay)
        return text or ""

    def get_item_name(self, item: IngestionItem) -> str:
        """Return a filesystem-safe name derived from the page title, falling back to page ID."""
        title = item._metadata_cache.get("title", "")
        name = title if title else item.source_ref
        return slugify(name)

    def get_item_checksum(self, item: IngestionItem) -> str | None:
        """Return a checksum derived from the page's last-edited time, so unchanged
        pages skip the block walk in get_raw_content().

        Returns None when last_modified is unavailable, falling back to content-based MD5.
        """
        if item.last_modified is None:
            return None
        return f"{item.source_ref}:{item.last_modified.isoformat()}"

    def get_extra_metadata(self, item: IngestionItem, content: str, metadata: dict[str, Any]) -> dict[str, Any]:
        """Return Notion-specific metadata fields."""
        page_id: str = item.source_ref
        cache = item._metadata_cache
        # Preserve nullable fields while omitting an unavailable public URL.
        return NotionMetadataSchema(
            id=page_id,
            title=cache.get("title", ""),
            url=cache.get("url") or f"https://notion.so/{page_id.replace('-', '')}",
            created_time=cache.get("created_time"),
            parent_type=cache.get("parent_type"),
            parent_id=cache.get("parent_id"),
            created_by=cache.get("created_by"),
            last_edited_by=cache.get("last_edited_by"),
            public_url=cache.get("public_url"),
        ).model_dump()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _read_page(self, page_id: str, num_tabs: int = 0) -> str:
        """Recursively read all text blocks of a Notion page using the Blocks API.

        Fetches children of the given block_id with pagination, extracts
        rich_text content, and recurses into child blocks.
        """
        result_lines = []
        cursor = None

        while True:
            kwargs: dict[str, Any] = {"block_id": page_id, "page_size": 100}
            if cursor:
                kwargs["start_cursor"] = cursor

            data = self._client.blocks.children.list(**kwargs)

            for block in data.get("results", []):
                block_type = block.get("type", "")
                block_obj = block.get(block_type, {})
                text_parts = []

                if "rich_text" in block_obj:
                    for rich_text in block_obj["rich_text"]:
                        content = rich_text.get("plain_text", "")
                        if content:
                            prefix = "\t" * num_tabs
                            text_parts.append(prefix + content)

                if block.get("has_children"):
                    children_text = self._read_page(block["id"], num_tabs=num_tabs + 1)
                    text_parts.append(children_text)

                if text_parts:
                    result_lines.append("\n".join(text_parts))

            if not data.get("has_more"):
                break
            cursor = data["next_cursor"]

        return "\n".join(result_lines)

    def _search_all_pages(self) -> Iterator[IngestionItem]:
        """Use the Notion Search API to yield all non-trashed pages."""
        kwargs: dict[str, Any] = {
            "filter": {"value": "page", "property": "object"},
            "page_size": 100,
        }
        total = 0
        while True:
            try:
                data = self._client.search(**kwargs)
            except APIResponseError as e:
                logger.error(f"[{self.source_name}] Search API request failed: {e}")
                break

            for page in data.get("results", []):
                item = self._page_to_item(page)
                if item:
                    total += 1
                    yield item

            if not data.get("has_more"):
                break
            kwargs["start_cursor"] = data["next_cursor"]

        logger.info(f"[{self.source_name}] Total pages discovered via search: {total}")

    def _selective_pages(self) -> Iterator[IngestionItem]:
        """Yield items for explicitly configured page_ids and database_ids."""
        for page_id in self.page_ids:
            try:
                page = self._client.pages.retrieve(page_id=page_id)
                item = self._page_to_item(page)
                if item:
                    yield item
            except APIResponseError as e:
                logger.error(f"[{self.source_name}] Failed to fetch page {page_id}: {e}")

        for db_id in self.database_ids:
            try:
                pages = list(self._query_database(db_id))
            except APIResponseError as e:
                logger.error(f"[{self.source_name}] Failed to query database {db_id}: {e}")
                continue
            logger.info(f"[{self.source_name}] Database {db_id}: found {len(pages)} page(s)")
            for page in pages:
                item = self._page_to_item(page)
                if item:
                    yield item

    def _query_database(self, database_id: str) -> Iterator[dict[str, Any]]:
        """Yield all page objects contained in a Notion database.

        A database id is not queryable directly under Notion-Version 2025-09-03 —
        it must first be resolved to its underlying data source id(s) via
        `databases.retrieve`, and each data source queried in turn.
        """
        db = self._client.databases.retrieve(database_id=database_id)
        data_source_ids = [ds["id"] for ds in db.get("data_sources", [])]
        if not data_source_ids:
            logger.warning(
                f"[{self.source_name}] Database {database_id} resolved to zero data sources; "
                "skipping query. This may indicate an empty database, a truncated API response, "
                "or an unsupported Notion-Version."
            )

        for data_source_id in data_source_ids:
            kwargs: dict[str, Any] = {"page_size": 100}
            while True:
                data = self._client.data_sources.query(data_source_id, **kwargs)
                for result in data.get("results", []):
                    if result.get("object") == "page":
                        yield result
                if not data.get("has_more"):
                    break
                kwargs["start_cursor"] = data["next_cursor"]

    def _page_to_item(self, page: dict[str, Any]) -> IngestionItem | None:
        """Convert a Notion page object to an IngestionItem, or None if trashed."""
        if page.get("in_trash") or page.get("archived"):
            return None

        page_id: str = page.get("id", "")

        last_modified = parse_timestamp(page.get("last_edited_time"))
        created_time = parse_timestamp(page.get("created_time"))

        title = self._extract_title(page)
        parent = page.get("parent", {})
        created_by = self._resolve_user_name((page.get("created_by") or {}).get("id"))
        last_edited_by = self._resolve_user_name((page.get("last_edited_by") or {}).get("id"))

        item = IngestionItem(
            id=f"notion:{page_id}",
            source_ref=page_id,
            last_modified=last_modified,
        )
        item._metadata_cache.update(
            {
                "title": title,
                "url": page.get("url"),
                "public_url": page.get("public_url"),
                "created_time": created_time,
                "parent_type": parent.get("type"),
                "parent_id": (None if parent.get("type") == "workspace" else parent.get(parent.get("type"))),
                "created_by": created_by,
                "last_edited_by": last_edited_by,
            }
        )
        return item

    def _resolve_user_name(self, user_id: str | None) -> str | None:
        """Resolve a Notion user ID to a display name via the Users API.

        Results are cached per connector instance to avoid redundant API calls.
        Returns None if the user_id is missing or the request fails (e.g. 403
        when the integration lacks user information capabilities).
        """
        if not user_id:
            return None
        if user_id in self._user_cache:
            return self._user_cache[user_id]
        try:
            user = self._client.users.retrieve(user_id=user_id)
            name = user.get("name")
        except APIResponseError as e:
            logger.warning(f"[{self.source_name}] Could not resolve user {user_id}: {e}")
            name = None
        self._user_cache[user_id] = name
        return name

    @staticmethod
    def _extract_title(page: dict[str, Any]) -> str:
        """Extract the page title from Notion page properties."""
        properties = page.get("properties", {})
        for prop in properties.values():
            if prop.get("type") == "title":
                title_parts = prop.get("title", [])
                return "".join(t.get("plain_text", "") for t in title_parts)
        return ""

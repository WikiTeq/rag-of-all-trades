# Standard library imports
import logging
import re
from collections.abc import Iterator
from typing import Any

# Third-party imports
import requests
from pydantic import BaseModel, Field

# Local imports
from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.cache import CachedResolver
from utils.http import RetrySession
from utils.parse import parse_timestamp
from utils.text import html_to_markdown, slugify

logger = logging.getLogger(__name__)


class PipedriveMetadataSchema(BaseModel):
    entity_type: str = Field(description="Pipedrive entity type, e.g. deals or persons")
    pipedrive_id: str = Field(description="Pipedrive record ID as a string")
    title: str = Field(description="Human-readable record title")
    url: str = Field(description="Pipedrive app URL of the record")
    add_time: str = Field(description="ISO timestamp when the record was created")
    update_time: str = Field(description="ISO timestamp when the record was last updated")


_MARKDOWN_LEADER_RE = re.compile(r"^[#*\->`~\s]+")

# Pipedrive REST API base URL
_API_BASE = "https://api.pipedrive.com/v1"

# All supported entity types and their API endpoints
_ENTITY_ENDPOINTS: dict[str, str] = {
    "activities": "/activities",
    "deals": "/deals",
    "notes": "/notes",
    "organizations": "/organizations",
    "persons": "/persons",
    "products": "/products",
    "projects": "/projects",
    "leads": "/leads",
    "tasks": "/tasks",
    "mails": "/mailbox/mailThreads",
}

# Entity types that support the Pipedrive filter_id API param
_FILTERABLE_ENTITIES = {
    "activities",
    "deals",
    "organizations",
    "persons",
    "products",
    "projects",
    "leads",
}


class PipedriveClient:
    """Thin wrapper around the Pipedrive REST API v1.

    Handles authentication (api_token query param), pagination
    (start / more_items_in_collection), and retries with backoff on
    429 / 5xx responses via RetrySession.
    """

    def __init__(self, api_token: str, max_retries: int):
        self._retry = RetrySession(max_retries=max_retries)
        self._retry._session.params = {"api_token": api_token}  # type: ignore[assignment]

        # Cached resolvers for ID → name lookups
        self._user_resolver = CachedResolver(self._fetch_user, logger)
        self._pipeline_resolver = CachedResolver(self._fetch_pipeline, logger)
        self._stage_resolver = CachedResolver(self._fetch_stage, logger)

        # Fetch company domain once for building app URLs (e.g. "teqinc" → teqinc.pipedrive.com)
        try:
            me = self.get("/users/me")
            self.company_domain: str = (me.get("data") or {}).get("company_domain") or "app"
        except (requests.exceptions.RequestException, TypeError, AttributeError, KeyError) as exc:
            logger.warning("Failed to fetch Pipedrive company domain, falling back to app.pipedrive.com: %s", exc)
            self.company_domain = "app"

    def get(self, path: str, params: dict | None = None) -> dict:
        """Perform a GET request with retry/backoff logic."""
        url = f"{_API_BASE}{path}"
        resp = self._retry.get(url, params=params)
        resp.raise_for_status()
        return resp.json()

    def get_external(self, url: str, timeout: int = 30) -> requests.Response:
        """Fetch an external URL without the Pipedrive api_token session params."""
        resp = requests.get(url, timeout=timeout)
        resp.raise_for_status()
        return resp

    def paginate(self, path: str, params: dict | None = None, limit: int | None = None) -> Iterator[dict]:
        """Yield all records from a paginated Pipedrive endpoint."""
        params = dict(params or {})
        params.setdefault("limit", 100)
        start = 0
        yielded = 0

        while True:
            params["start"] = start
            data = self.get(path, params)

            if not data.get("success"):
                logger.error(f"Pipedrive API error for {path}: {data.get('error')}")
                break

            records = data.get("data") or []
            if not records:
                break

            for record in records:
                yield record
                yielded += 1
                if limit is not None and yielded >= limit:
                    return

            pagination = (data.get("additional_data") or {}).get("pagination") or {}
            if not pagination.get("more_items_in_collection"):
                break

            start = pagination.get("next_start", start + len(records))

    def _fetch_user(self, user_id: int) -> str | None:
        """Fetch a user's display name from the API."""
        data = self.get(f"/users/{user_id}")
        return (data.get("data") or {}).get("name") or None

    def _fetch_pipeline(self, pipeline_id: int) -> str | None:
        """Fetch a pipeline's name from the API."""
        data = self.get(f"/pipelines/{pipeline_id}")
        return (data.get("data") or {}).get("name") or None

    def _fetch_stage(self, stage_id: int) -> str | None:
        """Fetch a stage's name from the API."""
        data = self.get(f"/stages/{stage_id}")
        return (data.get("data") or {}).get("name") or None

    def resolve_user(self, user_id: int | None) -> str:
        """Resolve a user ID to a display name, with caching."""
        if user_id is None:
            return ""
        return self._user_resolver.resolve(user_id) or str(user_id)

    def resolve_pipeline(self, pipeline_id: int | None) -> str:
        """Resolve a pipeline ID to its name, with caching."""
        if pipeline_id is None:
            return ""
        return self._pipeline_resolver.resolve(pipeline_id) or str(pipeline_id)

    def resolve_stage(self, stage_id: int | None) -> str:
        """Resolve a stage ID to its name, with caching."""
        if stage_id is None:
            return ""
        return self._stage_resolver.resolve(stage_id) or str(stage_id)

    @property
    def base_url(self) -> str:
        return f"https://{self.company_domain}.pipedrive.com"


class PipedriveIngestionJob(IngestionJob):
    """Ingestion connector for Pipedrive CRM.

    Fetches CRM records from the Pipedrive REST API v1 and stores them in the
    vector store. Supports activities, deals, notes, organizations, persons,
    products, projects, leads, tasks, and mails.

    Configuration (config.yaml):
        - config.api_token: Pipedrive API token (required)
        - config.load_types: list of entity types to ingest (optional, default: all)
        - config.max_items: global per-entity fetch limit (optional, default: unlimited)
        - config.max_retries: retry count for failed/rate-limited requests (optional, default: 3)
        - config.filter_mail_folders: mail folders to include (optional, default: [inbox])
        - config.filter_activities_updated_since: ISO date string (optional)
        - config.filter_deals_updated_since: ISO date string (optional)
        - config.filter_deals_stages_ids: list of stage IDs to include (optional)
        - config.filter_activities_filter_id: Pipedrive filter ID for activities (optional)
        - config.filter_deals_filter_id: Pipedrive filter ID for deals (optional)
        - config.filter_organizations_filter_id: Pipedrive filter ID for organizations (optional)
        - config.filter_persons_filter_id: Pipedrive filter ID for persons (optional)
        - config.filter_products_filter_id: Pipedrive filter ID for products (optional)
        - config.filter_projects_filter_id: Pipedrive filter ID for projects (optional)
        - config.filter_leads_filter_id: Pipedrive filter ID for leads (optional)
    """

    metadata_schemas = (PipedriveMetadataSchema,)

    @property
    def source_type(self) -> str:
        return "pipedrive"

    def __init__(self, config: dict):
        super().__init__(config)

        cfg = config.get("config", {})

        self.api_token = cfg.get("api_token", "").strip()
        if not self.api_token:
            raise ValueError("api_token is required in Pipedrive connector config")

        # Entity types to load
        raw_types = cfg.get("load_types") or list(_ENTITY_ENDPOINTS.keys())
        self.load_types: list[str] = [t.strip() for t in raw_types if t.strip()]
        unknown = set(self.load_types) - set(_ENTITY_ENDPOINTS)
        if unknown:
            raise ValueError(f"Unknown load_types: {unknown}. Valid: {list(_ENTITY_ENDPOINTS)}")

        # Global per-entity limit
        raw_max = cfg.get("max_items")
        if raw_max is not None:
            try:
                self.max_items: int | None = int(raw_max)
            except (ValueError, TypeError) as exc:
                raise ValueError(f"Invalid max_items value {raw_max!r}: {exc}") from exc
        else:
            self.max_items = None

        self.max_retries = int(cfg.get("max_retries", 3))

        # Mail folder filter
        self.filter_mail_folders: list[str] = cfg.get("filter_mail_folders") or ["inbox"]

        # Date filters
        self.filter_activities_updated_since: str | None = cfg.get("filter_activities_updated_since")
        self.filter_deals_updated_since: str | None = cfg.get("filter_deals_updated_since")

        # Stage filter for deals
        self.filter_deals_stages_ids: list[str] = cfg.get("filter_deals_stages_ids") or []

        # Per-entity filter IDs
        self.filter_ids: dict[str, str | None] = {
            entity: cfg.get(f"filter_{entity}_filter_id") for entity in _FILTERABLE_ENTITIES
        }

        self._client = PipedriveClient(
            api_token=self.api_token,
            max_retries=self.max_retries,
        )

        logger.info(f"Initialized Pipedrive connector (load_types={self.load_types}, max_items={self.max_items})")

    def list_items(self) -> Iterator[IngestionItem]:
        """Yield one IngestionItem per Pipedrive record across all configured entity types."""
        for entity_type in self.load_types:
            logger.info(f"[{self.source_name}] Listing {entity_type}")
            endpoint = _ENTITY_ENDPOINTS[entity_type]
            base_params = self._build_list_params(entity_type)

            # For mails, the API accepts one folder per request (string param);
            # iterate over each configured folder separately.
            if entity_type == "mails" and self.filter_mail_folders:
                folders = self.filter_mail_folders
            else:
                folders = [None]  # sentinel: run once without a folder override

            seen_ids: set = set()
            count = 0

            for folder in folders:
                params = dict(base_params)
                if folder is not None:
                    params["folder"] = folder

                try:
                    for record in self._client.paginate(endpoint, params=params, limit=self.max_items):
                        # paginate() enforces limit per folder; this guard accumulates
                        # across folders (e.g. mails) so the total stays within max_items.
                        if self.max_items is not None and count >= self.max_items:
                            break
                        # Client-side stage filter for multi-stage deal configs
                        if entity_type == "deals" and len(self.filter_deals_stages_ids) > 1:
                            if str(record.get("stage_id", "")) not in [str(s) for s in self.filter_deals_stages_ids]:
                                continue
                        if entity_type == "mails":
                            # The mailThreads endpoint returns thread stubs, not individual
                            # messages. Fetch each thread's messages separately so every
                            # email is ingested as its own IngestionItem. Thread metadata
                            # is stored under the "_thread" key for use in content/metadata
                            # builders.
                            thread_id = record.get("id")
                            if thread_id in seen_ids:
                                continue
                            seen_ids.add(thread_id)
                            messages_resp = self._client.get(f"/mailbox/mailThreads/{thread_id}/mailMessages")
                            for message in messages_resp.get("data") or []:
                                if self.max_items is not None and count >= self.max_items:
                                    break
                                message_id = message.get("id")
                                updated_at = parse_timestamp(message.get("update_time") or message.get("add_time"))
                                yield IngestionItem(
                                    id=f"pipedrive:mails:{message_id}",
                                    source_ref={"type": "mails", "data": {**message, "_thread": record}},
                                    last_modified=updated_at,
                                )
                                count += 1
                            continue
                        record_id = record.get("id")
                        if record_id in seen_ids:
                            continue
                        seen_ids.add(record_id)
                        updated_at = parse_timestamp(
                            record.get("update_time") or record.get("updated_at") or record.get("add_time")
                        )
                        yield IngestionItem(
                            id=f"pipedrive:{entity_type}:{record_id}",
                            source_ref={"type": entity_type, "data": record},
                            last_modified=updated_at,
                        )
                        count += 1
                    if self.max_items is not None and count >= self.max_items:
                        break
                except requests.RequestException as exc:
                    logger.error(f"[{self.source_name}] Failed to list {entity_type}: {exc}")
                except (KeyError, TypeError) as exc:
                    logger.error(f"[{self.source_name}] Failed to parse {entity_type} response: {exc}")
                    raise

    def get_raw_content(self, item: IngestionItem) -> str:
        """Build Markdown-formatted content for a Pipedrive record."""
        entity_type = item.source_ref["type"]
        record = item.source_ref["data"]

        specific_builder = getattr(self, f"_build_{entity_type}_content", None)
        if specific_builder:
            content = specific_builder(record)
        else:
            content = self._build_generic_content(entity_type, record)

        return content

    def get_item_name(self, item: IngestionItem) -> str:
        """Return a filesystem-safe identifier: ``pipedrive_{type}_{id}``."""
        entity_type = item.source_ref["type"]
        record = item.source_ref["data"]
        record_id = record.get("id")
        return slugify(f"pipedrive_{entity_type}_{record_id}")

    def get_extra_metadata(self, item: IngestionItem, _content: str, _metadata: dict[str, Any]) -> dict[str, Any]:
        """Return Pipedrive-specific metadata fields."""
        record = item.source_ref["data"]
        entity_type = item.source_ref["type"]

        extra = PipedriveMetadataSchema(
            entity_type=entity_type,
            pipedrive_id=str(record.get("id", "")),
            title=self._record_title(entity_type, record),
            url=self._build_record_url(entity_type, record),
            add_time=record.get("add_time", "") or "",
            update_time=record.get("update_time") or record.get("updated_at", "") or "",
        ).model_dump()

        # Entity-specific metadata extensions
        extender = getattr(self, f"_extend_{entity_type}_metadata", None)
        if extender:
            extra.update(extender(record))

        return extra

    def _build_deals_content(self, record: dict) -> str:
        """Build Markdown content for a Deal record.

        Resolves pipeline and stage IDs to human-readable names via the API cache.
        """
        parts: list[str] = []
        title = record.get("title", "") or ""
        parts.append(f"# Deal: {title}\n")

        pipeline_name = self._client.resolve_pipeline(record.get("pipeline_id"))
        stage_name = self._client.resolve_stage(record.get("stage_id"))
        if pipeline_name:
            parts.append(f"**Pipeline:** {pipeline_name}")
        if stage_name:
            parts.append(f"**Stage:** {stage_name}")

        status = record.get("status", "") or ""
        if status:
            parts.append(f"**Status:** {status}")

        value = record.get("value")
        currency = record.get("currency", "") or ""
        if value is not None:
            parts.append(f"**Value:** {value} {currency}".strip())

        owner = record.get("owner_name") or self._client.resolve_user(record.get("owner_id") or record.get("user_id"))
        if owner:
            parts.append(f"**Owner:** {owner}")

        org_name = record.get("org_name", "") or ""
        person_name = record.get("person_name", "") or ""
        if org_name:
            parts.append(f"**Organization:** {org_name}")
        if person_name:
            parts.append(f"**Contact:** {person_name}")

        close_time = record.get("close_time") or record.get("expected_close_date", "") or ""
        if close_time:
            parts.append(f"**Expected Close:** {close_time}")

        return "\n".join(parts)

    def _build_notes_content(self, record: dict) -> str:
        """Build Markdown content for a Note record.

        Appends any comments on the note fetched via a separate API call.
        """
        parts: list[str] = []
        content = record.get("content", "") or ""
        parts.append("# Note\n")
        if content.strip():
            parts.append(html_to_markdown(content))

        # Fetch and append comments
        note_id = record.get("id")
        if note_id:
            comments_md = self._fetch_note_comments(note_id)
            if comments_md:
                parts.append(comments_md)

        return "\n\n".join(parts)

    def _build_activities_content(self, record: dict) -> str:
        """Build Markdown content for an Activity record.

        The activity note field may contain HTML (e.g. from Pipedrive's rich-text
        editor), so it is converted to plain text via html_to_markdown before embedding.
        """
        parts: list[str] = []
        subject = record.get("subject", "") or ""
        parts.append(f"# Activity: {subject}\n")

        activity_type = record.get("type", "") or ""
        if activity_type:
            parts.append(f"**Type:** {activity_type}")

        due_date = record.get("due_date", "") or ""
        due_time = record.get("due_time", "") or ""
        if due_date:
            parts.append(f"**Due:** {due_date} {due_time}".strip())

        done = record.get("done")
        parts.append(f"**Done:** {'Yes' if done else 'No'}")

        note = record.get("note", "") or ""
        if note.strip():
            parts.append(f"\n{html_to_markdown(note)}")

        user_id = record.get("user_id") or record.get("assigned_to_user_id")
        owner = record.get("owner_name") or self._client.resolve_user(user_id)
        if owner:
            parts.append(f"**Assigned to:** {owner}")

        deal_title = record.get("deal_title", "") or ""
        org_name = record.get("org_name", "") or ""
        person_name = record.get("person_name", "") or ""
        if deal_title:
            parts.append(f"**Deal:** {deal_title}")
        if org_name:
            parts.append(f"**Organization:** {org_name}")
        if person_name:
            parts.append(f"**Person:** {person_name}")

        return "\n".join(parts)

    def _build_persons_content(self, record: dict) -> str:
        """Build Markdown content for a Person record.

        Emails and phones are returned as lists of objects by the API, so each
        entry is iterated to extract its ``value`` field.
        """
        parts: list[str] = []
        name = record.get("name", "") or ""
        parts.append(f"# Person: {name}\n")

        org_name = record.get("org_name") or (record.get("org_id") or {}).get("name", "") or ""
        if org_name:
            parts.append(f"**Organization:** {org_name}")

        emails = record.get("email") or []
        if isinstance(emails, list):
            for e in emails:
                if e.get("value"):
                    parts.append(f"**Email:** {e['value']}")
        phones = record.get("phone") or []
        if isinstance(phones, list):
            for p in phones:
                if p.get("value"):
                    parts.append(f"**Phone:** {p['value']}")

        owner = record.get("owner_name") or self._client.resolve_user(record.get("owner_id"))
        if owner:
            parts.append(f"**Owner:** {owner}")

        return "\n".join(parts)

    def _build_organizations_content(self, record: dict) -> str:
        """Build Markdown content for an Organization record."""
        parts: list[str] = []
        name = record.get("name", "") or ""
        parts.append(f"# Organization: {name}\n")

        address = record.get("address", "") or ""
        if address:
            parts.append(f"**Address:** {address}")

        owner = record.get("owner_name") or self._client.resolve_user(record.get("owner_id"))
        if owner:
            parts.append(f"**Owner:** {owner}")

        return "\n".join(parts)

    def _build_products_content(self, record: dict) -> str:
        """Build Markdown content for a Product record.

        Prices are capped at 3 entries to avoid overwhelming the embedding context.
        """
        parts: list[str] = []
        name = record.get("name", "") or ""
        parts.append(f"# Product: {name}\n")

        code = record.get("code", "") or ""
        if code:
            parts.append(f"**Code:** {code}")

        description = record.get("description", "") or ""
        if description.strip():
            parts.append(f"\n{html_to_markdown(description)}")

        price_list = record.get("prices") or []
        for price_entry in price_list[:3]:
            currency = price_entry.get("currency", "")
            price = price_entry.get("price")
            if price is not None:
                parts.append(f"**Price ({currency}):** {price}")

        return "\n".join(parts)

    def _build_projects_content(self, record: dict) -> str:
        """Build Markdown content for a Project record."""
        parts: list[str] = []
        title = record.get("title", "") or ""
        parts.append(f"# Project: {title}\n")

        status = record.get("status", "") or ""
        if status:
            parts.append(f"**Status:** {status}")

        description = record.get("description", "") or ""
        if description.strip():
            parts.append(f"\n{html_to_markdown(description)}")

        owner_id = record.get("owner_id")
        owner = self._client.resolve_user(owner_id)
        if owner:
            parts.append(f"**Owner:** {owner}")

        return "\n".join(parts)

    def _build_leads_content(self, record: dict) -> str:
        """Build Markdown content for a Lead record.

        Organization and person are nested objects in the Leads API response,
        unlike other entity types where they appear as flat name fields.
        """
        parts: list[str] = []
        title = record.get("title", "") or ""
        parts.append(f"# Lead: {title}\n")

        owner_id = record.get("owner_id")
        owner = self._client.resolve_user(owner_id)
        if owner:
            parts.append(f"**Owner:** {owner}")

        org_name = (record.get("organization") or {}).get("name", "") or ""
        person_name = (record.get("person") or {}).get("name", "") or ""
        if org_name:
            parts.append(f"**Organization:** {org_name}")
        if person_name:
            parts.append(f"**Contact:** {person_name}")

        return "\n".join(parts)

    def _build_tasks_content(self, record: dict) -> str:
        """Build Markdown content for a Task record.

        The assignee_id is resolved to a name via the API since the Tasks endpoint
        does not return the assignee name directly.
        """
        parts: list[str] = []
        title = record.get("title", "") or ""
        parts.append(f"# Task: {title}\n")

        assignee_id = record.get("assignee_id")
        assignee = self._client.resolve_user(assignee_id)
        if assignee:
            parts.append(f"**Assigned to:** {assignee}")

        due_date = record.get("due_date", "") or ""
        if due_date:
            parts.append(f"**Due:** {due_date}")

        done = record.get("done")
        parts.append(f"**Done:** {'Yes' if done else 'No'}")

        description = record.get("description", "") or ""
        if description.strip():
            parts.append(f"\n{html_to_markdown(description)}")

        return "\n".join(parts)

    def _build_mails_content(self, record: dict) -> str:
        """Build Markdown content for an individual mail message."""
        parts: list[str] = []
        subject = record.get("subject", "") or ""
        parts.append(f"# Mail: {subject}\n")

        from_addr = record.get("from") or []
        if isinstance(from_addr, list):
            for f in from_addr:
                name = f.get("name") or f.get("email_address", "")
                if name:
                    parts.append(f"**From:** {name}")

        to_addr = record.get("to") or []
        if isinstance(to_addr, list):
            recipients = [
                t.get("name") or t.get("email_address", "") for t in to_addr if t.get("name") or t.get("email_address")
            ]
            if recipients:
                parts.append(f"**To:** {', '.join(recipients)}")

        # body_url is a pre-signed Cloudfront URL (24h expiry) that contains the
        # full email body. include_body=1 only returns a snippet, not the full text.
        message_id = record.get("id")
        msg_resp = self._client.get(f"/mailbox/mailMessages/{message_id}")
        body_url = (msg_resp.get("data") or {}).get("body_url")

        body = ""
        if body_url:
            try:
                resp = self._client.get_external(body_url)
                raw = resp.text
                body = html_to_markdown(raw) if raw.lstrip().startswith("<") else raw
            except Exception:
                logger.warning("[%s] Failed to fetch mail body for message %s", self.source_name, message_id)

        if not body.strip():
            body = record.get("snippet", "") or ""

        if not body.strip():
            logger.warning("[%s] Empty body for mail message %s", self.source_name, message_id)

        if body.strip():
            parts.append(f"\n{body}")

        return "\n\n".join(parts)

    def _build_generic_content(self, entity_type: str, record: dict) -> str:
        """Fallback: render all string/number fields as a Markdown list."""
        record_id = record.get("id", "")
        lines: list[str] = [f"# {entity_type.replace('_', ' ').title()}: {record_id}\n"]
        for key, value in record.items():
            if isinstance(value, str | int | float | bool) and value not in (None, ""):
                lines.append(f"- **{key}:** {value}")
        return "\n".join(lines)

    def _extend_deals_metadata(self, record: dict) -> dict:
        """Return Deal-specific metadata fields for the vector store."""
        return {
            "pipeline": self._client.resolve_pipeline(record.get("pipeline_id")),
            "stage": self._client.resolve_stage(record.get("stage_id")),
            "status": record.get("status", "") or "",
            "owner": record.get("owner_name")
            or self._client.resolve_user(record.get("owner_id") or record.get("user_id")),
            "org_name": record.get("org_name", "") or "",
            "person_name": record.get("person_name", "") or "",
            "value": str(record.get("value", "") or ""),
            "currency": record.get("currency", "") or "",
        }

    def _extend_notes_metadata(self, record: dict) -> dict:
        """Return Note-specific metadata fields including author and linked entity IDs."""
        author_id = (record.get("user") or {}).get("id") or record.get("user_id")
        return {
            "author": (record.get("user") or {}).get("name") or self._client.resolve_user(author_id),
            "linked_deal_id": str(record.get("deal_id") or ""),
            "linked_org_id": str(record.get("org_id") or ""),
            "linked_person_id": str(record.get("person_id") or ""),
            "linked_project_id": str(record.get("project_id") or ""),
            "activity_flag": str(record.get("active_flag", "") or ""),
        }

    def _extend_activities_metadata(self, record: dict) -> dict:
        """Return Activity-specific metadata fields for the vector store."""
        user_id = record.get("user_id") or record.get("assigned_to_user_id")
        return {
            "activity_type": record.get("type", "") or "",
            "done": str(record.get("done", "") or ""),
            "due_date": record.get("due_date", "") or "",
            "assigned_to": record.get("owner_name") or self._client.resolve_user(user_id),
            "deal_title": record.get("deal_title", "") or "",
            "org_name": record.get("org_name", "") or "",
            "person_name": record.get("person_name", "") or "",
        }

    def _extend_persons_metadata(self, record: dict) -> dict:
        """Return Person-specific metadata fields for the vector store."""
        org = record.get("org_id") or {}
        return {
            "org_name": record.get("org_name") or (org.get("name") if isinstance(org, dict) else "") or "",
            "owner": record.get("owner_name") or self._client.resolve_user(record.get("owner_id")),
        }

    def _extend_organizations_metadata(self, record: dict) -> dict:
        """Return Organization-specific metadata fields for the vector store."""
        return {
            "address": record.get("address", "") or "",
            "owner": record.get("owner_name") or self._client.resolve_user(record.get("owner_id")),
        }

    def _extend_tasks_metadata(self, record: dict) -> dict:
        """Return Task-specific metadata fields for the vector store."""
        return {
            "assignee": self._client.resolve_user(record.get("assignee_id")),
            "due_date": record.get("due_date", "") or "",
            "done": str(record.get("done", "") or ""),
        }

    def _build_list_params(self, entity_type: str) -> dict:
        """Build query params for the list endpoint based on config filters."""
        params: dict = {}

        # If a filter_id is set for this entity, use it (takes priority)
        filter_id = self.filter_ids.get(entity_type)
        if filter_id and entity_type in _FILTERABLE_ENTITIES:
            params["filter_id"] = filter_id
            return params

        if entity_type == "activities":
            if self.filter_activities_updated_since:
                params["updated_since"] = self.filter_activities_updated_since

        elif entity_type == "deals":
            if self.filter_deals_updated_since:
                params["updated_since"] = self.filter_deals_updated_since
            if self.filter_deals_stages_ids:
                # Single stage: push to API. Multiple stages: list_items handles client-side filtering.
                if len(self.filter_deals_stages_ids) == 1:
                    params["stage_id"] = self.filter_deals_stages_ids[0]

        # folder param for mails is injected per-folder in list_items.

        return params

    def _fetch_note_comments(self, note_id: int) -> str:
        """Fetch comments for a note and return them as a Markdown string."""
        try:
            data = self._client.get(f"/notes/{note_id}/comments")
            comments = data.get("data") or []
        except requests.RequestException as exc:
            logger.warning(f"[{self.source_name}] Failed to fetch comments for note {note_id}: {exc}")
            return ""
        except (KeyError, TypeError) as exc:
            logger.warning(f"[{self.source_name}] Failed to parse comments for note {note_id}: {exc}")
            return ""

        if not comments:
            return ""

        lines: list[str] = ["## Comments"]
        for comment in comments:
            user_name = (comment.get("user") or {}).get("name") or ""
            add_time = comment.get("add_time", "") or ""
            content = comment.get("content", "") or ""
            lines.append(f"**{user_name}** ({add_time}):\n{html_to_markdown(content)}")

        return "\n\n".join(lines)

    def _build_record_url(self, entity_type: str, record: dict) -> str:
        """Build a Pipedrive app URL for the given record."""
        record_id = record.get("id")
        if not record_id:
            return ""
        if entity_type == "activities":
            return f"{self._client.base_url}/activities/list/user/everyone?selected={record_id}&tab=activity"

        # Notes have no standalone page; link to the primary linked entity instead.
        if entity_type == "notes":
            for linked_id, path in (
                (record.get("deal_id"), "deal"),
                (record.get("person_id"), "person"),
                (record.get("org_id"), "organization"),
                (record.get("lead_id"), "lead"),
                (record.get("project_id"), "project"),
            ):
                if linked_id:
                    return f"{self._client.base_url}/{path}/{linked_id}/detail"
            return ""

        _url_paths = {
            "deals": "deal",
            "persons": "person",
            "organizations": "organization",
            "leads": "lead",
            "products": "product",
            "projects": "project",
        }
        path = _url_paths.get(entity_type)
        if path:
            return f"{self._client.base_url}/{path}/{record_id}/detail"
        return ""

    def _record_title(self, entity_type: str, record: dict) -> str:
        """Extract a human-readable title from a record."""
        for key in ("title", "subject", "name", "content"):
            val = record.get(key)
            if val and isinstance(val, str):
                if key == "content":
                    val = html_to_markdown(val[:2000])
                    for line in val.splitlines():
                        line = _MARKDOWN_LEADER_RE.sub("", line).strip()
                        if line:
                            val = line
                            break
                    else:
                        return f"{entity_type}:{record.get('id', '')}"
                return val[:120]
        return f"{entity_type}:{record.get('id', '')}"

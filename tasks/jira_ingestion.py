import logging
from collections.abc import Iterator
from typing import Any

from jira import JIRA
from pyadf import Document as ADFDocument
from pyadf import PyADFError
from pydantic import BaseModel, Field

from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.parse import parse_bool, parse_timestamp
from utils.text import slugify

logger = logging.getLogger(__name__)


class JiraMetadataSchema(BaseModel):
    url: str = Field(description="Browse URL of the Jira issue")
    title: str = Field(description="Issue summary")
    id: str = Field(coerce_numbers_to_str=True, description="Numeric Jira issue ID")
    assignee: str = Field(description="Display name of the issue assignee, empty when unassigned")
    reporter: str = Field(description="Display name of the issue reporter")
    status: str = Field(description="Workflow status name")
    labels: list[str] = Field(description="Labels applied to the issue")
    project: str = Field(description="Project name the issue belongs to")
    priority: str = Field(description="Priority name")


class JiraIngestionJob(IngestionJob):
    """Ingestion connector for Jira Cloud and on-premise instances.

    Fetches issues via JQL, converts their content to Markdown, and stores
    them in the vector store. Supports Basic auth (email + API token) and
    Personal Access Token (PAT) auth.

    Bonus: Optionally fetches the top N comments per issue when
    ``load_comments`` is True in the connector config.

    Configuration (config.yaml):
        - config.server_url: Jira server URL (required)
        - config.jql: JQL query to select issues (required)
        - config.auth_type: "basic" or "token" (required)
        - config.email: User email for basic auth (required when auth_type=basic)
        - config.api_token: API token / PAT (required)
        - config.max_results: Maximum number of issues to fetch (optional, default 50)
        - config.load_comments: Whether to load issue comments (optional, default False)
        - config.max_comments: Maximum comments to include per issue (optional, default 10)
        - config.rest_api_version: Jira REST API version, "3" or "2" (optional, default "3").
          Version 3 returns descriptions and comments as ADF, which is converted to Markdown.
          Jira Server / Data Center has no version 3 API and needs "2".
        - config.schedules: Celery schedule in seconds (optional)
    """

    metadata_schemas = (JiraMetadataSchema,)

    @property
    def source_type(self) -> str:
        return "jira"

    def __init__(self, config: dict):
        super().__init__(config)

        cfg = config.get("config", {})

        # Required fields
        self.server_url = cfg.get("server_url", "").rstrip("/")
        if not self.server_url:
            raise ValueError("server_url is required in Jira connector config")

        self.jql = cfg.get("jql", "").strip()
        if not self.jql:
            raise ValueError("jql is required in Jira connector config")

        self.auth_type = cfg.get("auth_type", "").lower()
        if self.auth_type not in ("basic", "token"):
            raise ValueError("auth_type must be 'basic' or 'token' in Jira connector config")

        self.api_token = cfg.get("api_token", "").strip()
        if not self.api_token:
            raise ValueError("api_token is required in Jira connector config")

        if self.auth_type == "basic":
            self.email = cfg.get("email", "").strip()
            if not self.email:
                raise ValueError("email is required when auth_type is 'basic' in Jira connector config")
        else:
            self.email = None

        # Optional fields
        self.max_results = int(cfg.get("max_results", 50))
        if self.max_results <= 0:
            raise ValueError("max_results must be positive")

        self.load_comments = parse_bool(cfg.get("load_comments", False))
        self.max_comments = int(cfg.get("max_comments", 10))
        if self.max_comments <= 0:
            raise ValueError("max_comments must be positive")

        self.rest_api_version = str(cfg.get("rest_api_version", "3"))
        if self.rest_api_version not in ("2", "3"):
            raise ValueError("rest_api_version must be '2' or '3' in Jira connector config")

        # Build authenticated JIRA client
        self._jira = self._build_client()

        logger.info(
            f"Initialized Jira connector for {self.server_url} "
            f"(auth={self.auth_type}, jql={self.jql!r}, "
            f"max_results={self.max_results}, load_comments={self.load_comments})"
        )

    def _build_client(self) -> JIRA:
        """Construct an authenticated JIRA client."""
        if self.auth_type == "basic":
            return JIRA(
                server=self.server_url,
                basic_auth=(self.email, self.api_token),
                options={"rest_api_version": self.rest_api_version},
            )
        else:
            # Personal Access Token — supported by Jira Server / Data Center
            # and by Atlassian Cloud when passed as a Bearer token.
            options = {
                "server": self.server_url,
                "headers": {"Authorization": f"Bearer {self.api_token}"},
                "rest_api_version": self.rest_api_version,
            }
            return JIRA(options=options)

    # ------------------------------------------------------------------
    # IngestionJob abstract method implementations
    # ------------------------------------------------------------------

    def list_items(self) -> Iterator[IngestionItem]:
        """Query Jira with the configured JQL and yield one IngestionItem per issue."""
        logger.info(f"[{self.source_name}] Listing issues with JQL: {self.jql!r}")

        fetched = 0
        if self._jira._is_cloud:
            fetched = yield from self._list_items_cloud(fetched)
        else:
            fetched = yield from self._list_items_server(fetched)

        logger.info(f"[{self.source_name}] Found {fetched} issue(s)")

    def _list_items_cloud(self, fetched: int) -> Iterator[IngestionItem]:
        """Paginate using nextPageToken (Jira Cloud)."""
        next_page_token = None

        while fetched < self.max_results:
            batch_limit = min(100, self.max_results - fetched)
            try:
                issues = self._jira.enhanced_search_issues(
                    self.jql,
                    nextPageToken=next_page_token,
                    maxResults=batch_limit,
                    fields="summary,description,status,assignee,reporter,labels,project,priority,issuetype,updated,created,comment",
                )
            except Exception as e:
                logger.error(f"[{self.source_name}] Failed to search issues: {e}")
                break

            if not issues:
                break

            for issue in issues:
                if fetched >= self.max_results:
                    break
                updated_at = parse_timestamp(getattr(issue.fields, "updated", None))
                yield IngestionItem(
                    id=f"jira:{issue.key}",
                    source_ref=issue,
                    last_modified=updated_at,
                )
                fetched += 1

            next_page_token = issues.nextPageToken
            if not next_page_token:
                break

        return fetched

    def _list_items_server(self, fetched: int) -> Iterator[IngestionItem]:
        """Paginate using startAt offset (Jira Server/Data Center)."""
        start_at = 0

        while fetched < self.max_results:
            batch_limit = min(100, self.max_results - fetched)
            try:
                issues = self._jira.search_issues(
                    self.jql,
                    startAt=start_at,
                    maxResults=batch_limit,
                    fields="summary,description,status,assignee,reporter,labels,project,priority,issuetype,updated,created,comment",
                )
            except Exception as e:
                logger.error(f"[{self.source_name}] Failed to search issues: {e}")
                break

            if not issues:
                break

            for issue in issues:
                if fetched >= self.max_results:
                    break
                updated_at = parse_timestamp(getattr(issue.fields, "updated", None))
                yield IngestionItem(
                    id=f"jira:{issue.key}",
                    source_ref=issue,
                    last_modified=updated_at,
                )
                fetched += 1

            if len(issues) < batch_limit:
                break

            start_at += len(issues)

        return fetched

    def get_raw_content(self, item: IngestionItem) -> str:
        """Build Markdown-formatted content from a Jira issue.

        Converts summary + description to Markdown, then appends the top N
        comments if comment loading is enabled. Caches the issue URL in the
        item's metadata cache for use in get_document_metadata().
        """
        issue = item.source_ref

        # Cache issue URL for metadata
        permalink = issue.permalink()
        item._metadata_cache["issue_url"] = permalink

        parts: list[str] = []

        summary = getattr(issue.fields, "summary", "") or ""
        parts.append(f"# {summary}\n")

        # Read the raw JSON: the jira library wraps ADF objects in non-dict PropertyHolder instances.
        description = issue.raw["fields"].get("description") or ""
        if isinstance(description, dict):
            description = self._adf_to_markdown(description, f"{issue.key} description")
        description = description.strip()
        if description:
            parts.append(description)

        if self.load_comments:
            comments_md = self._build_comments_section(issue)
            if comments_md:
                parts.append(comments_md)

        return "\n\n".join(parts)

    def get_item_name(self, item: IngestionItem) -> str:
        """Return a filesystem-safe identifier for the issue (e.g. ``PROJ-123``)."""
        issue = item.source_ref
        key = getattr(issue, "key", "") or item.id
        return slugify(key, max_len=255)

    def get_extra_metadata(self, item: IngestionItem, content: str, metadata: dict[str, Any]) -> dict[str, Any]:
        """Return Jira-specific metadata fields."""
        issue = item.source_ref
        fields = issue.fields

        return JiraMetadataSchema(
            url=item._metadata_cache.get("issue_url", ""),
            title=getattr(fields, "summary", "") or "",
            id=issue.id,
            assignee=self._safe_display_name(getattr(fields, "assignee", None)),
            reporter=self._safe_display_name(getattr(fields, "reporter", None)),
            status=self._safe_get(fields, "status", "name") or "",
            labels=list(getattr(fields, "labels", []) or []),
            project=self._safe_get(fields, "project", "name") or "",
            priority=self._safe_get(fields, "priority", "name") or "",
        ).model_dump()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _build_comments_section(self, issue: Any) -> str:
        """Fetch and format the top N comments for an issue as Markdown."""
        try:
            comments = self._jira.comments(issue, max_results=self.max_comments, order_by="-created")
        except Exception as e:
            logger.warning(f"[{self.source_name}] Failed to fetch comments for {issue.key}: {e}")
            return ""

        if not comments:
            return ""

        lines: list[str] = []
        for comment in comments:
            author = self._safe_display_name(getattr(comment, "author", None))
            created = getattr(comment, "created", "") or ""
            body = comment.raw.get("body") or ""
            if body == "":
                continue
            if isinstance(body, dict):
                body = self._adf_to_markdown(body, f"{issue.key} comment {getattr(comment, 'id', '')}")
            body = body.strip()
            if not body:
                continue
            lines.append(f"**{author}** ({created}):\n{body}")

        if not lines:
            return ""

        return "\n\n".join(["## Comments", *lines])

    def _adf_to_markdown(self, node: dict, where: str) -> str:
        """Convert an Atlassian Document Format (ADF) node to Markdown.

        pyadf rejects some node types (for example ``decisionList`` and ``layoutColumn``). When it
        rejects a node, convert each child on its own and keep only the plain text of the leaves that
        pyadf still rejects, so the rest of the document keeps its formatting.
        """
        doc = node if node.get("type") == "doc" else {"version": 1, "type": "doc", "content": [node]}
        try:
            return ADFDocument(doc).to_markdown()
        except PyADFError as e:
            logger.warning(
                f"[{self.source_name}] pyadf could not convert {node.get('type')} in {where}, "
                f"converting its children separately: {str(e).splitlines()[0]}"
            )
        children = node.get("content") or []
        if not children:
            return "\n".join(JiraIngestionJob._adf_text_nodes(node))
        parts = (self._adf_to_markdown(child, where) for child in children)
        return "\n\n".join(part for part in parts if part.strip())

    @staticmethod
    def _adf_text_nodes(node: Any) -> Iterator[str]:
        """Yield the text of every ADF text node, in document order."""
        if isinstance(node, dict):
            if node.get("type") == "text":
                yield node.get("text", "")
            for child in node.get("content", []):
                yield from JiraIngestionJob._adf_text_nodes(child)

    @staticmethod
    def _safe_display_name(obj: Any) -> str:
        """Extract ``displayName`` from a Jira user object, or return empty string."""
        if obj is None:
            return ""
        return getattr(obj, "displayName", "") or ""

    @staticmethod
    def _safe_get(fields: Any, attr: str, sub_attr: str) -> str | None:
        """Safely navigate two levels of attribute access."""
        obj = getattr(fields, attr, None)
        if obj is None:
            return None
        return getattr(obj, sub_attr, None)

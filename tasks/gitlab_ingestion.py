# Standard library imports
import hashlib
import logging
import re
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any, Literal
from urllib.parse import quote

# Third-party imports
import gitlab
from llama_index.readers.gitlab import GitLabIssuesReader, GitLabRepositoryReader
from pydantic import BaseModel, Field

# Local imports
from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.parse import parse_bool, parse_list, parse_timestamp
from utils.text import slugify

logger = logging.getLogger(__name__)


class GitLabMetadataSchema(BaseModel):
    gitlab_url: str = Field(description="Base URL of the GitLab instance")


class GitLabIssueMetadataSchema(GitLabMetadataSchema):
    item_type: Literal["issue"] = Field(description="Metadata item type for GitLab issues")
    title: str = Field(description="Issue title, taken from the first line of the document")
    issue_number: str = Field(description="Project-scoped issue number as a string")
    state: str | None = Field(description="GitLab issue state, empty when absent")
    labels: list[str] | None = Field(description="Issue labels, an empty list when absent")
    url: str | None = Field(description="Issue URL, preferring the GitLab web page")
    assignee: str | None = Field(default=None, description="Assignee username, omitted when absent")
    author: str | None = Field(default=None, description="Author username, omitted when absent")
    closed_at: str | None = Field(default=None, description="Issue closure timestamp, omitted when absent")


class GitLabFileMetadataSchema(GitLabMetadataSchema):
    item_type: Literal["file"] = Field(description="Metadata item type for GitLab repository files")
    file_path: str | None = Field(description="File path relative to the repository root")
    gitlab_file_name: str | None = Field(description="File name as returned by GitLab, or the ingestion key")
    url: str = Field(description="GitLab web URL for the repository file at the configured ref")


class GitLabIngestionJob(IngestionJob):
    """Ingestion connector for GitLab repositories and issues.

    Uses LlamaIndex GitLabRepositoryReader and GitLabIssuesReader for all
    discovery and content fetching. No reader logic is duplicated here.

    Configuration (config.yaml):
        - config.gitlab_url: GitLab server URL (required, e.g. "https://gitlab.com")
        - config.personal_token: GitLab personal access token (required)
        - config.project_id: GitLab project ID, integer (required). Ingests that
          project's repository files and, if include_issues is set, its issues.
        - config.ref: Branch or commit ref for repository files (optional, default "main")
        - config.path: Sub-directory path to limit repository file loading (optional)
        - config.file_path: Single file path to load, instead of a directory (optional)
        - config.recursive: Whether to recurse into sub-directories (optional, default True)
        - config.files_iterator: Use iterator pagination for repository files to fetch all pages (optional, default True)
        - config.include_issues: Whether to ingest issues (optional, default False)
        - config.issues_state: Issue state filter "opened"/"closed"/"all" (optional, default "opened")
        - config.issues_labels: Comma-separated label filter (optional)
        - config.issues_assignee: Assignee username or ID filter (optional)
        - config.issues_author: Author username or ID filter (optional)
        - config.issues_milestone: Milestone title filter (optional)
        - config.issues_search: Free-text search filter (optional)
        - config.issues_get_all: Fetch all pages of issues (optional, default True;
          set to False to cap at the first page, GitLab's default page size of 20)
        - config.issues_confidential: Filter by confidential flag (optional)
        - config.issues_created_after: Only issues created after this ISO-8601 timestamp (optional)
        - config.issues_created_before: Only issues created before this ISO-8601 timestamp (optional)
        - config.issues_updated_after: Only issues updated after this ISO-8601 timestamp (optional)
        - config.issues_updated_before: Only issues updated before this ISO-8601 timestamp (optional)
        - config.issues_iids: Filter by specific issue IIDs (optional); a YAML list
          of integers or a comma-separated string ("1,2,3"), like issues_labels
        - config.issues_type: Issue type filter "issue"/"incident"/"test_case"/"task" (optional)
        - config.issues_non_archived: Exclude issues from archived projects (optional)
        - config.issues_scope: Scope filter "created_by_me"/"assigned_to_me"/"all" (optional)
    """

    metadata_schemas = (GitLabFileMetadataSchema, GitLabIssueMetadataSchema)

    @property
    def source_type(self) -> str:
        return "gitlab"

    def __init__(self, config: dict):
        super().__init__(config)

        cfg = config.get("config", {})

        # Auth
        self.gitlab_url = cfg.get("gitlab_url", "").rstrip("/")
        if not self.gitlab_url:
            raise ValueError("gitlab_url is required in GitLab connector config")

        self.personal_token = cfg.get("personal_token", "").strip()
        if not self.personal_token:
            raise ValueError("personal_token is required in GitLab connector config")

        # Project
        self.project_id: int | None = cfg.get("project_id")

        if not self.project_id:
            raise ValueError("project_id is required in GitLab connector config")

        # Repository options
        self.ref: str = str(cfg.get("ref", "main"))
        self.path: str | None = cfg.get("path") or None
        self.file_path: str | None = cfg.get("file_path") or None
        self.recursive: bool = parse_bool(cfg.get("recursive"), default=True)
        self.files_iterator: bool = parse_bool(cfg.get("files_iterator"), default=True)

        # Issue options
        self.include_issues: bool = parse_bool(cfg.get("include_issues"), default=False)
        self.issues_state: str = cfg.get("issues_state", "opened")
        self.issues_labels: list[str] | None = parse_list(cfg.get("issues_labels")) or None
        self.issues_assignee: str | None = cfg.get("issues_assignee") or None
        self.issues_author: str | None = cfg.get("issues_author") or None
        self.issues_milestone: str | None = cfg.get("issues_milestone") or None
        self.issues_search: str | None = cfg.get("issues_search") or None
        self.issues_get_all: bool = parse_bool(cfg.get("issues_get_all"), default=True)
        self.issues_confidential: bool | None = self._parse_bool_optional(cfg.get("issues_confidential"))
        self.issues_created_after: datetime | None = parse_timestamp(cfg.get("issues_created_after"))
        self.issues_created_before: datetime | None = parse_timestamp(cfg.get("issues_created_before"))
        self.issues_updated_after: datetime | None = parse_timestamp(cfg.get("issues_updated_after"))
        self.issues_updated_before: datetime | None = parse_timestamp(cfg.get("issues_updated_before"))
        self.issues_iids: list[int] | None = self._parse_int_list(cfg.get("issues_iids"))
        self.issues_type: GitLabIssuesReader.IssueType | None = self._resolve_issue_type_enum(cfg.get("issues_type"))
        self.issues_non_archived: bool | None = self._parse_bool_optional(cfg.get("issues_non_archived"))
        self.issues_scope: GitLabIssuesReader.Scope | None = self._resolve_scope_enum(cfg.get("issues_scope"))

        gl = gitlab.Gitlab(self.gitlab_url, private_token=self.personal_token)

        self._repo_reader = GitLabRepositoryReader(
            gitlab_client=gl,
            project_id=self.project_id,
        )
        # GitLabRepositoryReader's Document.extra_info never exposes the project's
        # web_url/path_with_namespace, only the numeric project_id (not a valid
        # browse-URL path segment) — fetch it once here so get_extra_metadata() can
        # build a real browse URL instead of the reader's broken raw API link.
        self._project_web_url: str = gl.projects.get(self.project_id).web_url

        self._issues_reader: GitLabIssuesReader | None = None
        if self.include_issues:
            self._issues_reader = GitLabIssuesReader(
                gitlab_client=gl,
                project_id=self.project_id,
            )

        logger.info(
            f"Initialized GitLab connector (url={self.gitlab_url!r}, "
            f"project_id={self.project_id}, "
            f"ref={self.ref!r}, include_issues={self.include_issues})"
        )

    # ------------------------------------------------------------------
    # IngestionJob abstract method implementations
    # ------------------------------------------------------------------

    def list_items(self) -> Iterator[IngestionItem]:
        """Yield IngestionItems for repository files and optionally issues."""

        # Repository files
        if self._repo_reader is not None:
            logger.info(f"[{self.source_name}] Discovering GitLab repository files")
            try:
                docs = self._repo_reader.load_data(
                    ref=self.ref,
                    file_path=self.file_path,
                    path=self.path,
                    recursive=self.recursive,
                    iterator=self.files_iterator,
                )
                for doc in docs:
                    file_path = doc.metadata.get("file_path", doc.doc_id)
                    yield IngestionItem(
                        id=f"gitlab:{self.project_id}:{self.ref}:file:{file_path}",
                        source_ref=doc,
                        last_modified=datetime.now(
                            UTC
                        ),  # GitLab reader does not expose commit dates; use ingestion time
                    )
            except Exception:
                logger.exception("[%s] Failed to load repository files", self.source_name)
                raise

        # Issues
        if self.include_issues and self._issues_reader is not None:
            logger.info(f"[{self.source_name}] Discovering GitLab issues")
            try:
                state_enum = self._resolve_state_enum(self.issues_state)
                docs = self._issues_reader.load_data(
                    state=state_enum,
                    labels=self.issues_labels or None,
                    assignee=self.issues_assignee,
                    author=self.issues_author,
                    milestone=self.issues_milestone,
                    search=self.issues_search,
                    get_all=self.issues_get_all,
                    confidential=self.issues_confidential,
                    created_after=self.issues_created_after,
                    created_before=self.issues_created_before,
                    updated_after=self.issues_updated_after,
                    updated_before=self.issues_updated_before,
                    iids=self.issues_iids,
                    issue_type=self.issues_type,
                    non_archived=self.issues_non_archived,
                    scope=self.issues_scope,
                )
                for doc in docs:
                    yield IngestionItem(
                        id=f"gitlab:{self.project_id}:issue:{self._issue_identity(doc)}",
                        source_ref=doc,
                        last_modified=parse_timestamp(
                            doc.metadata.get("created_at")  # GitLabIssuesReader does not expose updated_at
                        ),
                    )
            except Exception:
                logger.exception("[%s] Failed to load issues", self.source_name)
                raise

    def _issue_identity(self, doc: Any) -> str:
        """Return a stable, unique identifier for a GitLab issue document.

        doc.doc_id is the GitLab iid, which is project-scoped. The reader does
        not expose GitLab's instance-global issue id in metadata, but it does
        expose the API self-link ("url"), which is unique per project+issue
        (e.g. ".../projects/<project_id>/issues/<id>"). Used by both
        list_items() and get_item_name() so item.id and item_name stay
        consistent for version tracking.

        Raises if "url" is missing or empty rather than falling back to
        doc.doc_id (the iid), so a reader response missing this field fails
        the item instead of passing through with a degraded identity.
        """
        issue_url = (doc.metadata or {}).get("url")
        if not issue_url:
            raise ValueError(
                f"[{self.source_name}] GitLab issue {doc.doc_id!r} has no 'url' metadata; "
                "cannot build a stable identity without it"
            )
        return issue_url

    def get_raw_content(self, item: IngestionItem) -> str:
        doc = item.source_ref
        return doc.text or ""

    def get_item_name(self, item: IngestionItem) -> str:
        doc = item.source_ref
        extra = doc.metadata or {}

        if ":issue:" in item.id:
            # _issue_short_id() embeds project_id, which disambiguates within a
            # single GitLab instance, but two configured sources pointed at
            # different instances (e.g. gitlab.com and a self-hosted server)
            # can have the same project_id — prefix with source_name too, same
            # pattern as the Slack connector's get_item_name().
            name = f"gitlab_issue_{self.source_name}_{slugify(self._issue_short_id(doc))}"
        else:
            file_path = extra.get("file_path") or doc.doc_id or ""
            # slugify() maps "/" to "_", so "docs/guide.md" and "docs_guide.md"
            # would share one tracker key. Hash (source_name, item.id) instead:
            # item.id holds project, ref and the raw path. The NUL separator keeps
            # the pair unambiguous, 128 bits make accidental collisions negligible,
            # and the digest sits first so the 255 cut can only trim the readable tail.
            digest = hashlib.sha256(f"{self.source_name}\0{item.id}".encode()).hexdigest()[:32]
            prefix = f"gitlab_file_{digest}"
            return f"{prefix}_{slugify(file_path)}"[:255] if file_path else prefix

        return name[:255]

    _ISSUE_URL_RE = re.compile(r"/projects/(?P<project_id>\d+)/issues/(?P<iid>\d+)/?$")

    def _issue_short_id(self, doc: Any) -> str:
        """Return a short, human-readable, still-unique issue id for get_item_name().

        _issue_identity() returns the full API self-link (e.g.
        ".../projects/12345/issues/7") for use as the stable tracker key in
        item.id. Using that same full URL for get_item_name() via
        slugify(full_url) produces an ugly, hard-to-read name. Extract
        "<project_id>_<iid>" from the URL instead: short and readable, but
        still unique per project+issue. Falls back to the full identity if
        the URL doesn't match the expected GitLab API shape.
        """
        identity = self._issue_identity(doc)
        match = self._ISSUE_URL_RE.search(identity)
        if not match:
            return identity
        return f"{match['project_id']}_{match['iid']}"

    def get_extra_metadata(self, item: IngestionItem, _content: str, metadata: dict[str, Any]) -> dict[str, Any]:
        doc = item.source_ref
        extra = doc.metadata or {}
        if ":issue:" in item.id:
            # The reader stores the title in the first line of the issue text.
            title = (doc.text or "").split("\n", 1)[0]
            optional = {key: extra[key] for key in ("assignee", "author", "closed_at") if extra.get(key)}
            return GitLabIssueMetadataSchema(
                gitlab_url=self.gitlab_url,
                item_type="issue",
                title=title,
                issue_number=doc.doc_id,
                state=extra.get("state", ""),
                labels=extra.get("labels", []),
                url=extra.get("source", extra.get("url", "")),
                **optional,
            ).model_dump(exclude_unset=True)

        file_path = extra.get("file_path", "")
        return GitLabFileMetadataSchema(
            gitlab_url=self.gitlab_url,
            item_type="file",
            file_path=file_path,
            # BaseMetadataSchema reserves file_name for the ingestion item name.
            gitlab_file_name=extra.get("file_name", metadata.get("key", "")),
            url=self._file_browse_url(file_path),
        ).model_dump()

    def _file_browse_url(self, file_path: str | None) -> str:
        """Build a browsable GitLab blob URL for a repository file.

        GitLabRepositoryReader's Document.extra_info only ever sets a broken raw
        API path (extra "/projects" segment, no ref, path unencoded) as "url" —
        not useful as citation metadata. Build a real "-/blob/<ref>/<path>" URL
        against the project's web_url instead, same idea as the Jira connector's
        issue_url/source fields. Falls back to the raw project_id-based URL if the
        project's web_url could not be resolved (should not normally happen, since
        it's fetched once in __init__ whenever project_id is set).
        """
        if not file_path:
            return ""
        base = self._project_web_url or f"{self.gitlab_url}/{self.project_id}"
        # Percent-encode "/" in the ref (safe="") so a ref like "feature/x" can't
        # be misread as extra path segments against the file path that follows;
        # the file path itself keeps "/" unescaped since those are real separators.
        encoded_ref = quote(self.ref, safe="")
        encoded_path = quote(file_path)
        return f"{base}/-/blob/{encoded_ref}/{encoded_path}"

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_bool_optional(value: Any) -> bool | None:
        """Parse a tristate bool config value; returns None when unset."""
        if value is None:
            return None
        return parse_bool(value)

    @staticmethod
    def _parse_int_list(value: Any) -> list[int] | None:
        """Parse a YAML list or comma-separated string of issue IIDs into ints.

        Mirrors issues_labels' use of parse_list() so a comma-separated/
        env-substituted string ("1,2,3") works the same as a native YAML list.
        """
        items = parse_list(value)
        return [int(v) for v in items] or None

    @staticmethod
    def _resolve_enum(enum_class, value, default=None):
        """Resolve a config string to an enum member by value, with optional default."""
        if not value:
            return default
        try:
            return enum_class(str(value).lower())
        except ValueError:
            return default

    @classmethod
    def _resolve_state_enum(cls, state: str) -> GitLabIssuesReader.IssueState:
        return cls._resolve_enum(GitLabIssuesReader.IssueState, state, GitLabIssuesReader.IssueState.OPEN)

    @classmethod
    def _resolve_scope_enum(cls, scope: str | None) -> GitLabIssuesReader.Scope | None:
        return cls._resolve_enum(GitLabIssuesReader.Scope, scope)

    @classmethod
    def _resolve_issue_type_enum(cls, issue_type: str | None) -> GitLabIssuesReader.IssueType | None:
        return cls._resolve_enum(GitLabIssuesReader.IssueType, issue_type)

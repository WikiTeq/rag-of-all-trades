# Standard library imports
import logging
import re
from collections.abc import Iterator
from datetime import datetime
from typing import Any, Literal

# Third-party imports
from llama_index.core.async_utils import asyncio_run
from llama_index.readers.github import (
    GitHubAppAuth,
    GithubClient,
    GitHubIssuesClient,
    GitHubRepositoryIssuesReader,
    GithubRepositoryReader,
)
from pydantic import BaseModel, Field

# Local imports
from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.parse import parse_bool, parse_list, parse_timestamp

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)


class GitHubFileMetadataSchema(BaseModel):
    owner: str = Field(description="GitHub repository owner")
    repo: str = Field(description="GitHub repository name")
    item_type: Literal["file"] = Field(description="GitHub item type")
    file_path: str = Field(description="Repository-relative file path, empty when unavailable")
    file_name: str = Field(description="File basename, empty when unavailable")
    url: str = Field(description="GitHub file URL, empty when unavailable")
    branch: str = Field(description="Configured branch, empty in commit mode")
    commit_sha: str = Field(description="Configured commit SHA, empty in branch mode")


class GitHubIssueMetadataSchema(BaseModel):
    owner: str = Field(description="GitHub repository owner")
    repo: str = Field(description="GitHub repository name")
    item_type: Literal["issue"] = Field(description="GitHub item type")
    issue_number: str = Field(description="Repository-local issue number as a string")
    url: str = Field(description="GitHub issue URL, empty when unavailable")
    branch: str = Field(description="Configured branch, empty in commit mode")
    commit_sha: str = Field(description="Configured commit SHA, empty in branch mode")
    state: str | None = Field(default=None, description="Issue state, when available")
    labels: list[str] | None = Field(default=None, description="Issue label names, when available")
    assignee: str | None = Field(default=None, description="Assigned GitHub user's login, when available")
    closed_at: str | None = Field(default=None, description="Issue closure timestamp, when available")


class GitHubIngestionJob(IngestionJob):
    """Ingestion connector for GitHub repositories.

    Uses the LlamaIndex GithubRepositoryReader for all file discovery, content
    fetching, branch/commit resolution, and filtering.  For issues it uses
    GitHubRepositoryIssuesReader.  This connector only adds ROAT-specific
    orchestration: config parsing, validation, and IngestionItem production.

    Configuration (config.yaml):
        Auth — exactly one of:
            - config.personal_token: GitHub PAT (mutually exclusive with GitHub App auth)
            - config.github_app_id + config.github_app_installation_id +
              config.github_app_private_key: GitHub App credentials

        Repository:
            - config.owner: Repository owner / org (required)
            - config.repo: Repository name (required)
            - config.branch: Branch name (mutually exclusive with commit_sha)
            - config.commit_sha: Commit SHA (mutually exclusive with branch)
              If neither is set, branch defaults to "main".

        File filters — mutually exclusive pairs:
            - config.include_extensions: comma-separated extensions, e.g. "md,py"
            - config.exclude_extensions: comma-separated extensions (mutually exclusive with include_extensions)
            - config.include_directories: comma-separated directories (mutually exclusive with exclude_directories)
            - config.exclude_directories: comma-separated directories (mutually exclusive with include_directories)

        Issues:
            - config.include_issues: bool (default false)
            - config.include_issues_labels: comma-separated labels to include
              (mutually exclusive with exclude_issues_labels)
            - config.exclude_issues_labels: comma-separated labels to exclude
              (mutually exclusive with include_issues_labels)

        - config.concurrent_requests: number of concurrent API requests (default 5)

    Constraints:
        - personal_token and GitHub App credentials are mutually exclusive
        - branch and commit_sha are mutually exclusive
        - include_extensions and exclude_extensions are mutually exclusive
        - include_directories and exclude_directories are mutually exclusive
        - include_issues_labels and exclude_issues_labels are mutually exclusive
    """

    @property
    def source_type(self) -> str:
        return "github"

    def __init__(self, config: dict):
        super().__init__(config)

        cfg = config.get("config", {})

        # ------------------------------------------------------------------
        # Auth validation
        # ------------------------------------------------------------------
        personal_token = (cfg.get("personal_token") or "").strip()
        app_id = (str(cfg.get("github_app_id") or "")).strip()
        app_installation_id = (str(cfg.get("github_app_installation_id") or "")).strip()
        app_private_key = (cfg.get("github_app_private_key") or "").strip()

        has_pat = bool(personal_token)
        has_app = bool(app_id or app_installation_id or app_private_key)

        if has_pat and has_app:
            raise ValueError(
                "personal_token and GitHub App credentials are mutually exclusive in GitHub connector config"
            )
        if has_app and not (app_id and app_installation_id and app_private_key):
            raise ValueError(
                "github_app_id, github_app_installation_id, and github_app_private_key "
                "are all required for GitHub App authentication"
            )
        if not has_pat and not has_app:
            raise ValueError(
                "Either personal_token or GitHub App credentials "
                "(github_app_id, github_app_installation_id, github_app_private_key) "
                "are required in GitHub connector config"
            )

        # ------------------------------------------------------------------
        # Repository params
        # ------------------------------------------------------------------
        self.owner = (cfg.get("owner") or "").strip()
        self.repo = (cfg.get("repo") or "").strip()
        if not self.owner:
            raise ValueError("owner is required in GitHub connector config")
        if not self.repo:
            raise ValueError("repo is required in GitHub connector config")

        branch = (cfg.get("branch") or "").strip()
        commit_sha = (cfg.get("commit_sha") or "").strip()
        if branch and commit_sha:
            raise ValueError("branch and commit_sha are mutually exclusive in GitHub connector config")
        # Default to "main" if neither is provided
        self.branch: str | None = branch or (None if commit_sha else "main")
        self.commit_sha: str | None = commit_sha or None

        # ------------------------------------------------------------------
        # File / directory filters validation (mutually exclusive pairs)
        # ------------------------------------------------------------------
        include_ext = [e if e.startswith(".") else f".{e}" for e in parse_list(cfg.get("include_extensions", ""))]
        exclude_ext = [e if e.startswith(".") else f".{e}" for e in parse_list(cfg.get("exclude_extensions", ""))]
        include_dirs = parse_list(cfg.get("include_directories", ""))
        exclude_dirs = parse_list(cfg.get("exclude_directories", ""))

        if include_ext and exclude_ext:
            raise ValueError(
                "include_extensions and exclude_extensions are mutually exclusive in GitHub connector config"
            )
        if include_dirs and exclude_dirs:
            raise ValueError(
                "include_directories and exclude_directories are mutually exclusive in GitHub connector config"
            )

        # ------------------------------------------------------------------
        # Issues params
        # ------------------------------------------------------------------
        self.include_issues: bool = parse_bool(cfg.get("include_issues", False))

        include_labels = parse_list(cfg.get("include_issues_labels", ""))
        exclude_labels = parse_list(cfg.get("exclude_issues_labels", ""))

        if include_labels and exclude_labels:
            raise ValueError(
                "include_issues_labels and exclude_issues_labels are mutually exclusive in GitHub connector config"
            )

        self._include_labels = include_labels
        self._exclude_labels = exclude_labels

        # ------------------------------------------------------------------
        # Build readers
        # ------------------------------------------------------------------
        if has_app:
            app_auth = GitHubAppAuth(
                app_id=app_id,
                private_key=app_private_key,
                installation_id=app_installation_id,
            )
            self._github_client = GithubClient(github_app_auth=app_auth)
            issues_client = GitHubIssuesClient(github_app_auth=app_auth)
        else:
            self._github_client = GithubClient(github_token=personal_token)
            issues_client = GitHubIssuesClient(github_token=personal_token)

        filter_dirs: tuple | None = None
        if include_dirs:
            filter_dirs = (
                include_dirs,
                GithubRepositoryReader.FilterType.INCLUDE,
            )
        elif exclude_dirs:
            filter_dirs = (
                exclude_dirs,
                GithubRepositoryReader.FilterType.EXCLUDE,
            )

        filter_exts: tuple | None = None
        if include_ext:
            filter_exts = (
                include_ext,
                GithubRepositoryReader.FilterType.INCLUDE,
            )
        elif exclude_ext:
            filter_exts = (
                exclude_ext,
                GithubRepositoryReader.FilterType.EXCLUDE,
            )

        self.concurrent_requests: int = int(cfg.get("concurrent_requests") or 5)
        if self.concurrent_requests < 1:
            raise ValueError("concurrent_requests must be a positive integer in GitHub connector config")

        self._repo_reader = GithubRepositoryReader(
            github_client=self._github_client,
            owner=self.owner,
            repo=self.repo,
            filter_directories=filter_dirs,
            filter_file_extensions=filter_exts,
            verbose=False,
            concurrent_requests=self.concurrent_requests,
        )

        self._issues_reader = GitHubRepositoryIssuesReader(
            github_client=issues_client,
            owner=self.owner,
            repo=self.repo,
        )

        logger.info(
            f"Initialized GitHub connector "
            f"(owner={self.owner!r}, repo={self.repo!r}, "
            f"branch={self.branch!r}, commit_sha={self.commit_sha!r}, "
            f"include_issues={self.include_issues}, "
            f"filter_dirs={filter_dirs}, filter_exts={filter_exts})"
        )

    # ------------------------------------------------------------------
    # IngestionJob abstract method implementations
    # ------------------------------------------------------------------

    def list_items(self) -> Iterator[IngestionItem]:
        """Yield one IngestionItem per repository file, and optionally per issue."""
        logger.info(f"[{self.source_name}] Discovering GitHub files")
        try:
            if self.branch:
                docs = self._repo_reader.load_data(branch=self.branch)
            else:
                docs = self._repo_reader.load_data(commit_sha=self.commit_sha)
        except Exception as e:  # noqa: BLE001 — GithubRepositoryReader raises untyped transport errors
            logger.error(f"[{self.source_name}] Failed to load repository files: {e}")
            docs = []

        file_last_modified = self._get_head_commit_date()

        for doc in docs:
            file_path = doc.metadata.get("file_path", doc.doc_id or "unknown")
            yield IngestionItem(
                id=f"github:{self.owner}/{self.repo}:{file_path}",
                source_ref=doc,
                last_modified=file_last_modified,
            )

        if self.include_issues:
            logger.info(f"[{self.source_name}] Discovering GitHub issues")
            label_filters = self._build_label_filters()
            try:
                issues = self._issues_reader.load_data(
                    state=GitHubRepositoryIssuesReader.IssueState.ALL,
                    labelFilters=label_filters if label_filters else None,
                )
            except Exception as e:  # noqa: BLE001 — GitHubRepositoryIssuesReader raises untyped transport errors
                logger.error(f"[{self.source_name}] Failed to load issues: {e}")
                issues = []

            for doc in issues:
                # The GitHub Issues API returns both issues and PRs; skip PRs
                if "/pull/" in doc.metadata.get("source", ""):
                    continue
                last_modified = parse_timestamp(doc.metadata.get("created_at"))
                yield IngestionItem(
                    id=f"github:{self.owner}/{self.repo}:issue:{doc.doc_id}",
                    source_ref=doc,
                    last_modified=last_modified,
                )

    def get_raw_content(self, item: IngestionItem) -> str:
        """Return the already-fetched document text.

        The LlamaIndex readers load full content during list_items(), so
        no additional API call is needed here.
        """
        doc = item.source_ref
        return doc.text or ""

    def get_item_name(self, item: IngestionItem) -> str:
        """Return a filesystem-safe identifier for the item."""
        doc = item.source_ref
        path = doc.metadata.get("file_path") or doc.doc_id or item.id
        safe = re.sub(r"[^\w\-/\.]", "_", str(path))
        return safe[:255]

    def get_extra_metadata(self, item: IngestionItem, _content: str, _metadata: dict[str, Any]) -> dict[str, Any]:
        """Return GitHub-specific metadata fields."""
        doc = item.source_ref
        doc_metadata = doc.metadata or {}

        if ":issue:" in item.id:
            return GitHubIssueMetadataSchema(
                owner=self.owner,
                repo=self.repo,
                item_type="issue",
                issue_number=doc.doc_id,
                url=doc_metadata.get("source", doc_metadata.get("url", "")),
                branch=self.branch or "",
                commit_sha=self.commit_sha or "",
                state=doc_metadata.get("state"),
                labels=doc_metadata.get("labels"),
                assignee=doc_metadata.get("assignee"),
                closed_at=doc_metadata.get("closed_at"),
            ).model_dump(exclude_none=True)

        return GitHubFileMetadataSchema(
            owner=self.owner,
            repo=self.repo,
            item_type="file",
            file_path=doc_metadata.get("file_path", ""),
            file_name=doc_metadata.get("file_name", ""),
            url=doc_metadata.get("url", ""),
            branch=self.branch or "",
            commit_sha=self.commit_sha or "",
        ).model_dump()

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    def _get_head_commit_date(self) -> datetime | None:
        """Return the committer date of the HEAD commit as a UTC datetime.

        For branch mode: resolves the HEAD SHA via getBranch, then calls
        getCommit. For commit_sha mode: calls getCommit directly.
        Returns None if neither is set or if either API call fails.
        """
        try:
            if self.branch:
                branch_response = asyncio_run(
                    self._github_client.request(
                        "getBranch",
                        "GET",
                        owner=self.owner,
                        repo=self.repo,
                        branch=self.branch,
                    )
                )
                commit_sha = branch_response.json()["commit"]["sha"]
            elif self.commit_sha:
                commit_sha = self.commit_sha
            else:
                return None
            commit_response = asyncio_run(
                self._github_client.request(
                    "getCommit",
                    "GET",
                    owner=self.owner,
                    repo=self.repo,
                    commit_sha=commit_sha,
                )
            )
            return parse_timestamp(commit_response.json()["commit"]["committer"]["date"])
        except Exception as e:
            logger.warning(f"[{self.source_name}] Could not fetch HEAD commit date: {e}")
            return None

    def _build_label_filters(self):
        """Build label filter list for GitHubRepositoryIssuesReader."""
        if self._include_labels:
            return [(label, GitHubRepositoryIssuesReader.FilterType.INCLUDE) for label in self._include_labels]
        if self._exclude_labels:
            return [(label, GitHubRepositoryIssuesReader.FilterType.EXCLUDE) for label in self._exclude_labels]
        return None

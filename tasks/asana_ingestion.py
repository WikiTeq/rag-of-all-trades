import hashlib
import json
import logging
import time
from collections.abc import Iterator
from typing import Any

import asana

from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from tasks.helper_classes.ingestion_result import IngestionItemResult, IngestionItemStatus
from utils.parse import parse_bool, parse_timestamp
from utils.text import slugify

logger = logging.getLogger(__name__)

_TASK_FIELDS = ",".join(
    [
        "name",
        "notes",
        "completed",
        "permalink_url",
        "modified_at",
        "created_at",
        "due_on",
        "tags.name",
        "assignee.gid",
        "assignee.name",
        "followers.gid",
        "followers.name",
        "custom_fields.name",
        "custom_fields.display_value",
        "memberships.project.gid",
        "memberships.project.name",
    ]
)
_COMMENT_FIELDS = "text,created_at,created_by.name"


class AsanaIngestionJob(IngestionJob):
    """Ingestion connector for Asana tasks.

    Fetches tasks (title, notes, comments, custom fields, assignee and followers)
    from one Asana workspace or from a single project, and stores them in the
    vector store. Uses the official ``asana`` SDK for all API interactions.

    Workspace mode ingests tasks of every non-archived project the token can
    reach. Tasks that belong to no project are not returned by the Asana API
    for project listings and are not ingested. A task shared by several
    projects is ingested once.

    Configuration (config.yaml):
        - config.asana_token: Asana personal access token (required)
        - config.workspace_id: Asana workspace GID (required)
        - config.project_id: Asana project GID (optional; if the key is omitted, all
          projects of the workspace are ingested)
        - config.load_comments: Whether to include task comments (optional, default True)
        - config.max_comments: Maximum comments per task, newest first (optional, default 10)
    """

    @property
    def source_type(self) -> str:
        return "asana"

    def __init__(self, config: dict):
        super().__init__(config)
        cfg = config.get("config", {})

        self.asana_token = str(cfg.get("asana_token") or "").strip()
        if not self.asana_token:
            raise ValueError("asana_token is required in Asana connector config")

        self.workspace_id = self._parse_gid(cfg.get("workspace_id"), "workspace_id")
        # An omitted key means workspace mode. A key that is present but blank is a
        # configuration error, so an empty env var never widens a project to the workspace.
        self.project_id = self._parse_gid(cfg.get("project_id"), "project_id") if "project_id" in cfg else ""

        self.load_comments = parse_bool(cfg.get("load_comments"), default=True)
        self.max_comments = int(cfg.get("max_comments", 10))
        if self.max_comments <= 0:
            raise ValueError("max_comments must be positive")

        self._failed = 0
        self._comments_cache: tuple[str, str] | None = None

        configuration = asana.Configuration()
        configuration.access_token = self.asana_token
        api_client = asana.ApiClient(configuration)
        self._tasks_api = asana.TasksApi(api_client)
        self._projects_api = asana.ProjectsApi(api_client)
        self._stories_api = asana.StoriesApi(api_client)

        logger.info(
            f"Initialized Asana connector (workspace_id={self.workspace_id}, project_id={self.project_id or 'all'}, "
            f"load_comments={self.load_comments}, max_comments={self.max_comments})"
        )

    def list_items(self) -> Iterator[IngestionItem]:
        """Yield one IngestionItem per Asana task. API errors propagate.

        Comments are not fetched here. get_item_checksum() loads them for each task.
        """
        seen: set[str] = set()
        total = 0
        for project_gid in self._project_gids():
            for task in self._tasks_api.get_tasks_for_project(project_gid, {"opt_fields": _TASK_FIELDS}):
                gid = str(task.get("gid") or "").strip()
                if not gid:
                    raise ValueError(f"Asana returned a task without gid in project {project_gid}")
                if gid in seen:
                    continue
                seen.add(gid)
                total += 1
                yield IngestionItem(
                    id=f"asana:{self.source_name}:task:{gid}",
                    source_ref=task,
                    last_modified=parse_timestamp(task.get("modified_at")),
                )
        logger.info(f"[{self.source_name}] Found {total} task(s)")

    def get_raw_content(self, item: IngestionItem) -> IngestionItemResult:
        """Build content from the task title, notes and comments.

        Uses the comments that get_item_checksum() loaded for this task. If there are
        none, it fetches them, and a failed request returns FAIL. The request is
        counted as failed, nothing is stored and the task is retried on the next run.
        The content always has the title heading, so SUCCESS is never empty.
        """
        task = item.source_ref
        try:
            comments = self._comments_for(str(task.get("gid")))
        except Exception as exc:
            reason = f"comments request failed ({type(exc).__name__})"
            return IngestionItemResult(IngestionItemStatus.FAIL, errors=(reason,))
        parts: list[str] = [f"# {task.get('name') or ''}".strip()]

        notes = (task.get("notes") or "").strip()
        if notes:
            parts.append(notes)

        if comments:
            parts.append(comments)

        return IngestionItemResult(IngestionItemStatus.SUCCESS, "\n\n".join(parts))

    def get_item_name(self, item: IngestionItem) -> str:
        """Return a tracker key made of the source name, a hash and the task GID.

        The readable source slug comes first and the task GID last. The hash in the
        middle follows the GitLab scheme: the NUL separator keeps the source name and
        item ID pair unambiguous, and 128 bits make accidental collisions negligible.
        Two sources never share a key, also when their slugs are equal or cut short.
        The task title is not part of the key, because a rename would create a new
        key and leave the old embeddings behind. Renaming a source changes every
        key, so its tasks are ingested again.
        """
        task = item.source_ref
        digest = hashlib.sha256(f"{self.source_name}\0{item.id}".encode()).hexdigest()[:32]
        source_slug = slugify(self.source_name, max_len=40)
        return f"asana_{source_slug}_{digest}_{slugify(str(task.get('gid')))}"

    def get_item_checksum(self, item: IngestionItem) -> str | None:
        """Hash ``modified_at``, the metadata, the comment options and the comment text.

        Asana does not update ``modified_at`` when a comment is edited, so the hash
        includes the text of the comments. This makes one comments request for each
        task on every run, unless ``load_comments`` is false. The base class computes
        metadata only after the unchanged check, so the metadata is part of the hash
        too: a change that does not touch ``modified_at`` (for example a project move)
        still reaches the stored metadata. The comment options are included so that
        changing them ingests the tasks again. The comments are kept for
        get_raw_content(), which makes no second request.
        """
        task = item.source_ref
        comments = self._load_comments_section(str(task.get("gid")))
        metadata = json.dumps(self.get_extra_metadata(item, "", {}), sort_keys=True)
        key = f"{task.get('modified_at')}\n{self.load_comments}\n{self.max_comments}\n{metadata}\n{comments}"
        return hashlib.md5(key.encode(), usedforsecurity=False).hexdigest()

    def excluded_embed_metadata_keys(self) -> list[str]:
        """Keep the custom fields out of the embedded text and the chunk size budget."""
        return ["custom_fields"]

    def get_extra_metadata(self, item: IngestionItem, _content: str, _metadata: dict[str, Any]) -> dict[str, Any]:
        """Return Asana-specific metadata fields. Empty values are omitted."""
        task = item.source_ref
        assignee = (task.get("assignee") or {}).get("name")
        followers = [f.get("name") for f in (task.get("followers") or []) if f.get("name")]
        tags = [t.get("name") for t in (task.get("tags") or []) if t.get("name")]
        projects = [
            m["project"]["name"] for m in (task.get("memberships") or []) if (m.get("project") or {}).get("name")
        ]
        # A list keeps same-named project-local fields apart; a name-keyed dict would drop one.
        custom_fields = [
            f"{f['name']}: {f['display_value']}"
            for f in (task.get("custom_fields") or [])
            if f.get("name") and f.get("display_value") not in (None, "")
        ]
        extra: dict[str, Any] = {
            "task_id": str(task.get("gid")),
            "title": task.get("name") or "",
            "url": task.get("permalink_url") or "",
            "completed": bool(task.get("completed")),
            "created_at": task.get("created_at") or "",
            "due_on": task.get("due_on") or "",
            "tags": tags,
            "workspace_id": self.workspace_id,
            "assignee": assignee or "",
            "followers": followers,
            "projects": projects,
            "custom_fields": custom_fields,
        }
        return {k: v for k, v in extra.items() if v not in ("", [], {})}

    def _project_gids(self) -> Iterator[str]:
        """Yield the project GIDs to ingest for the configured mode."""
        if self.project_id:
            project = self._projects_api.get_project(self.project_id, {"opt_fields": "workspace.gid"})
            workspace_gid = str(((project or {}).get("workspace") or {}).get("gid") or "")
            if workspace_gid != self.workspace_id:
                raise ValueError(
                    f"Asana project {self.project_id} belongs to workspace {workspace_gid!r}, "
                    f"not to configured workspace {self.workspace_id}"
                )
            yield self.project_id
            return

        projects = self._projects_api.get_projects(
            {"workspace": self.workspace_id, "archived": False, "opt_fields": "gid"}
        )
        for project in projects:
            yield str(project["gid"])

    def run(self) -> str:
        """Run the job and report failed comment requests apart from skipped tasks.

        The base class counts a task as skipped when ``process_item()`` returns 0.
        That also happens when the comments request fails, so this loop counts those
        failures separately. A failed task stays out of the skipped count.
        """
        total = 0
        skipped = 0
        self._failed = 0

        logger.info(f"[{self.source_name}] Starting ingestion job")

        for item in self.list_items():
            failed_before = self._failed
            count = self.process_item(item)
            if count == 0:
                if self._failed == failed_before:
                    skipped += 1
                continue

            total += count
            if self.request_delay > 0:
                time.sleep(self.request_delay)

        result_msg = f"[{self.source_name}] Completed: {total} ingested, {skipped} skipped, {self._failed} failed"
        logger.info(result_msg)
        return result_msg

    def _load_comments_section(self, task_gid: str) -> str:
        """Fetch the comments of a task and keep them for the next _comments_for() call."""
        self._comments_cache = None
        try:
            section = self._build_comments_section(task_gid)
        except Exception:
            self._failed += 1
            raise
        self._comments_cache = (task_gid, section)
        return section

    def _comments_for(self, task_gid: str) -> str:
        """Return the comments loaded by get_item_checksum(), or fetch them."""
        cached, self._comments_cache = self._comments_cache, None
        if cached and cached[0] == task_gid:
            return cached[1]
        return self._load_comments_section(task_gid)

    def _build_comments_section(self, task_gid: str) -> str:
        """Fetch and format the newest comments of a task. API errors propagate."""
        if not self.load_comments:
            return ""
        stories = self._stories_api.get_stories_for_task(
            task_gid,
            {"resource_subtype": "comment_added", "sort_ascending": False, "opt_fields": _COMMENT_FIELDS},
            item_limit=self.max_comments,
        )
        lines: list[str] = []
        for story in stories:
            text = (story.get("text") or "").strip()
            if not text:
                continue
            author = (story.get("created_by") or {}).get("name") or "Unknown"
            lines.append(f"**{author}** ({story.get('created_at') or ''}):\n{text}")
        if not lines:
            return ""
        return "## Comments\n\n" + "\n\n".join(lines)

    @staticmethod
    def _parse_gid(value: Any, key: str) -> str:
        gid = str(value).strip() if value is not None else ""
        if not gid:
            raise ValueError(f"{key} is required in Asana connector config")
        if not gid.isdigit():
            raise ValueError(f"{key} must be a numeric Asana GID, got {gid!r}")
        return gid

import logging
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, Field
from trello import TrelloClient

from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.parse import parse_bool, parse_list, parse_timestamp
from utils.text import slugify

logger = logging.getLogger(__name__)


class TrelloMetadataSchema(BaseModel):
    card_id: str = Field(description="Trello card ID")
    card_title: str = Field(description="Trello card title")
    board_id: str = Field(description="Trello board ID")
    board_name: str = Field(description="Trello board name")
    url: str = Field(description="Trello card URL")
    labels: list[str] = Field(description="Nonempty card label names in provider order")
    due_date: str = Field(description="Due date as a string, empty when unavailable")
    creation_date: str = Field(description="Creation date derived from the card ID, empty when unavailable")
    list_id: str = Field(description="Trello list ID, empty when unavailable")
    list_name: str = Field(description="Trello list name, empty when unavailable")


class _TrelloClient(TrelloClient):
    """Subclass of TrelloClient that fixes a bug in py-trello where ``fetch_json``
    always sends ``data='{}'`` (an empty JSON body) even on GET requests.
    CloudFront treats GET requests with a non-empty body as malformed and returns 403.
    Overriding ``fetch_json`` to pass ``post_args=None`` for GET requests prevents this.

    Upstream issue: https://github.com/sarumont/py-trello/issues/373
    Fix merged but not yet released in py-trello==0.20.1 (PR #374).
    Remove this subclass once a fixed version is released and pinned.
    """

    def fetch_json(self, uri_path, http_method="GET", headers=None, query_params=None, post_args=None, files=None):
        if http_method == "GET":
            post_args = None
        return super().fetch_json(
            uri_path,
            http_method=http_method,
            headers=headers,
            query_params=query_params,
            post_args=post_args,
            files=files,
        )


class TrelloIngestionJob(IngestionJob):
    """Ingestion connector for Trello boards.

    Fetches cards from configured Trello boards (or all accessible boards if
    none are specified), converts their content to Markdown, and stores them
    in the vector store.

    Uses the ``py-trello`` SDK for all API interactions.

    Configuration (config.yaml):
        - config.api_key: Trello API key (required)
        - config.api_token: Trello API token (required)
        - config.board_ids: Comma-separated list of board IDs to ingest
          (optional; if omitted, all accessible boards are ingested)
        - config.load_comments: Whether to include card comments (optional, default False)
        - config.max_comments: Maximum comments per card, newest first (optional, default 10)
    """

    metadata_schemas = (TrelloMetadataSchema,)

    @property
    def source_type(self) -> str:
        return "trello"

    def __init__(self, config: dict):
        super().__init__(config)

        cfg = config.get("config", {})

        self.api_key = str(cfg.get("api_key") or "").strip()
        if not self.api_key:
            raise ValueError("api_key is required in Trello connector config")

        self.api_token = str(cfg.get("api_token") or "").strip()
        if not self.api_token:
            raise ValueError("api_token is required in Trello connector config")

        self.board_ids: list[str] = parse_list(cfg.get("board_ids", ""))

        self.load_comments = parse_bool(cfg.get("load_comments"), default=False)
        self.max_comments = int(cfg.get("max_comments", 10))
        if self.max_comments <= 0:
            raise ValueError("max_comments must be positive")

        self._client = _TrelloClient(api_key=self.api_key, token=self.api_token)

        logger.info(
            f"Initialized Trello connector "
            f"(board_ids={self.board_ids or 'all'}, "
            f"load_comments={self.load_comments}, max_comments={self.max_comments})"
        )

    # ------------------------------------------------------------------
    # IngestionJob abstract method implementations
    # ------------------------------------------------------------------

    def list_items(self) -> Iterator[IngestionItem]:
        """Yield one IngestionItem per Trello card across configured boards."""
        boards = self._get_boards()
        logger.info(f"[{self.source_name}] Fetching cards from {len(boards)} board(s)")

        total = 0
        for board in boards:
            try:
                lists_by_id = {lst.id: lst for lst in board.list_lists()}
                cards = board.get_cards()
            except Exception as e:
                logger.error(f"[{self.source_name}] Failed to fetch cards from board {board.id!r}: {e}")
                continue

            for card in cards:
                if card.closed:
                    continue

                last_modified = parse_timestamp(card.dateLastActivity)
                if last_modified is None and card.dateLastActivity is not None:
                    logger.warning(
                        f"[{self.source_name}] Malformed timestamp for card {card.id!r}: {card.dateLastActivity!r}"
                    )
                trello_list = lists_by_id.get(card.list_id)

                item = IngestionItem(
                    id=f"trello:card:{card.id}",
                    source_ref=(board, card, trello_list),
                    last_modified=last_modified,
                )
                yield item
                total += 1

        logger.info(f"[{self.source_name}] Found {total} card(s)")

    def get_raw_content(self, item: IngestionItem) -> str:
        """Build Markdown content from a Trello card."""
        _board, card, trello_list = item.source_ref

        parts: list[str] = []

        # Title
        parts.append(f"# {card.name}\n")

        # Description
        desc = (card.description or "").strip()
        if desc:
            parts.append(desc)

        # List membership
        if trello_list:
            parts.append(f"**List:** {trello_list.name}")

        # Labels
        label_names = [lbl.name for lbl in (card.labels or []) if lbl.name]
        if label_names:
            parts.append(f"**Labels:** {', '.join(label_names)}")

        # Due date
        due = getattr(card, "due_date", None) or getattr(card, "due", None)
        if due:
            parts.append(f"**Due:** {due}")

        # Comments
        if self.load_comments:
            comments_md = self._build_comments_section(card)
            if comments_md:
                parts.append(comments_md)

        return "\n\n".join(parts)

    def get_item_name(self, item: IngestionItem) -> str:
        """Return a filesystem-safe identifier for the card."""
        _, card, _ = item.source_ref
        return slugify(f"trello_card_{card.id}")

    def get_item_checksum(self, item: IngestionItem) -> str | None:
        """Return a cheap checksum from card ID + last-activity timestamp.

        Avoids fetching full card content (and comments) just to detect changes.
        Falls back to content-based MD5 when dateLastActivity is absent.
        """
        _, card, _ = item.source_ref
        ts = parse_timestamp(card.dateLastActivity)
        if ts:
            return f"{card.id}:{ts.isoformat()}"
        return None

    def get_extra_metadata(self, item: IngestionItem, _content: str, _metadata: dict[str, Any]) -> dict[str, Any]:
        """Return Trello-specific metadata fields."""
        board, card, trello_list = item.source_ref

        label_names = [lbl.name for lbl in (card.labels or []) if lbl.name]
        creation_date = self._id_to_creation_date(card.id)

        return TrelloMetadataSchema(
            card_id=card.id,
            card_title=card.name,
            board_id=board.id,
            board_name=board.name,
            url=card.url,
            labels=label_names,
            due_date=str(getattr(card, "due_date", None) or getattr(card, "due", None) or ""),
            creation_date=str(creation_date) if creation_date else "",
            list_id=trello_list.id if trello_list else "",
            list_name=trello_list.name if trello_list else "",
        ).model_dump()

    def _get_boards(self):
        """Return the list of Board objects to ingest."""
        if self.board_ids:
            boards = []
            for board_id in self.board_ids:
                try:
                    boards.append(self._client.get_board(board_id))
                except Exception as e:
                    logger.error(f"[{self.source_name}] Failed to fetch board {board_id!r}: {e}")
            return boards
        try:
            return self._client.list_boards()
        except Exception as e:
            logger.error(f"[{self.source_name}] Failed to list boards: {e}")
            return []

    def _build_comments_section(self, card) -> str:
        """Fetch and format the latest N comments for a card as Markdown."""
        try:
            actions = card.fetch_actions(action_filter="commentCard", action_limit=self.max_comments)
        except Exception as e:
            logger.warning(f"[{self.source_name}] Failed to fetch comments for card {card.id}: {e}")
            return ""

        if not actions:
            return ""

        top = sorted(actions, key=lambda a: a.get("date", ""), reverse=True)[: self.max_comments]
        lines: list[str] = ["## Comments"]
        for action in top:
            member_creator = action.get("memberCreator", {})
            author = member_creator.get("fullName") or member_creator.get("username", "Unknown")
            date = action.get("date", "")
            text = action.get("data", {}).get("text", "")
            lines.append(f"**{author}** ({date}):\n{text}")

        return "\n\n".join(lines)

    @staticmethod
    def _id_to_creation_date(card_id: str) -> datetime | None:
        """Derive the card creation date from its Trello object ID (first 8 hex chars = Unix timestamp)."""
        try:
            ts = int(card_id[:8], 16)
            return datetime.fromtimestamp(ts, tz=UTC)
        except (ValueError, TypeError):
            return None

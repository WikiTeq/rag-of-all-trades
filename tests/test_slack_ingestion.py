import unittest
from datetime import UTC, datetime
from unittest.mock import MagicMock, Mock, patch

from slack_sdk.errors import SlackApiError

from tasks.helper_classes.ingestion_item import IngestionItem
from tasks.slack_ingestion import SlackIngestionJob

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_config(
    token="xoxb-test-token",
    channel_ids="",
    channel_patterns="",
    channel_types="public_channel,private_channel",
    earliest_date="",
    latest_date="",
):
    return {
        "name": "test_slack",
        "config": {
            "token": token,
            "channel_ids": channel_ids,
            "channel_patterns": channel_patterns,
            "channel_types": channel_types,
            "earliest_date": earliest_date,
            "latest_date": latest_date,
        },
    }


def _make_message(ts="1700000000.000001", text="Hello from Slack"):
    return {"ts": ts, "text": text}


def _make_history_result(messages, has_more=False):
    result = {"messages": messages, "has_more": has_more}
    if has_more:
        result["response_metadata"] = {"next_cursor": "next123"}
    return result


def _make_replies_result(messages, has_more=False):
    result = {"messages": messages, "has_more": has_more}
    if has_more:
        result["response_metadata"] = {"next_cursor": "next456"}
    return result


# ---------------------------------------------------------------------------
# Test class
# ---------------------------------------------------------------------------


class TestSlackIngestionJob(unittest.TestCase):
    def setUp(self):
        self.webclient_patcher = patch("tasks.slack_ingestion.WebClient")
        self.mock_webclient_class = self.webclient_patcher.start()
        self.mock_client = MagicMock()
        self.mock_webclient_class.return_value = self.mock_client

    def tearDown(self):
        self.webclient_patcher.stop()

    def _make_job(self, **kwargs):
        return SlackIngestionJob(_make_config(**kwargs))

    def _setup_client(self, history_messages=None, replies_messages=None):
        """Wire up mock responses on the client."""
        if history_messages is not None:
            self.mock_client.conversations_history.return_value = _make_history_result(history_messages)
        if replies_messages is not None:
            self.mock_client.conversations_replies.return_value = _make_replies_result(replies_messages)
        return self.mock_client

    # ------------------------------------------------------------------
    # Initialisation & validation
    # ------------------------------------------------------------------

    def test_missing_token_raises(self):
        with self.assertRaises(ValueError):
            SlackIngestionJob({"name": "x", "config": {}})

    def test_blank_token_raises(self):
        with self.assertRaises(ValueError):
            SlackIngestionJob({"name": "x", "config": {"token": "   "}})

    def test_channel_ids_and_channel_patterns_mutually_exclusive(self):
        with self.assertRaises(ValueError):
            self._make_job(channel_ids="C123", channel_patterns="general")

    def test_latest_date_without_earliest_date_raises(self):
        with self.assertRaises(ValueError):
            self._make_job(latest_date="2025-01-01")

    def test_inverted_date_range_raises(self):
        with self.assertRaises(ValueError):
            self._make_job(
                channel_ids="C123",
                earliest_date="2025-01-01",
                latest_date="2024-01-01",
            )

    def test_valid_date_range_does_not_raise(self):
        job = self._make_job(
            channel_ids="C123",
            earliest_date="2024-01-01",
            latest_date="2025-01-01",
        )
        self.assertIsInstance(job.earliest_date, datetime)
        self.assertIsInstance(job.latest_date, datetime)

    def test_only_earliest_date_is_valid(self):
        job = self._make_job(channel_ids="C123", earliest_date="2024-01-01")
        self.assertIsInstance(job.earliest_date, datetime)
        self.assertIsNone(job.latest_date)

    def test_no_dates_is_valid(self):
        job = self._make_job(channel_ids="C123")
        self.assertIsNone(job.earliest_date)
        self.assertIsNone(job.latest_date)

    def test_webclient_initialized_with_token(self):
        self._make_job(channel_ids="C123")
        self.mock_webclient_class.assert_called_once_with(token="xoxb-test-token")

    def test_custom_channel_types_stored(self):
        job = self._make_job(channel_ids="C123", channel_types="public_channel")
        self.assertEqual(job.channel_types, "public_channel")

    # ------------------------------------------------------------------
    # _parse_date
    # ------------------------------------------------------------------

    def test_parse_date_valid(self):
        result = SlackIngestionJob._parse_date("2024-06-15")
        self.assertEqual(result, datetime(2024, 6, 15, tzinfo=UTC))

    def test_parse_date_invalid_raises(self):
        with self.assertRaises(ValueError):
            SlackIngestionJob._parse_date("15-06-2024")

    def test_parse_date_non_date_string_raises(self):
        with self.assertRaises(ValueError):
            SlackIngestionJob._parse_date("not-a-date")

    # ------------------------------------------------------------------
    # list_items — channel_ids mode, yields per message
    # ------------------------------------------------------------------

    def test_list_items_yields_one_item_per_message(self):
        job = self._make_job(channel_ids="C111")
        mock_client = self._setup_client(
            history_messages=[
                _make_message("1700000001.000001", "msg1"),
                _make_message("1700000002.000002", "msg2"),
            ],
            replies_messages=[],
        )
        mock_client.conversations_replies.return_value = _make_replies_result(
            [_make_message("1700000001.000001", "msg1")]
        )

        items = list(job.list_items())
        self.assertEqual(len(items), 2)

    def test_list_items_item_id_format(self):
        job = self._make_job(channel_ids="C111")
        mock_client = self._setup_client()
        mock_client.conversations_history.return_value = _make_history_result(
            [_make_message("1700000001.000001", "msg")]
        )
        mock_client.conversations_replies.return_value = _make_replies_result(
            [_make_message("1700000001.000001", "msg")]
        )

        items = list(job.list_items())
        self.assertEqual(items[0].id, "slack:test_slack:C111:1700000001.000001")

    def test_list_items_source_ref_contains_channel_ts_text(self):
        job = self._make_job(channel_ids="C111")
        mock_client = self._setup_client()
        mock_client.conversations_history.return_value = _make_history_result(
            [_make_message("1700000001.000001", "hello")]
        )
        mock_client.conversations_replies.return_value = _make_replies_result(
            [_make_message("1700000001.000001", "hello")]
        )

        items = list(job.list_items())
        ref = items[0].source_ref
        self.assertEqual(ref["channel_id"], "C111")
        self.assertEqual(ref["message_ts"], "1700000001.000001")
        self.assertIn("hello", ref["text"])

    def test_list_items_last_modified_parsed_from_ts(self):
        job = self._make_job(channel_ids="C111")
        mock_client = self._setup_client()
        ts = "1700000001.000001"
        mock_client.conversations_history.return_value = _make_history_result([_make_message(ts, "msg")])
        mock_client.conversations_replies.return_value = _make_replies_result([_make_message(ts, "msg")])

        items = list(job.list_items())
        self.assertIsInstance(items[0].last_modified, datetime)
        self.assertAlmostEqual(items[0].last_modified.timestamp(), float(ts), places=0)

    def test_list_items_empty_channel_yields_nothing(self):
        job = self._make_job(channel_ids="C111")
        mock_client = self._setup_client()
        mock_client.conversations_history.return_value = _make_history_result([])

        items = list(job.list_items())
        self.assertEqual(items, [])

    def test_list_items_multiple_channels(self):
        job = self._make_job(channel_ids="C111,C222")
        mock_client = self._setup_client()
        mock_client.conversations_history.return_value = _make_history_result(
            [_make_message("1700000001.000001", "msg")]
        )
        mock_client.conversations_replies.return_value = _make_replies_result(
            [_make_message("1700000001.000001", "msg")]
        )

        items = list(job.list_items())
        self.assertEqual(len(items), 2)

    # ------------------------------------------------------------------
    # list_items — channel_patterns mode
    # ------------------------------------------------------------------

    def test_list_items_with_channel_patterns(self):
        self.mock_client.conversations_list.return_value = {
            "channels": [
                {"id": "C001", "name": "general"},
                {"id": "C002", "name": "eng-backend"},
            ]
        }
        self.mock_client.conversations_history.return_value = _make_history_result(
            [_make_message("1700000001.000001", "msg")]
        )
        self.mock_client.conversations_replies.return_value = _make_replies_result(
            [_make_message("1700000001.000001", "msg")]
        )

        job = self._make_job(channel_patterns="general,eng.*")
        items = list(job.list_items())
        self.assertEqual(len(items), 2)
        self.mock_client.conversations_list.assert_called_once_with(types="public_channel,private_channel")

    def test_list_items_pattern_resolution_failure_returns_empty(self):
        self.mock_client.conversations_list.side_effect = Exception("API error")

        job = self._make_job(channel_patterns="general")
        items = list(job.list_items())
        self.assertEqual(items, [])

    # ------------------------------------------------------------------
    # list_items — no channels configured
    # ------------------------------------------------------------------

    def test_list_items_no_channels_configured_returns_empty(self):
        job = self._make_job()
        items = list(job.list_items())
        self.assertEqual(items, [])

    # ------------------------------------------------------------------
    # get_raw_content
    # ------------------------------------------------------------------

    def test_get_raw_content_returns_text_from_source_ref(self):
        job = self._make_job(channel_ids="C123")
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": "C123",
                "message_ts": "1700000001.000001",
                "text": "Hello world",
            },
        )
        self.assertEqual(job.get_raw_content(item), "Hello world")

    def test_get_raw_content_empty_text_returns_empty_string(self):
        job = self._make_job(channel_ids="C123")
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": "C123",
                "message_ts": "1700000001.000001",
                "text": "",
            },
        )
        self.assertEqual(job.get_raw_content(item), "")

    def test_get_raw_content_none_text_returns_empty_string(self):
        job = self._make_job(channel_ids="C123")
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": "C123",
                "message_ts": "1700000001.000001",
                "text": None,
            },
        )
        self.assertEqual(job.get_raw_content(item), "")

    # ------------------------------------------------------------------
    # get_item_name
    # ------------------------------------------------------------------

    def test_get_item_name_format(self):
        job = self._make_job(channel_ids="C123456")
        item = IngestionItem(
            id="slack:test_slack:C123456:1700000001.000001",
            source_ref={
                "channel_id": "C123456",
                "message_ts": "1700000001.000001",
                "text": "",
            },
        )
        name = job.get_item_name(item)
        self.assertIn("C123456", name)
        self.assertIn("1700000001.000001", name)

    def test_get_item_name_sanitizes_special_chars(self):
        job = self._make_job(channel_ids="C123")
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": "C123",
                "message_ts": "1700000001.000001",
                "text": "",
            },
        )
        name = job.get_item_name(item)
        self.assertIn(".", name)  # slugify preserves dots

    def test_get_item_name_truncates_to_255(self):
        long_id = "C" + "x" * 300
        job = self._make_job(channel_ids="C123")
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": long_id,
                "message_ts": "1700000001.000001",
                "text": "",
            },
        )
        self.assertLessEqual(len(job.get_item_name(item)), 255)

    # ------------------------------------------------------------------
    # get_extra_metadata
    # ------------------------------------------------------------------

    def test_get_extra_metadata_contains_all_fields(self):
        job = self._make_job(channel_ids="C123456")
        self.mock_client.chat_getPermalink.return_value = {
            "permalink": "https://workspace.slack.com/archives/C123456/p1700000001000001"
        }
        self.mock_client.users_info.return_value = {"user": {"real_name": "Alice"}}
        self.mock_client.conversations_info.return_value = {"channel": {"name": "general"}}
        item = IngestionItem(
            id="slack:test_slack:C123456:1700000001.000001",
            source_ref={
                "channel_id": "C123456",
                "message_ts": "1700000001.000001",
                "thread_ts": "1700000001.000001",
                "user_id": "U123",
                "text": "msg",
            },
        )
        extra = job.get_extra_metadata(item=item, content="msg", metadata={})

        self.assertEqual(extra["channel_id"], "C123456")
        self.assertEqual(extra["channel_name"], "general")
        self.assertEqual(extra["message_ts"], "1700000001.000001")
        self.assertEqual(extra["thread_ts"], "1700000001.000001")
        self.assertEqual(extra["username"], "Alice")
        self.assertEqual(extra["url"], "https://workspace.slack.com/archives/C123456/p1700000001000001")

    def test_get_extra_metadata_keeps_null_thread_and_blank_sender(self):
        job = self._make_job(channel_ids="C123456")
        self.mock_client.conversations_info.return_value = {"channel": {"name": "general"}}
        self.mock_client.chat_getPermalink.return_value = {"permalink": "https://slack.example/message"}
        item = IngestionItem(
            id="slack:test_slack:C123456:1700000001.000001",
            source_ref={"channel_id": "C123456", "message_ts": "1700000001.000001"},
        )

        extra = job.get_extra_metadata(item, "", {})

        self.assertEqual(
            list(extra.items()),
            [
                ("channel_id", "C123456"),
                ("channel_name", "general"),
                ("message_ts", "1700000001.000001"),
                ("thread_ts", None),
                ("username", ""),
                ("url", "https://slack.example/message"),
            ],
        )
        self.mock_client.users_info.assert_not_called()

    def test_get_permalink_falls_back_on_api_error(self):
        job = self._make_job(channel_ids="C123456")
        self.mock_client.chat_getPermalink.side_effect = SlackApiError("error", {"error": "channel_not_found"})
        url = job._get_permalink("C123456", "1700000001.000001")
        self.assertIn("C123456", url)
        self.assertIn("app_redirect", url)

    # ------------------------------------------------------------------
    # _resolve_username / _resolve_channel_name
    # ------------------------------------------------------------------

    def test_resolve_username_returns_real_name(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.users_info.return_value = {"user": {"real_name": "Alice Smith", "name": "alice"}}
        self.assertEqual(job._resolve_username("U001"), "Alice Smith")

    def test_resolve_username_caches_result(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.users_info.return_value = {"user": {"real_name": "Alice"}}
        job._resolve_username("U001")
        job._resolve_username("U001")
        self.mock_client.users_info.assert_called_once()

    def test_resolve_username_falls_back_on_api_error(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.users_info.side_effect = SlackApiError("error", {"error": "user_not_found"})
        self.assertEqual(job._resolve_username("U001"), "U001")

    def test_resolve_channel_name_returns_name(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.conversations_info.return_value = {"channel": {"name": "general"}}
        self.assertEqual(job._resolve_channel_name("C123"), "general")

    def test_resolve_channel_name_caches_result(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.conversations_info.return_value = {"channel": {"name": "general"}}
        job._resolve_channel_name("C123")
        job._resolve_channel_name("C123")
        self.mock_client.conversations_info.assert_called_once()

    # ------------------------------------------------------------------
    # _resolve_mentions
    # ------------------------------------------------------------------

    def test_resolve_mentions_user(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.users_info.return_value = {"user": {"real_name": "Alice"}}
        self.assertEqual(job._resolve_mentions("<@U001> hello"), "@Alice hello")

    def test_resolve_mentions_channel_with_label(self):
        job = self._make_job(channel_ids="C123")
        self.assertEqual(job._resolve_mentions("join <#C001|general> "), "join #general")

    def test_resolve_mentions_channel_without_label(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.conversations_info.return_value = {"channel": {"name": "general"}}
        self.assertEqual(job._resolve_mentions("join <#C001> "), "join #general")

    # ------------------------------------------------------------------
    # _get_channel_ids_by_patterns
    # ------------------------------------------------------------------

    def test_get_channel_ids_by_patterns_exact_match(self):
        job = self._make_job(channel_patterns="general")
        self.mock_client.conversations_list.return_value = {
            "channels": [
                {"id": "C001", "name": "general"},
                {"id": "C002", "name": "random"},
            ]
        }
        ids = job._get_channel_ids_by_patterns(["general"])
        self.assertEqual(ids, ["C001"])

    def test_get_channel_ids_by_patterns_regex_match(self):
        job = self._make_job(channel_patterns="eng.*")
        self.mock_client.conversations_list.return_value = {
            "channels": [
                {"id": "C001", "name": "eng-backend"},
                {"id": "C002", "name": "eng-frontend"},
                {"id": "C003", "name": "random"},
            ]
        }
        ids = sorted(job._get_channel_ids_by_patterns(["eng.*"]))
        self.assertEqual(ids, ["C001", "C002"])

    def test_get_channel_ids_by_patterns_no_match(self):
        job = self._make_job(channel_patterns="nonexistent")
        self.mock_client.conversations_list.return_value = {"channels": [{"id": "C001", "name": "general"}]}
        ids = job._get_channel_ids_by_patterns(["nonexistent"])
        self.assertEqual(ids, [])

    def test_get_channel_ids_by_patterns_paginates(self):
        job = self._make_job(channel_patterns="general")
        self.mock_client.conversations_list.side_effect = [
            {
                "channels": [{"id": "C001", "name": "general"}],
                "response_metadata": {"next_cursor": "cursor1"},
            },
            {
                "channels": [{"id": "C002", "name": "general-2"}],
                "response_metadata": {"next_cursor": ""},
            },
        ]
        ids = job._get_channel_ids_by_patterns(["general"])
        self.assertEqual(ids, ["C001"])
        self.assertEqual(self.mock_client.conversations_list.call_count, 2)

    def test_get_channel_ids_by_patterns_preserves_discovery_order(self):
        job = self._make_job(channel_patterns="eng.*")
        self.mock_client.conversations_list.return_value = {
            "channels": [
                {"id": "C001", "name": "eng-backend"},
                {"id": "C002", "name": "eng-frontend"},
                {"id": "C001", "name": "eng-backend"},  # duplicate
            ]
        }
        ids = job._get_channel_ids_by_patterns(["eng.*"])
        self.assertEqual(ids, ["C001", "C002"])

    def test_yield_messages_latest_date_includes_midday_messages(self):
        # A message timestamped at midday on latest_date must be included.
        # latest_date midnight was previously passed as-is, excluding same-day messages.
        from datetime import UTC, date

        latest = date(2024, 6, 15)
        # midday on 2024-06-15 in UTC
        midday_ts = datetime(2024, 6, 15, 12, 0, 0, tzinfo=UTC).timestamp()
        midday_ts_str = f"{midday_ts:.6f}"

        job = self._make_job(channel_ids="C123", earliest_date="2024-01-01", latest_date=str(latest))
        self.mock_client.conversations_history.return_value = _make_history_result(
            [{"ts": midday_ts_str, "text": "midday msg", "reply_count": 0}]
        )
        items = list(job.list_items())
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_ref["message_ts"], midday_ts_str)

    # ------------------------------------------------------------------
    # _yield_messages — thread broadcast / threadless skip
    # ------------------------------------------------------------------

    def test_yield_messages_skips_thread_broadcasts(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.conversations_history.return_value = _make_history_result(
            [
                _make_message("1700000001.000001", "top-level msg"),
                {
                    "ts": "1700000001.000002",
                    "text": "broadcast",
                    "subtype": "thread_broadcast",
                    "thread_ts": "1700000001.000001",
                },
            ]
        )
        self.mock_client.conversations_replies.return_value = _make_replies_result(
            [_make_message("1700000001.000001", "top-level msg")]
        )
        items = list(job.list_items())
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].source_ref["message_ts"], "1700000001.000001")

    def test_yield_messages_skips_replies_api_call_when_no_replies(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.conversations_history.return_value = _make_history_result(
            [{"ts": "1700000001.000001", "text": "msg no replies", "reply_count": 0}]
        )
        list(job.list_items())
        self.mock_client.conversations_replies.assert_not_called()

    # ------------------------------------------------------------------
    # _yield_thread_messages — individual reply items
    # ------------------------------------------------------------------

    def test_yield_thread_messages_yields_individual_items(self):
        self.mock_client.conversations_replies.return_value = _make_replies_result(
            [
                _make_message("1700000001.000001", "parent msg"),
                _make_message("1700000001.000002", "reply 1"),
            ]
        )
        job = self._make_job(channel_ids="C123")
        items = list(job._yield_thread_messages("C123", "1700000001.000001"))
        self.assertEqual(len(items), 2)
        texts = [item.source_ref["text"] for item in items]
        self.assertIn("parent msg", texts)
        self.assertIn("reply 1", texts)

    def test_yield_thread_messages_skips_messages_without_text(self):
        self.mock_client.conversations_replies.return_value = _make_replies_result(
            [
                _make_message("1700000001.000001", "parent msg"),
                {"ts": "1700000001.000002"},
                {"ts": "1700000001.000003", "text": ""},
                _make_message("1700000001.000004", "reply with text"),
            ]
        )
        job = self._make_job(channel_ids="C123")
        items = list(job._yield_thread_messages("C123", "1700000001.000001"))
        texts = [item.source_ref["text"] for item in items]
        self.assertIn("parent msg", texts)
        self.assertIn("reply with text", texts)
        self.assertEqual(len(items), 2)

    def test_yield_thread_messages_sets_thread_ts(self):
        self.mock_client.conversations_replies.return_value = _make_replies_result(
            [
                _make_message("1700000001.000001", "parent"),
                _make_message("1700000001.000002", "reply"),
            ]
        )
        job = self._make_job(channel_ids="C123")
        items = list(job._yield_thread_messages("C123", "1700000001.000001"))
        for item in items:
            self.assertEqual(item.source_ref["thread_ts"], "1700000001.000001")

    def test_list_items_threaded_message_yields_individual_reply_items(self):
        threaded_msg = {"ts": "1700000001.000001", "text": "root", "reply_count": 2}
        self.mock_client.conversations_history.return_value = _make_history_result([threaded_msg])
        self.mock_client.conversations_replies.return_value = _make_replies_result(
            [
                _make_message("1700000001.000001", "root msg"),
                _make_message("1700000001.000002", "reply 1"),
            ]
        )
        job = self._make_job(channel_ids="C123")
        items = list(job.list_items())

        self.assertEqual(len(items), 2)
        self.mock_client.conversations_replies.assert_called_once()
        for item in items:
            self.assertEqual(item.source_ref["thread_ts"], "1700000001.000001")

    # ------------------------------------------------------------------
    # Integration: process_item
    # ------------------------------------------------------------------

    def test_process_item_calls_vector_store_and_metadata_tracker(self):
        job = self._make_job(channel_ids="C123")
        self.mock_client.conversations_info.return_value = {"channel": {"name": "general"}}
        self.mock_client.chat_getPermalink.return_value = {"permalink": "https://slack.example/message"}
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": "C123",
                "message_ts": "1700000001.000001",
                "text": "channel content",
            },
        )
        job.vector_manager.insert_documents = Mock()

        with (
            patch.object(job.metadata_tracker, "get_latest_record", return_value=None),
            patch.object(job.metadata_tracker, "record_metadata") as mock_record,
            patch.object(job.metadata_tracker, "delete_previous_embeddings"),
        ):
            result = job.process_item(item)

        self.assertEqual(result, 1)
        job.vector_manager.insert_documents.assert_called_once()
        (document,) = job.vector_manager.insert_documents.call_args.args[0]
        self.assertIsNone(document.metadata["thread_ts"])
        self.assertEqual(document.metadata["url"], "https://slack.example/message")
        mock_record.assert_called_once()

    def test_process_item_skips_duplicate_checksum(self):
        job = self._make_job(channel_ids="C123")
        item = IngestionItem(
            id="slack:test_slack:C123:1700000001.000001",
            source_ref={
                "channel_id": "C123",
                "message_ts": "1700000001.000001",
                "text": "same content",
            },
        )
        job._seen_add = Mock(return_value=False)
        job.vector_manager.insert_documents = Mock()

        with patch.object(job.metadata_tracker, "get_latest_record", return_value=None):
            with patch.object(job.metadata_tracker, "record_metadata"):
                result = job.process_item(item)

        self.assertEqual(result, 0)
        job.vector_manager.insert_documents.assert_not_called()


if __name__ == "__main__":
    unittest.main()

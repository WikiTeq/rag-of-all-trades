import unittest
from datetime import date, datetime
from enum import StrEnum
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from pydantic import BaseModel, Field

from api.v1.metadata.routes import router
from tasks.bookstack_ingestion import BookStackIngestionJob
from tasks.factory import IngestionJobFactory


class SampleStatus(StrEnum):
    OPEN = "open"


class SampleFileMetadata(BaseModel):
    from_: str = Field(serialization_alias="from", description="Sender")
    labels: list[str] | None = Field(default=None, description="Labels")
    due: date = Field(description="Due date")
    updated: datetime = Field(description="Updated at")
    url: str = Field(description="Item URL")
    checksum: str = Field(description="Internal checksum")
    external_id: str = Field(description="File ID")
    status: SampleStatus = Field(description="Status")


class SampleIssueMetadata(BaseModel):
    url: str = Field(description="Item URL")
    issue_number: int = Field(description="Issue number")
    external_id: int = Field(description="Issue ID")


class SampleConnector(BookStackIngestionJob):
    metadata_schemas = (SampleFileMetadata, SampleIssueMetadata)

    def __init__(self, config):
        raise AssertionError("Metadata discovery must not construct an ingestion job")


class MetadataApiTests(unittest.TestCase):
    def setUp(self):
        app = FastAPI(redirect_slashes=False)
        app.include_router(router, prefix="/api/v1")
        self.client = TestClient(app)
        auth = patch("api.dependencies.settings.env.API_KEY", "")
        auth.start()
        self.addCleanup(auth.stop)

    def get_fields(self):
        response = self.client.get("/api/v1/metadata")
        self.assertEqual(response.status_code, 200, response.text)
        rows = response.json()
        fields = {(row["source"], row["name"]): row for row in rows}
        self.assertEqual(len(fields), len(rows))
        return fields

    def test_exposes_core_allowlist_and_existing_connector_schemas(self):
        fields = self.get_fields()
        self.assertEqual(
            {name for source, name in fields if source == "core"},
            {"source", "format", "source_name", "file_name", "last_modified"},
        )
        self.assertEqual(fields["core", "last_modified"]["type"], "string")
        self.assertEqual(
            fields["bookstack", "url"],
            {"source": "bookstack", "name": "url", "type": "string", "description": "URL of the item in BookStack"},
        )
        self.assertEqual(fields["bookstack", "owner"]["type"], "string")
        self.assertEqual(fields["directory", "file_size"]["type"], "integer")
        for source in ("mediawiki", "s3", "serpapi", "web"):
            self.assertTrue(any(field_source == source for field_source, _ in fields))

    def test_lists_newly_registered_connector_schemas(self):
        fields = self.get_fields()
        expected = {
            "box": "box_file_id",
            "confluence": "page_id",
            "dropbox": "file_path",
            "gitbook": "page_id",
            "gitlab": "issue_number",
            "jira": "assignee",
            "notion": "public_url",
            "onedrive": "onedrive_file_name",
            "pipedrive": "pipedrive_id",
            "sharepoint": "file_path",
            "slack": "channel_id",
            "trello": "card_id",
        }
        for source, field in expected.items():
            with self.subTest(source=source):
                self.assertIn((source, field), fields)
        self.assertIn(("gitlab", "gitlab_file_name"), fields)
        self.assertNotIn(("sharepoint", "file_name"), fields)

    def test_discovers_new_connector_schemas_and_serialized_names(self):
        with patch.dict(IngestionJobFactory._registry, {"sample": SampleConnector}):
            fields = self.get_fields()
        self.assertEqual(
            {name: row["type"] for (source, name), row in fields.items() if source == "sample"},
            {
                "from": "string",
                "labels": "array",
                "due": "date",
                "updated": "date-time",
                "url": "string",
                "issue_number": "integer",
                "external_id": "integer|string",
                "status": "string",
            },
        )
        self.assertEqual(fields["sample", "from"]["description"], "Sender")
        self.assertEqual(fields["sample", "external_id"]["description"], "File ID / Issue ID")

    def test_requires_bearer_token_when_configured(self):
        with patch("api.dependencies.settings.env.API_KEY", "test-key"):
            self.assertEqual(self.client.get("/api/v1/metadata").status_code, 401)
            self.assertEqual(
                self.client.get("/api/v1/metadata", headers={"Authorization": "Bearer wrong"}).status_code, 401
            )
            response = self.client.get("/api/v1/metadata", headers={"Authorization": "Bearer test-key"})
            self.assertEqual(response.status_code, 200, response.text)

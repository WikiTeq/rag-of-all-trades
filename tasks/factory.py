from pydantic import BaseModel

from tasks.base import IngestionJob
from tasks.bookstack_ingestion import BookStackIngestionJob
from tasks.box_ingestion import BoxIngestionJob
from tasks.clickup_ingestion import ClickUpIngestionJob
from tasks.confluence_ingestion import ConfluenceIngestionJob
from tasks.database_ingestion import DatabaseIngestionJob
from tasks.directory_ingestion import DirectoryIngestionJob
from tasks.dropbox_ingestion import DropboxIngestionJob
from tasks.fireflies_ingestion import FirefliesIngestionJob
from tasks.gitbook_ingestion import GitBookIngestionJob
from tasks.github_ingestion import GitHubIngestionJob
from tasks.gitlab_ingestion import GitLabIngestionJob
from tasks.imap_ingestion import IMAPIngestionJob
from tasks.jira_ingestion import JiraIngestionJob
from tasks.mediawiki_ingestion import MediaWikiIngestionJob
from tasks.notion_ingestion import NotionIngestionJob
from tasks.onedrive_ingestion import OneDriveIngestionJob
from tasks.outlook_ingestion import OutlookIngestionJob
from tasks.pipedrive_ingestion import PipedriveIngestionJob
from tasks.s3_ingestion import S3IngestionJob
from tasks.serpapi_ingestion import SerpAPIIngestionJob
from tasks.sharepoint_ingestion import SharePointIngestionJob
from tasks.slack_ingestion import SlackIngestionJob
from tasks.trello_ingestion import TrelloIngestionJob
from tasks.web_ingestion import WebIngestionJob
from tasks.wikijs_ingestion import WikiJsIngestionJob


class IngestionJobFactory:
    _registry = {}

    @classmethod
    def register(cls, job_type: str, job_class):
        if not issubclass(job_class, IngestionJob):
            raise ValueError(f"{job_class} must inherit from IngestionJob")
        cls._registry[job_type] = job_class

    @classmethod
    def metadata_schemas_by_source(cls) -> dict[str, tuple[type[BaseModel], ...]]:
        """Return declared metadata schemas without constructing ingestion jobs."""
        return {source: job.metadata_schemas for source, job in cls._registry.items() if job.metadata_schemas}

    @classmethod
    def create(cls, job_type: str, config: dict) -> IngestionJob:
        job_class = cls._registry.get(job_type)
        if not job_class:
            raise ValueError(f"No ingestion job registered for type: {job_type}")
        return job_class(config)


IngestionJobFactory.register("bookstack", BookStackIngestionJob)
IngestionJobFactory.register("box", BoxIngestionJob)
IngestionJobFactory.register("s3", S3IngestionJob)
IngestionJobFactory.register("mediawiki", MediaWikiIngestionJob)
IngestionJobFactory.register("jira", JiraIngestionJob)
IngestionJobFactory.register("serpapi", SerpAPIIngestionJob)
IngestionJobFactory.register("directory", DirectoryIngestionJob)
IngestionJobFactory.register("web", WebIngestionJob)
IngestionJobFactory.register("pipedrive", PipedriveIngestionJob)
IngestionJobFactory.register("slack", SlackIngestionJob)
IngestionJobFactory.register("imap", IMAPIngestionJob)
IngestionJobFactory.register("onedrive", OneDriveIngestionJob)
IngestionJobFactory.register("sharepoint", SharePointIngestionJob)
IngestionJobFactory.register("github", GitHubIngestionJob)
IngestionJobFactory.register("notion", NotionIngestionJob)
IngestionJobFactory.register("dropbox", DropboxIngestionJob)
IngestionJobFactory.register("confluence", ConfluenceIngestionJob)
IngestionJobFactory.register("outlook", OutlookIngestionJob)
IngestionJobFactory.register("gitlab", GitLabIngestionJob)
IngestionJobFactory.register("trello", TrelloIngestionJob)
IngestionJobFactory.register("gitbook", GitBookIngestionJob)
IngestionJobFactory.register("database", DatabaseIngestionJob)
IngestionJobFactory.register("fireflies", FirefliesIngestionJob)
IngestionJobFactory.register("wikijs", WikiJsIngestionJob)
IngestionJobFactory.register("clickup", ClickUpIngestionJob)

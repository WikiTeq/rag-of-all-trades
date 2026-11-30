import logging
import os
from typing import Any

from pydantic import BaseModel, Field

from tasks.base import IngestionJob
from tasks.helper_classes.ingestion_item import IngestionItem
from utils.s3_client import get_s3_client
from utils.text import sanitize_ascii_key

logger = logging.getLogger(__name__)


class S3MetadataSchema(BaseModel):
    bucket: str = Field(description="Name of the S3 bucket the object was ingested from")
    object_key: str = Field(description="Object key inside the bucket")
    file_extension: str = Field(description="File extension including leading dot, empty when the key has none")


class S3IngestionJob(IngestionJob):
    metadata_schemas = (S3MetadataSchema,)

    @property
    def source_type(self) -> str:
        return "s3"

    def __init__(self, config):
        super().__init__(config)

        cfg = config.get("config", {})

        self.bucket = cfg.get("bucket", "").strip()
        if not self.bucket:
            raise ValueError("S3 connector requires 'bucket' in config")

        client_params = {
            "endpoint": cfg.get("endpoint"),
            "access_key": cfg.get("access_key"),
            "secret_key": cfg.get("secret_key"),
            "region": cfg.get("region"),
            "use_ssl": cfg.get("use_ssl", True),
        }
        self.s3_client, _ = get_s3_client(**client_params)

    def list_items(self):
        """
        Generator that yields S3 items one at a time to avoid loading
        all items into memory at once (critical for large buckets).
        """
        continuation_token = None
        while True:
            try:
                params = {"Bucket": self.bucket, "MaxKeys": 1000}
                if continuation_token:
                    params["ContinuationToken"] = continuation_token

                resp = self.s3_client.list_objects_v2(**params)
                contents = resp.get("Contents", [])

                for obj in contents:
                    if not obj["Key"].endswith("/"):
                        yield IngestionItem(
                            id=f"s3://{self.bucket}/{obj['Key']}",
                            source_ref=(self.bucket, obj["Key"]),
                            last_modified=obj["LastModified"],
                        )

                if resp.get("IsTruncated"):
                    continuation_token = resp.get("NextContinuationToken")
                else:
                    break

            except Exception as e:
                logger.error(f"[{self.bucket}] Failed to list objects: {e}")
                break

    def get_raw_content(self, item: IngestionItem):
        bucket, key = item.source_ref
        try:
            obj = self.s3_client.get_object(Bucket=bucket, Key=key)
            content_bytes = obj["Body"].read()
            file_extension = os.path.splitext(key)[1] or None
            converted = self.convert_to_markdown(content_bytes, file_extension=file_extension)
            return converted or content_bytes.decode("utf-8", errors="ignore")
        except Exception as e:
            logger.error(f"[{bucket}/{key}] Failed to fetch content: {e}")
            return ""

    def get_item_name(self, item: IngestionItem):
        _, key = item.source_ref
        return sanitize_ascii_key(key, max_len=255)

    def get_extra_metadata(self, item: IngestionItem, _content: str, _metadata: dict[str, Any]) -> dict[str, Any]:
        """Return S3-specific metadata fields."""
        bucket, key = item.source_ref
        return S3MetadataSchema(
            bucket=bucket,
            object_key=key,
            file_extension=os.path.splitext(key)[1],
        ).model_dump()

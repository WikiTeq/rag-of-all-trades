from pydantic import BaseModel, Field


class MetadataField(BaseModel):
    source: str = Field(description="Stored connector type, or 'core' for fields shared by all connectors")
    name: str = Field(description="Stored field name")
    type: str = Field(description="Field type, with alternatives separated by '|'")
    description: str = Field(description="Description from the metadata schema")

from pydantic import BaseModel, Field, field_validator

from api.v1.shared_schema import SourceReference
from utils.api import validate_similarity_cutoff


class QueryRequest(BaseModel):
    query: str = Field(pattern=r"\S")
    top_k: int = Field(default=20, ge=1, le=100)
    similarity_cutoff: float | None = None

    @field_validator("query")
    @classmethod
    def validate_query(cls, value: str) -> str:
        if not value or not value.strip():
            raise ValueError("Query cannot be empty")
        return value

    @field_validator("top_k")
    @classmethod
    def validate_top_k(cls, value: int) -> int:
        if not (1 <= value <= 100):
            raise ValueError("top_k must be between 1 and 100")
        return value

    _validate_similarity_cutoff = field_validator("similarity_cutoff")(validate_similarity_cutoff)


class QueryResponse(BaseModel):
    answer: str
    references: list[SourceReference]

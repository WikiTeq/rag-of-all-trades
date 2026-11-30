from collections.abc import Set
from typing import Any

from fastapi import APIRouter, Depends
from pydantic import BaseModel

from api.dependencies import require_api_key
from tasks.factory import IngestionJobFactory
from tasks.schemas import BaseMetadataSchema

from .schema import MetadataField

router = APIRouter(prefix="/metadata", tags=["Applications APIs"])
CORE_METADATA_FIELDS = frozenset({"source", "format", "source_name", "file_name", "last_modified"})


def _field_types(schema: dict[str, Any], definitions: dict[str, Any]) -> set[str]:
    if ref := schema.get("$ref"):
        # Pydantic model_json_schema uses local references for named definitions.
        return _field_types(definitions.get(ref.removeprefix("#/$defs/"), {}), definitions)
    if options := schema.get("anyOf") or schema.get("oneOf"):
        return set().union(*(_field_types(option, definitions) for option in options))
    field_type = schema.get("type")
    if field_type == "string" and schema.get("format") in ("date", "date-time"):
        return {schema["format"]}
    return {field_type} if field_type and field_type != "null" else set()


def _describe_source(
    source: str, schemas: tuple[type[BaseModel], ...], names: Set[str] | None = None
) -> list[MetadataField]:
    fields: dict[str, tuple[set[str], set[str]]] = {}
    for model in schemas:
        # Serialization mode uses the output keys, including serialization aliases.
        schema = model.model_json_schema(mode="serialization", by_alias=True)
        definitions = schema.get("$defs", {})
        for name, field_schema in schema.get("properties", {}).items():
            if names is not None and name not in names:
                continue
            if source != "core" and name in BaseMetadataSchema.model_fields:
                continue
            types, descriptions = fields.setdefault(name, (set(), set()))
            types.update(_field_types(field_schema, definitions))
            if description := field_schema.get("description"):
                descriptions.add(description)

    return [
        MetadataField(
            source=source,
            name=name,
            type="|".join(sorted(types)) or "unknown",
            description=" / ".join(sorted(descriptions)),
        )
        for name, (types, descriptions) in sorted(fields.items())
    ]


@router.get("", response_model=list[MetadataField], responses={401: {"description": "Invalid or missing API key"}})
def discover_metadata(_auth: None = Depends(require_api_key)) -> list[MetadataField]:
    """List filter metadata fields declared by supported ingestion connectors."""
    result = _describe_source("core", (BaseMetadataSchema,), CORE_METADATA_FIELDS)
    for source, schemas in sorted(IngestionJobFactory.metadata_schemas_by_source().items()):
        result.extend(_describe_source(source, schemas))
    return result

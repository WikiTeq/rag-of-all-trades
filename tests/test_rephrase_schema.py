import unittest

import pytest
from pydantic import ValidationError

from api.v1.rephrase_retrieval.schema import QueryRequest


def test_default_top_k():
    req = QueryRequest(query="test")
    assert req.top_k == 20


@pytest.mark.parametrize(
    "top_k,expected",
    [
        (50, 50),
        (1, 1),
        (100, 100),
    ],
)
def test_top_k_valid(top_k, expected):
    assert QueryRequest(query="test", top_k=top_k).top_k == expected


@pytest.mark.parametrize("top_k", [0, 101])
def test_top_k_invalid_raises(top_k):
    with pytest.raises(ValidationError):
        QueryRequest(query="test", top_k=top_k)


@pytest.mark.parametrize("query", ["", "   ", "\t\n"])
def test_empty_query_raises(query):
    with pytest.raises(ValidationError):
        QueryRequest(query=query)


class TestRephraseSchemaTopKBounds(unittest.TestCase):
    def test_top_k_bounds_exported_to_json_schema(self):
        top_k_schema = QueryRequest.model_json_schema()["properties"]["top_k"]
        self.assertEqual(top_k_schema["minimum"], 1)
        self.assertEqual(top_k_schema["maximum"], 100)


@pytest.mark.parametrize("value", [0.0, 0.1, 1.0])
def test_similarity_cutoff_valid(value):
    assert QueryRequest(query="test", similarity_cutoff=value).similarity_cutoff == value


@pytest.mark.parametrize("value", [-0.01, 1.01])
def test_similarity_cutoff_invalid_raises(value):
    with pytest.raises(ValidationError):
        QueryRequest(query="test", similarity_cutoff=value)

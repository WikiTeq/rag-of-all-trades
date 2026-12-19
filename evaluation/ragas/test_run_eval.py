import asyncio
import math
from types import SimpleNamespace

import pytest
import run_eval

SAMPLE = {"id": "s1", "question": "q", "reference": "r", "contexts": ["c"], "answer": "a", "collect_error": None}


class _Result:
    def __init__(self, value):
        self.value = value


def _calls(value=None, exc=None):
    async def call(_sample):
        if exc:
            raise exc
        return _Result(value)

    return {name: call for name in run_eval.METRIC_NAMES}


def _score(sample, calls, secrets=()):
    return asyncio.run(run_eval.score_sample(sample, calls, asyncio.Semaphore(1), list(secrets)))


def test_scores_are_stored_as_floats():
    result = _score(SAMPLE, _calls(0.5))
    assert result["scores"] == {name: 0.5 for name in run_eval.METRIC_NAMES}
    assert result["score_errors"] == {}


def test_nan_score_is_missing_not_zero():
    result = _score(SAMPLE, _calls(math.nan))
    assert all(v is None for v in result["scores"].values())
    assert set(result["score_errors"].values()) == {"metric returned NaN"}


def test_collection_failure_skips_all_metrics():
    result = _score({**SAMPLE, "collect_error": "boom"}, _calls(1.0))
    assert all(v is None for v in result["scores"].values())
    assert set(result["score_errors"].values()) == {"skipped: collection failed"}


def test_empty_contexts_skip_context_metrics_but_not_correctness():
    result = _score({**SAMPLE, "contexts": []}, _calls(1.0))
    assert result["scores"]["factual_correctness"] == 1.0
    assert result["scores"]["context_recall"] is None
    assert result["score_errors"]["context_recall"] == "skipped: no retrieved contexts"


def test_metric_exception_is_recorded_and_secret_is_redacted():
    result = _score(SAMPLE, _calls(exc=RuntimeError("bad key sk-secret")), secrets=["sk-secret"])
    assert result["scores"]["faithfulness"] is None
    assert "sk-secret" not in result["score_errors"]["faithfulness"]
    assert "***" in result["score_errors"]["faithfulness"]


def test_summary_counts_missing_and_averages_only_scored():
    samples = [
        {"scores": {name: 1.0 for name in run_eval.METRIC_NAMES}},
        {"scores": {name: None for name in run_eval.METRIC_NAMES}},
        {"scores": {name: 0.5 for name in run_eval.METRIC_NAMES}},
    ]
    summary = run_eval.summarize(samples)["faithfulness"]
    assert summary == {"mean": 0.75, "scored": 2, "missing": 1}


def test_summary_with_no_scores_has_null_mean():
    summary = run_eval.summarize([{"scores": {name: None for name in run_eval.METRIC_NAMES}}])
    assert summary["context_recall"] == {"mean": None, "scored": 0, "missing": 1}


def test_chunk_from_another_source_stops_the_run():
    samples = [{"references": [{"source_name": "ragas_eval"}, {"source_name": "internal_wiki"}]}]
    with pytest.raises(SystemExit, match="internal_wiki"):
        run_eval.require_only_source(samples, "ragas_eval")


def test_chunks_from_the_required_source_pass():
    run_eval.require_only_source([{"references": [{"source_name": "ragas_eval"}]}], "ragas_eval")


def test_successful_retry_clears_the_earlier_error():
    attempts = iter([RuntimeError("timeout"), "answer"])

    async def create(**_kwargs):
        outcome = next(attempts)
        if isinstance(outcome, Exception):
            raise outcome
        choice = SimpleNamespace(message=SimpleNamespace(content=outcome), finish_reason="stop")
        return SimpleNamespace(choices=[choice])

    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=create)))
    result = asyncio.run(run_eval.generate_variant(client, "model", SAMPLE, "prompt", []))
    assert result["answer"] == "answer"
    assert result["collect_error"] is None


def test_rescore_keeps_the_source_run_settings():
    new_style = {"collection": {"top_k": 3}, "top_k": 99}
    assert run_eval.source_collection(new_style) == {"top_k": 3}
    assert run_eval.source_collection({"top_k": 7, "dataset_sha256": "abc"})["dataset_sha256"] == "abc"


def test_changed_corpus_file_stops_the_run(tmp_path):
    (tmp_path / "page.md").write_text("changed")
    dataset = {"corpus": {"pages": [{"file": "page.md", "sha256": "0" * 64}]}}
    with pytest.raises(SystemExit, match="page.md"):
        run_eval.corpus_hashes(dataset, tmp_path)


def test_run_with_no_chunks_stops_and_reports_the_collect_error():
    samples = [{"references": [], "collect_error": "ConnectError: refused"}]
    with pytest.raises(SystemExit, match="ConnectError"):
        run_eval.require_chunks(samples)


def test_one_sample_with_chunks_is_enough_to_continue():
    run_eval.require_chunks([{"references": [], "collect_error": "boom"}, {"references": [{}], "collect_error": None}])

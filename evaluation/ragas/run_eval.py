"""Ragas trial against a running ROAT API (MAIT-242).

Standalone: imports nothing from ROAT. Each question goes to POST /api/v1/rephrase.
The response holds the generated answer and the retrieved chunks, so the
contexts stay tied to the answer that used them. A separate judge LLM scores them.

Run: docker compose ... run --rm eval (see README.md in this directory).
"""

import argparse
import asyncio
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path

import httpx
from dotenv import load_dotenv
from openai import AsyncOpenAI
from ragas.llms import llm_factory
from ragas.metrics.collections import (
    ContextPrecisionWithReference,
    ContextRecall,
    FactualCorrectness,
    Faithfulness,
)

HERE = Path(__file__).parent
METRIC_NAMES = ("context_precision", "context_recall", "faithfulness", "factual_correctness")


def build_metric_calls(llm):
    """Map metric name to a callable that takes one collected sample."""
    precision = ContextPrecisionWithReference(llm=llm)
    recall = ContextRecall(llm=llm)
    faithfulness = Faithfulness(llm=llm)
    correctness = FactualCorrectness(llm=llm)
    return {
        "context_precision": lambda s: precision.ascore(
            user_input=s["question"], reference=s["reference"], retrieved_contexts=s["contexts"]
        ),
        "context_recall": lambda s: recall.ascore(
            user_input=s["question"], reference=s["reference"], retrieved_contexts=s["contexts"]
        ),
        "faithfulness": lambda s: faithfulness.ascore(
            user_input=s["question"], response=s["answer"], retrieved_contexts=s["contexts"]
        ),
        "factual_correctness": lambda s: correctness.ascore(response=s["answer"], reference=s["reference"]),
    }


def sha256_file(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def sanitize(exc, secrets):
    text = f"{type(exc).__name__}: {exc}"
    for secret in secrets:
        if secret:
            text = text.replace(secret, "***")
    return text[:300]


async def collect(client, url, api_key, sample, top_k):
    """Call /rephrase. Returns the sample with answer and contexts, or an error."""
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    started = time.monotonic()
    result = {**sample, "contexts": [], "answer": None, "references": [], "collect_error": None}
    try:
        payload = {"query": sample["question"], "top_k": top_k}
        resp = await client.post(f"{url}/api/v1/rephrase", json=payload, headers=headers)
        resp.raise_for_status()
        body = resp.json()
        refs = body.get("references") or []
        result["answer"] = body.get("answer")
        result["contexts"] = [r["text"] for r in refs if r.get("text")]
        result["references"] = [{k: r.get(k) for k in ("source_name", "title", "url", "score")} for r in refs]
    except Exception as exc:  # noqa: BLE001 - recorded per sample, not hidden
        result["collect_error"] = sanitize(exc, [api_key])
    result["collect_seconds"] = round(time.monotonic() - started, 2)
    return result


async def score_sample(sample, metric_calls, semaphore, secrets):
    """Score one sample. A missing or failed score stays None with a reason."""
    scores, errors = {}, {}
    for name, call in metric_calls.items():
        if sample["collect_error"]:
            scores[name], errors[name] = None, "skipped: collection failed"
        elif not sample["contexts"] and name != "factual_correctness":
            scores[name], errors[name] = None, "skipped: no retrieved contexts"
        elif not sample["answer"]:
            scores[name], errors[name] = None, "skipped: no answer"
        else:
            async with semaphore:
                try:
                    value = (await call(sample)).value
                    if value is None or (isinstance(value, float) and math.isnan(value)):
                        scores[name], errors[name] = None, "metric returned NaN"
                    else:
                        scores[name] = float(value)
                except Exception as exc:  # noqa: BLE001 - recorded per sample, not hidden
                    scores[name], errors[name] = None, sanitize(exc, secrets)
    return {**sample, "scores": scores, "score_errors": errors}


STRICT_SYSTEM_PROMPT = (
    "Answer the query using only the content provided below. Do not add facts from other knowledge. "
    "If the content does not contain the answer, say so. Be concise."
)
ORIGINAL_SYSTEM_PROMPT = "Rephrase the following content clearly and concisely."  # copy of the rephrase route prompt
PROMPTS = {"strict": STRICT_SYSTEM_PROMPT, "original": ORIGINAL_SYSTEM_PROMPT}
ROAT_USER_TEMPLATE = "Original Query: {query}\n\nContent:\n\n{chunks}"


async def generate_variant(client, model, sample, system_prompt, secrets, max_tokens=None, attempts=3):
    """Answer from the SAME retrieved contexts with a different system prompt (prompt-only change)."""
    result = {**sample, "answer": None, "collect_error": None}
    messages = [
        {"role": "system", "content": system_prompt},
        {
            "role": "user",
            "content": ROAT_USER_TEMPLATE.format(query=sample["question"], chunks="\n\n".join(sample["contexts"])),
        },
    ]
    for _ in range(attempts):
        try:
            extra = {"max_tokens": max_tokens} if max_tokens else {}
            resp = await client.chat.completions.create(model=model, messages=messages, **extra)
            result["answer"] = resp.choices[0].message.content
            result["finish_reason"] = resp.choices[0].finish_reason
            if result["answer"]:
                result["collect_error"] = None
                return result
        except Exception as exc:  # noqa: BLE001 - recorded per sample, not hidden
            result["collect_error"] = sanitize(exc, secrets)
    result["collect_error"] = result["collect_error"] or "model returned empty content"
    return result


async def openrouter_usage(http, base_url, api_key):
    """Total account usage in USD for this key, or None when unavailable."""
    try:
        resp = await http.get(f"{base_url}/key", headers={"Authorization": f"Bearer {api_key}"})
        return resp.json()["data"].get("usage")
    except Exception:  # noqa: BLE001 - cost is optional evidence
        return None


def require_only_source(samples, source_name):
    """Stop before judging if /rephrase returned a chunk from another source.

    /rephrase has no source filter, so a database with other content would leak it to the judge.
    """
    found = {str(r.get("source_name")) for s in samples for r in s["references"]}
    unexpected = sorted(found - {source_name})
    if unexpected:
        sys.exit(
            f"Stopped before judging, nothing saved: chunks from unexpected sources {unexpected}. "
            f"Use a database that holds only the '{source_name}' source."
        )


def require_chunks(samples):
    """Stop before judging if no sample got a chunk: ROAT failed or the sample pages are not ingested."""
    if any(s["references"] for s in samples):
        return
    reason = next((s["collect_error"] for s in samples if s["collect_error"]), "no chunks returned")
    sys.exit(
        f"Stopped before judging, nothing saved: no sample got any chunks ({reason}). "
        "Check that ROAT runs and that the ingestion task succeeded."
    )


def corpus_hashes(dataset, corpus_dir):
    """Hash the corpus files and stop if one differs from the frozen snapshot in the dataset."""
    hashes = {}
    for page in dataset["corpus"]["pages"]:
        hashes[page["file"]] = sha256_file(Path(corpus_dir) / page["file"])
        if hashes[page["file"]] != page["sha256"]:
            sys.exit(f"Corpus file {page['file']} does not match the hash in dataset.json")
    return hashes


def source_collection(run):
    """Collection settings of an earlier run. Rescore and variant runs keep these, not current values."""
    if run.get("collection"):
        return run["collection"]
    keys = ("timestamp", "roat_url", "roat_commit", "top_k", "dataset_sha256", "samples_requested")
    return {k: run.get(k) for k in keys}


def summarize(samples):
    """Mean over scored samples only, next to counts. Never counts a missing score as zero."""
    summary = {}
    for name in METRIC_NAMES:
        values = [s["scores"][name] for s in samples if s["scores"].get(name) is not None]
        summary[name] = {
            "mean": round(sum(values) / len(values), 4) if values else None,
            "scored": len(values),
            "missing": len(samples) - len(values),
        }
    return summary


def git_revision(path):
    try:
        out = subprocess.run(["git", "-C", str(path), "rev-parse", "--short", "HEAD"], capture_output=True, text=True)
        return out.stdout.strip() or "unknown"
    except OSError:
        return "unknown"


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--env-file", help="dotenv file with OPENROUTER_API_KEY, OPENROUTER_API_BASE, API_KEY")
    parser.add_argument("--roat-url", default=os.environ.get("ROAT_URL", "http://localhost:8000"))
    parser.add_argument("--judge-model", default=os.environ.get("JUDGE_MODEL", "openai/gpt-4o-mini"))
    parser.add_argument("--top-k", type=int, default=5)
    parser.add_argument("--source-name", default="ragas_eval", help="the only ROAT source that chunks may come from")
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--limit", type=int, help="use only the first N samples (smoke test)")
    parser.add_argument("--out-dir", default=str(HERE / "results"))
    parser.add_argument("--rescore", help="re-judge the saved answers of a run file (measures judge variation)")
    parser.add_argument("--variant-from", help="reuse a run's contexts, answer with a stricter prompt, then judge")
    parser.add_argument("--variant-prompt", choices=sorted(PROMPTS), default="strict")
    parser.add_argument("--max-tokens", type=int, help="output cap for --variant-from (ROAT effectively uses 256)")
    parser.add_argument(
        "--answer-model", default="nvidia/nemotron-3-ultra-550b-a55b:free", help="model for --variant-from"
    )
    args = parser.parse_args()

    if args.env_file:
        load_dotenv(args.env_file)
    judge_key = os.environ.get("OPENROUTER_API_KEY")
    judge_base = os.environ.get("OPENROUTER_API_BASE", "https://openrouter.ai/api/v1")
    roat_key = os.environ.get("API_KEY")
    if not judge_key:
        sys.exit("OPENROUTER_API_KEY is not set")
    secrets = [judge_key, roat_key]

    dataset = json.loads((HERE / "dataset.json").read_text())
    samples = dataset["samples"][: args.limit] if args.limit else dataset["samples"]

    hashes = corpus_hashes(dataset, HERE / "corpus")

    # Fail here, not after the paid calls, if the results folder is not writable.
    out_dir = Path(args.out_dir)
    try:
        out_dir.mkdir(exist_ok=True)
        with tempfile.TemporaryFile(dir=out_dir):
            pass
    except OSError as exc:
        sys.exit(f"Cannot write to {out_dir}: {exc}")

    judge_client = AsyncOpenAI(api_key=judge_key, base_url=judge_base)
    metric_calls = build_metric_calls(llm_factory(args.judge_model, provider="openai", client=judge_client))

    started = time.monotonic()
    async with httpx.AsyncClient(timeout=120) as http:
        usage_before = await openrouter_usage(http, judge_base, judge_key)
        if args.rescore or args.variant_from:
            source = json.loads(Path(args.rescore or args.variant_from).read_text())
            fields = ("id", "source_file", "question", "reference", "contexts", "answer", "references", "collect_error")
            collected = [{k: s.get(k) for k in fields} for s in source["samples"][: args.limit]]
            collection = source_collection(source["run"])
            if args.variant_from:
                collected = [
                    await generate_variant(
                        judge_client, args.answer_model, s, PROMPTS[args.variant_prompt], secrets, args.max_tokens
                    )
                    for s in collected
                ]
        else:
            collected = [await collect(http, args.roat_url, roat_key, s, args.top_k) for s in samples]
            require_chunks(collected)
            require_only_source(collected, args.source_name)
            collection = {
                "timestamp": datetime.now(UTC).isoformat(),
                "roat_url": args.roat_url,
                "roat_commit": os.environ.get("ROAT_COMMIT") or git_revision(HERE),
                "top_k": args.top_k,
                "required_source_name": args.source_name,
                "dataset_sha256": sha256_file(HERE / "dataset.json"),
                "corpus_sha256": hashes,
                # The file compose.eval.yml mounts into ROAT. It does not describe a stack started another way.
                "eval_config": (HERE / "config.eval.yaml").read_text(),
                "samples_requested": len(samples),
            }
    collect_seconds = round(time.monotonic() - started, 2)

    semaphore = asyncio.Semaphore(args.concurrency)
    scored = await asyncio.gather(*(score_sample(s, metric_calls, semaphore, secrets) for s in collected))
    total_seconds = round(time.monotonic() - started, 2)
    async with httpx.AsyncClient(timeout=30) as http:
        usage_after = await openrouter_usage(http, judge_base, judge_key)
    cost = round(usage_after - usage_before, 6) if None not in (usage_before, usage_after) else None

    report = {
        "run": {
            "mode": "variant_strict_prompt" if args.variant_from else "rescore" if args.rescore else "collect",
            "input_run": args.rescore or args.variant_from,
            "answer_model_for_variant": args.answer_model if args.variant_from else None,
            "variant_prompt": args.variant_prompt if args.variant_from else None,
            "variant_system_prompt": PROMPTS[args.variant_prompt] if args.variant_from else None,
            "variant_max_tokens": args.max_tokens if args.variant_from else None,
            "answers_finished_by_length": sum(1 for s in scored if s.get("finish_reason") == "length"),
            "openrouter_usage_delta_usd": cost,
            "timestamp": datetime.now(UTC).isoformat(),
            "collection": collection,
            "judge_model": args.judge_model,
            "judge_base_url": judge_base,
            "concurrency": args.concurrency,
            "script_sha256": sha256_file(__file__),
            "packages": {p: version(p) for p in ("ragas", "openai", "httpx")},
            "python": sys.version.split()[0],
            "seconds_collect": collect_seconds,
            "seconds_total": total_seconds,
            "judge_token_usage": "unknown (not exposed by the ragas collections metrics)",
            "samples_scored": len(scored),
        },
        "summary": summarize(scored),
        "samples": scored,
    }
    out_path = out_dir / f"run_{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False))
    print(json.dumps(report["summary"], indent=2))
    print(f"saved {out_path}")


if __name__ == "__main__":
    asyncio.run(main())

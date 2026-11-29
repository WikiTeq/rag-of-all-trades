# ROAT x Ragas evaluation (MAIT-242)

Opt-in evaluation harness, run by hand. It imports nothing from ROAT and adds nothing to
ROAT's `requirements.txt`. The script calls the running ROAT API (`POST /api/v1/rephrase`).
Each response holds the generated answer and the retrieved chunks, so contexts stay tied to
the answer that used them. A separate judge LLM scores the results with Ragas 0.4.4.

It lives in the ROAT repository so that a commit holds both the harness and the code to evaluate.
`run_eval.py` has its own copy of the `/rephrase` user message and system prompt, used only by
`--variant-from`. If you change the prompt in `api/v1/rephrase_retrieval/routes.py`, update the copy.

## Run with Docker Compose

Run all commands from the repository root.

Prerequisites:

- Docker with Compose.
- `.env` in the repository root. For a new clone, `cp .env.example .env` and set
  `OPENROUTER_API_KEY` (and `OPENROUTER_API_BASE` if you do not use OpenRouter). Set `API_KEY`
  only if you use API authentication. `POSTGRES_USER` and `POSTGRES_PASSWORD` must be safe to put
  in a URL.
- Ports 8000, 5432 and 6379 free. Stop your normal ROAT stack first.

Before the first start, make sure that `config.yaml` exists:

```bash
[ -f config.yaml ] || cp config.yaml.example config.yaml
```

If it is missing, Docker creates an empty `config.yaml` that belongs to root. You do not edit the
file. `compose.eval.yml` mounts [config.eval.yaml](config.eval.yaml) in its place. That file
has one source (the sample pages), local `all-mpnet-base-v2` embeddings and the `/rephrase` model. To evaluate other settings, edit it, then start again with an empty
database (see "Clean up").

The commands below use this shorthand, and run the harness with your user ID so that it can
write result files:

```bash
alias dc='docker compose -p ragas-eval -f compose.yml -f compose.dev.yml -f compose.eval.yml'
export EVAL_UID=$(id -u) EVAL_GID=$(id -g)
```

The `ragas-eval` project has its own containers and database volumes. Compose also points it at
its own Postgres and Redis, even if your `.env` names other servers. Your normal database is not
used. Do not add other sources to this stack: `/rephrase` has no source filter. The harness stops
before judging if a chunk comes from a source other than `ragas_eval`, but ROAT has already sent
that chunk to the `/rephrase` model by then.

`compose.dev.yml` builds ROAT from your checkout. Without it, `compose.yml` runs the published
`latest` image, and the results do not describe your code.

The local build gets the same tag as the published image,
`ghcr.io/wikiteq/rag-of-all-trades:latest`. To get the published image back, run
`docker compose -f compose.yml pull`.

### 1. Start ROAT and ingest the sample pages (once per database)

```bash
dc up -d --build api celery_worker
dc exec celery_worker celery -A celery_app call directory_ingest_ragas_eval
dc logs -f celery_worker     # wait until the ingestion task succeeds
```

The first build and start take a long time. They install the ML packages and download the
embedding model.

### 2. Evaluate

```bash
ROAT_COMMIT=$(git describe --always --dirty) dc run --rm --build eval
```

Results go to `evaluation/ragas/results/run_<timestamp>.json` (git-ignored). `ROAT_COMMIT` is
recorded in that file; the container cannot read it from git. A `-dirty` suffix means that
tracked files had uncommitted changes, and the commit alone does not identify the code. It names
your checkout, so restart the stack after you change code.

Each run calls two models through OpenRouter: the `/rephrase` model and the judge. The judge
costs money. To pass flags, give the full command, for example a one-sample smoke run:

```bash
dc run --rm eval python run_eval.py --limit 1
```

Other flags: `--top-k`, `--judge-model`, `--source-name`, `--concurrency`, `--rescore`, `--variant-from`.
Paths for the last two are inside the container, for example `results/run_<timestamp>.json`.
These two flags do not check sources. They send the questions, chunks and answers in the input
file to OpenRouter. Use only result files that came from the sample pages.

### Clean up

```bash
dc down        # keeps the ingested pages for the next run
dc down -v     # also deletes the ragas-eval database
```

### Offline tests

No network and no ROAT stack needed. CI does not run them, because it does not install Ragas.

```bash
dc run --rm --no-deps eval python -m pytest -q -p no:cacheprovider test_run_eval.py
```

### How to read a result file

`summary` gives each metric's mean with the number of scored and missing samples. Check
`missing` first: a mean over few samples says little. `samples[].score_errors` gives the reason
for each missing score. `run` records the judge model, script hash and packages. `run.collection`
records how the answers and chunks were collected: commit, `top_k`, dataset and corpus hashes,
and the text of `config.eval.yaml`. That text describes ROAT only if you started it with
`compose.eval.yml`. A `--rescore` or `--variant-from` run keeps `run.collection` from its input
file; for older input files, it keeps only the settings that they recorded.

## Dataset

`dataset.json`: 8 hand-written questions, 2 per page, over 4 frozen Wikipedia pages
(CC BY-SA 4.0, revision IDs and SHA-256 per page, access date 2026-11-22). Eight is the smallest
set that shows differences between pages and keeps judge cost low. It is not a quality baseline.

## Metrics

| Metric | Measures | Cannot show |
| --- | --- | --- |
| context_precision (with reference) | Whether useful chunks rank early | Whether the answer is good |
| context_recall | Whether the chunks contain what the reference answer says | Whether the reference itself is complete |
| faithfulness | Whether answer claims are supported by the retrieved chunks | Whether the answer is true. A true claim from model memory counts as unfaithful |
| factual_correctness | Overlap of claims between answer and reference answer | Quality of style or length. A long, correct answer scores low on precision |

Answer relevancy was skipped: it needs an evaluator embedding model, and the other four need only an LLM.

## Results (measured 2026-11-22)

These numbers come from the trial, before the harness moved into this repository. Treat them as
single observations from a very small set, not as established properties of ROAT or Ragas.

Setup: embedding `all-mpnet-base-v2` (local), hybrid search on, `top_k=5`, ROAT LLM
`nvidia/nemotron-3-ultra-550b-a55b:free`, judge `openai/gpt-4o-mini`, concurrency 2, 8 samples.
Retrieval metrics: context_precision 0.91, context_recall 1.00 in every run (same chunks).

Answer-step comparison on the same retrieved chunks (mean over scored samples):

| Answer source | Prompt | Output cap | Faithfulness | Factual correctness | Missing | Clean ending |
| --- | --- | --- | --- | --- | --- | --- |
| ROAT `/rephrase` (mean of 3 judge passes) | original | 256 (ROAT default) | 0.71 | 0.46 | 0 | 2/8 |
| direct, control A | original | 256 | 0.88 | 0.58 | 0 | 4/8 |
| direct, control B | original | none | 0.93 | 0.41 | 4 | 8/8 |
| direct, control C | strict | 256 | 0.94 | 0.87 | 1 | 4/8 |
| direct, 2 runs | strict | none | 0.95 / 0.98 | 0.81 / 0.78 | 0 | 8/8 |

"strict" system prompt: "Answer the query using only the content provided below. Do not add facts from
other knowledge. If the content does not contain the answer, say so. Be concise." Direct runs call the
model on OpenRouter with ROAT's user-message format, not through the ROAT API. One run per row except
where stated, so single rows are noisy.

### What the runs showed

- Factual correctness was higher with the strict prompt than with the original one in all three
  pairs (capped 0.87 vs 0.58, uncapped 0.78-0.81 vs 0.41). These are not controlled comparisons:
  the means can cover different samples (the uncapped original run is missing 4 of 8), and each
  row is one generation run, except where stated. The metric also penalizes extra claims,
  including true ones, so long answers score low.
- Faithfulness did not clearly separate the prompts. The original prompt with the same 256 cap
  scored 0.71 through ROAT and 0.88 in control A. This is one example of how much answers can
  vary between runs. It does not measure that variation or set a detection threshold.
- Three judge passes over one set of saved answers differed by at most 0.019 in faithfulness and
  0.003 in factual correctness. This says nothing about other answers or other judge models.
- Retrieval scores were at or near the top (recall 1.00), so this set cannot rank retrieval changes.

### Findings about ROAT (not about Ragas)

- Answers from `/rephrase` are cut off. ROAT never sets `max_tokens`, and LlamaIndex's OpenRouter class
  defaults to 256, so only 2 to 4 of 8 answers end cleanly. Control A shows 7 of 8 stopped by the length limit.
  Hypothesis, not verified: the free model is a reasoning model and its hidden reasoning uses part of the cap.
- `/rephrase` returns a 400 when the model returns empty content (seen once in 3 full runs, and 4 of 8
  empty answers in control B). The script records such samples as missing, never as zero.

## Effort, runtime, cost, limits

- Setup effort: about 2.5 min to install Ragas. Total hands-on time was not measured (about 2 hours, estimate).
- First ingestion: 359 s, mostly the one-time mpnet model download. 25 chunks from 4 files.
- One full run: about 207 s for 8 samples (39 s collecting from ROAT, about 168 s judging). A re-score
  without collecting takes about 170 s.
- Judge token counts: unknown (the Ragas collections metrics do not report them). Cost comes from the
  OpenRouter usage delta.
- Limits: 8 samples on 4 public pages is not a quality baseline. One judge model was used, so judge bias
  is unknown. Retrieval scores are saturated (recall 1.0), so this set cannot rank retrieval changes;
  it needs harder questions first. `/rephrase` rephrases chunks and does not answer directly. The API does
  not expose chunking or embedding settings. Ragas pulls in LangChain and prints
  deprecation warnings.

## Recommendation

Continue with Ragas, as an HTTP-only harness run by hand.

Observed: it ran against the real API with no ROAT change, and returned scores for the four
metrics. The evaluation packages install in their own image, apart from ROAT's. Do not install
`requirements-eval.txt` together with `requirements.txt`: they pin different versions of `pytest`
and `python-dotenv`.

Not established: how large a score difference must be to mean something, whether the scores
agree with human judgment (only a few samples were checked by hand), whether another judge model
would agree, and whether retrieval changes can be ranked. The Ragas LlamaIndex integration was
not used (ROAT's custom engine does not fit its query-engine helper), and no other evaluation
tools were compared.

Next steps:
1. Add harder retrieval questions (multi-page, keyword-only) and more samples.
2. Generate several answers per question and compare means, so generation noise is averaged out.
3. Raise or remove the 256-token cap in ROAT and check empty-content handling (separate ROAT issues).
4. Add no CI threshold until more runs show the spread.

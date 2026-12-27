# Memory Activation Benchmark

`lh-memory-bench` measures LuckyAgent memory retrieval quality and latency.
It follows the same experiment shape as `lh-cache-bench`: each run writes JSONL
round records plus per-scenario summary records, so different branches or
activation variants can be compared with the same command.

## Build

```bash
go run ./cmd/la-memory-bench --help
```

The default dataset is synthetic and isolated in a temporary memory vault. The
synthetic vault uses LuckyAgent Markdown memory notes with YAML frontmatter,
wikilinks, aliases, tags, and temporal-state fields. Generated notes start
23 hours before setup so ordinary setup time and delayed rounds stay in the
same 6–24 hour Tidal feedback bin. Runs lasting an hour or more can cross the
boundary. Access updates can also change the bin.

## Recommended A/B Run

Run the same command on the baseline branch and on the changed branch:

```bash
go run ./cmd/la-memory-bench \
  --variant baseline \
  --scenario all \
  --dataset synthetic \
  --size 10000 \
  --rounds 10 \
  --limit 6 \
  --out /tmp/lh-memory-bench/baseline.jsonl
```

```bash
go run ./cmd/la-memory-bench \
  --variant activation-v1 \
  --scenario all \
  --dataset synthetic \
  --size 10000 \
  --rounds 10 \
  --limit 6 \
  --out /tmp/lh-memory-bench/activation-v1.jsonl
```

Compare summaries:

```bash
jq -s '
  map(select(.type=="summary")) |
  map({
    variant,
    scenario,
    records,
    asserted_records,
    avg_duration_ms: (.avg_duration_ns / 1000000),
    p95_ms: (.p95_duration_ns / 1000000),
    avg_recall_at_k,
    avg_precision_at_k,
    avg_noise_at_k,
    avg_stale_hit_rate,
    graph_recall_lift,
    tidal_mrr_lift,
    tidal_stale_rate_delta,
    clean,
    quality_pass
  })
' /tmp/lh-memory-bench/*.jsonl
```

## Scenarios

- `lexical`: direct content/category/tag/alias recall.
- `graph`: runs each query twice, once with graph propagation disabled and once
  enabled. The summary reports graph recall lift and graph latency overhead.
- `temporal`: verifies expired, future, superseded, or otherwise inactive
  memories are not returned as active hits.
- `scale`: measures activation latency against the selected dataset size.
- `route`: measures `Store.Route` end-to-end routing signals such as risk flags
  and required tools.
- `tidal`: compares baseline ordering against the pluggable
  `TidalMemoryReranker`. The summary reports MRR lift because the first version
  is a conservative reranker, not a wider recall path. Synthetic tidal queries
  cover temporal preference shift, cross-topic transcription/config recall, and
  stale reward suppression. The summary also reports stale-rate delta and fails
  if `tidal_on` increases stale hits over `tidal_off`.
- `all`: runs all scenarios in order.

## Datasets

Synthetic dataset:

```bash
go run ./cmd/la-memory-bench --dataset synthetic --size 1000 --scenario graph
```

Real memory vault:

```bash
go run ./cmd/la-memory-bench \
  --dataset real \
  --memory-dir ~/.luckyagent/memory \
  --scenario scale \
  --query "女儿户外活动"
```

Real datasets usually do not include golden labels, so quality metrics are only
meaningful for synthetic runs unless a query override intentionally reuses a
synthetic golden case.

## Output

Each `round` record contains:

- latency: `duration_ns`, `duration_ms`
- retrieval results: `result_ids`, `result_count`
- quality: `recall_at_k`, `precision_at_k`, `mrr`, `ndcg_at_k`, `noise_at_k`, `no_expectation` (set when a query carries no expected IDs so recall/MRR/nDCG are left at `0` instead of faking `1.0`)
- temporal safety: `forbid_hit_count`, `stale_hit_rate`
- route signals for route scenario: `risk_flags`, `required_tools`, `risk_recall`, `tool_recall`
- run status: `clean`, `quality_pass`

Each `summary` record aggregates one scenario. `asserted_records` records how
many entries actually carried ground truth (used as the denominator for quality
averages so want-less queries do not distort scores). `gate_failures` lists
every assertion that broke, naming both the measured value and the threshold, so
a red run explains itself. A clean synthetic run means:

```text
errors == 0
forbid_hits <= --max-stale-hits (default 0)
avg recall >= --min-recall
avg noise <= --max-noise (over records with expected IDs)
route: risk_recall >= --min-recall and tool_recall >= --min-recall
tidal only: tidal_on mrr >= --min-recall, tidal mrr_lift >= 0, and stale_rate_delta <= 0
```

**Control arms are measured, not graded.** `graph_off` and `tidal_off` are the
deliberate baselines the experimental arm has to beat, so their noise and
forbidden hits never fail the gate. Everything else is graded. Consequently
`avg_noise_at_k` (all records, for reporting) and `gate_noise_at_k` (control
arms excluded, what the gate actually checks) can differ; the gate uses the
latter.

With `--enforce-gate` (default `true`), any failed scenario makes the process
exit non-zero, so the bench can be wired into CI:

```bash
lh-memory-bench -scenario all || echo "quality gate failed"
```

Defaults are intentionally lenient for early experiments:

```text
--min-recall 0.65
--max-noise 0.60
--max-stale-hits 0
```

# Kafka Airflow Contribution Scaffold

A worked example of landing one real contribution — `ResetConsumerGroupOffsetsOperator`
— into `apache/airflow`'s Kafka provider, and promoting it to production behind a
rule-checked, human-approved gate.

The provider can move a consumer group's offsets *forward* but has no way to reset
them, and `provider.yaml` registers only `operators.consume` / `operators.produce`.
This repo fills that gap and, more importantly, encodes every convention a new
contributor would otherwise learn by having a PR bounced: licence headers, mirrored
test paths, provider registration, and a handful of Kafka admin-client footguns that
are invisible to a normal test suite.

## Layout

| Path | What it is |
| --- | --- |
| `contribution/` | The PR itself, at the exact path it would occupy upstream. |
| `rules/*.yaml` | Source of truth for every convention; generates the linter's context and the docs below. |
| `tools/` | Offline, deterministic tooling: the linter, the offset dry-run/diff/apply/capture scripts, the policy check. |
| `policy/*.yaml` | Per-environment promotion policy (INT / STAG / PROD). |
| `deploy/` | The three environments the change is promoted through. |
| `.github/workflows/` | The CI gates: conventions, dev/int tests, and the production promotion workflow. |

Start with [`AGENTS.md`](AGENTS.md) for the full walkthrough, [`rules/README.md`](rules/README.md)
for the rule pack, and [`contribution/README.md`](contribution/README.md) for the PR itself.

## Verify

Offline, no broker required:

```bash
python tools/lint_conventions.py contribution/ --summary   # 0 clean, 1 violations, 2 bad rule pack
python tools/gen_rules.py --check                           # 0 in sync, 1 stale
python tools/test_lint_conventions.py                        # 27 tests, ~0.2s

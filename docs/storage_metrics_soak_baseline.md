# Storage Metrics Paper Soak Baseline

Date: `2026-04-03`  
Scope: `storage-metrics` (`TASK-STOR-027`)  
Mode: `paper` (`src/bin/paper_storage_check.rs`)

## Soak Procedure

Command used for soak-run (20 iterations):

```bash
for i in $(seq 1 20); do
  cargo run --quiet --bin paper_storage_check
done
```

## Baseline Summary

- Runs: `20`
- `validation_passed=true`: `20/20`
- `gate_passed=true`: `20/20`
- `summary_gate_passed=true`: `20/20`

Baseline counters were stable for all 20 runs:

| Metric | Baseline |
|---|---:|
| `domain_events_total` | 11 |
| `market_data_events_total` | 2 |
| `signal_events_total` | 1 |
| `risk_events_total` | 4 |
| `execution_events_total` | 3 |
| `trading_cycle_events_total` | 1 |
| `trade_ledger_records_total` | 1 |
| `equity_points_total` | 4 |
| `reports_total` | 1 |
| `dedup_hits_total` | 1 |

Sample single-run output:

```text
paper_storage_metrics.validation_passed=true
paper_storage_metrics.domain_events_total=11
paper_storage_metrics.market_data_events_total=2
paper_storage_metrics.signal_events_total=1
paper_storage_metrics.risk_events_total=4
paper_storage_metrics.execution_events_total=3
paper_storage_metrics.trading_cycle_events_total=1
paper_storage_metrics.trade_ledger_records_total=1
paper_storage_metrics.equity_points_total=4
paper_storage_metrics.reports_total=1
paper_storage_metrics.dedup_hits_total=1
paper_storage_metrics.gate_passed=true
paper_storage_metrics.summary_gate_passed=true
paper_storage_metrics.gate_failed_checks_total=0
```

## Replay Reproducibility Checks

Use these commands to reproduce deterministic replay and gate consistency:

```bash
cargo test storage::tests::storage_recovery_restart_preserves_dedup_and_replay_determinism -- --nocapture
cargo test storage::tests::storage_pipeline_integration_builds_trade_equity_and_summary_artifacts -- --nocapture
cargo test paper::tests::storage_metrics_paper_run_validates_pipeline_and_gate_consistency -- --nocapture
```

Expected: all commands pass and keep baseline counters/gate consistency unchanged.

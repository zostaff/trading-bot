use trading_bot::paper::run_storage_metrics_paper_validation;

fn main() {
    let report = run_storage_metrics_paper_validation(1_000_000);

    println!(
        "paper_storage_metrics.validation_passed={}",
        report.validation_passed
    );
    println!(
        "paper_storage_metrics.domain_events_total={}",
        report.domain_events_total
    );
    println!(
        "paper_storage_metrics.market_data_events_total={}",
        report.market_data_events_total
    );
    println!(
        "paper_storage_metrics.signal_events_total={}",
        report.signal_events_total
    );
    println!(
        "paper_storage_metrics.risk_events_total={}",
        report.risk_events_total
    );
    println!(
        "paper_storage_metrics.execution_events_total={}",
        report.execution_events_total
    );
    println!(
        "paper_storage_metrics.trading_cycle_events_total={}",
        report.trading_cycle_events_total
    );
    println!(
        "paper_storage_metrics.trade_ledger_records_total={}",
        report.trade_ledger_records_total
    );
    println!(
        "paper_storage_metrics.equity_points_total={}",
        report.equity_points_total
    );
    println!(
        "paper_storage_metrics.reports_total={}",
        report.reports_total
    );
    println!(
        "paper_storage_metrics.dedup_hits_total={}",
        report.dedup_hits_total
    );
    println!("paper_storage_metrics.gate_passed={}", report.gate_passed);
    println!(
        "paper_storage_metrics.summary_gate_passed={}",
        report.summary_gate_passed
    );
    println!(
        "paper_storage_metrics.gate_failed_checks_total={}",
        report.gate_failed_checks.len()
    );
    for (idx, check) in report.gate_failed_checks.iter().enumerate() {
        println!(
            "paper_storage_metrics.gate_failed_check.{}={}",
            idx + 1,
            check
        );
    }

    if !report.validation_errors.is_empty() {
        for err in &report.validation_errors {
            println!("error.{}={}", err.code, err.message);
        }
        std::process::exit(1);
    }
}

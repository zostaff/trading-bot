use trading_bot::paper::run_execution_paper_validation;

fn main() {
    let report = run_execution_paper_validation(1_000_000);

    println!(
        "paper_execution.validation_passed={}",
        report.validation_passed
    );
    println!("paper_execution.requests_total={}", report.requests_total);
    println!(
        "paper_execution.terminal_reports_total={}",
        report.terminal_reports_total
    );
    println!("paper_execution.filled_total={}", report.filled_total);
    println!("paper_execution.failed_total={}", report.failed_total);
    println!("paper_execution.expired_total={}", report.expired_total);
    println!(
        "paper_execution.retry_scheduled_total={}",
        report.retry_scheduled_total
    );
    println!(
        "paper_execution.retry_exhausted_total={}",
        report.retry_exhausted_total
    );
    println!(
        "paper_execution.submit_latency_samples={}",
        report.submit_latency_samples
    );
    println!(
        "paper_execution.fill_latency_samples={}",
        report.fill_latency_samples
    );
    println!(
        "paper_execution.slippage_samples={}",
        report.slippage_samples
    );
    println!("paper_execution.alert_failures={}", report.alert_failures);
    println!(
        "paper_execution.audit_write_failures={}",
        report.audit_write_failures
    );

    if !report.validation_errors.is_empty() {
        for err in &report.validation_errors {
            println!("error.{}={}", err.code, err.message);
        }
        std::process::exit(1);
    }
}

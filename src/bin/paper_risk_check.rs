use trading_bot::paper::run_risk_paper_validation;

fn main() {
    match run_risk_paper_validation(1_000_000) {
        Ok(report) => {
            println!("paper_run.validation_passed={}", report.validation_passed);
            println!("paper_run.decisions_total={}", report.decisions_total);
            println!("paper_run.transitions_total={}", report.transitions_total);
            println!("paper_run.alerts_total={}", report.alerts_total);
            println!("paper_run.force_exits_total={}", report.force_exits_total);
            if !report.validation_errors.is_empty() {
                for err in &report.validation_errors {
                    println!("error.{}={}", err.code, err.message);
                }
                std::process::exit(1);
            }
        }
        Err(err) => {
            eprintln!("paper_run.failed={err}");
            std::process::exit(1);
        }
    }
}

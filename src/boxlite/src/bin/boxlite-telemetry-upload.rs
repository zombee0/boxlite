//! Local recording and HTTP transfer run separately from the client.
use std::process::ExitCode;

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let collect = match (args.next(), args.next()) {
        (None, None) => false,
        (Some(flag), None) if flag == "--collect" => true,
        _ => return ExitCode::FAILURE,
    };
    match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .and_then(|rt| {
            rt.block_on(async {
                if collect {
                    boxlite::telemetry::usage::collect().await
                } else {
                    boxlite::telemetry::usage::send().await
                }
            })
        }) {
        Ok(()) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

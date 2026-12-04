use clap::Parser;
use sql_splitter::cmd::{self, Cli};

fn main() -> std::process::ExitCode {
    let cli = Cli::parse();

    match cmd::run(cli) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("{e}");
            std::process::ExitCode::FAILURE
        }
    }
}

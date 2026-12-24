//! Corkboard server: board API plus optional relay, dispatcher, and sweeper.
//!
//! Default mode starts all four, with a single relay. See `corkboard --help`
//! and `docs/runtime.md`.

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match corkboard::parse_cli(&args) {
        Ok(corkboard::CliAction::Help) => {
            print!("{}", corkboard::HELP);
        }
        Ok(corkboard::CliAction::Version) => {
            println!("corkboard {}", corkboard::version());
        }
        Ok(corkboard::CliAction::Run(config)) => {
            if let Err(error) = corkboard::run(config).await {
                eprintln!("corkboard: {error}");
                std::process::exit(1);
            }
        }
        Err(error) => {
            eprintln!("corkboard: {error}");
            eprint!("{}", corkboard::HELP);
            std::process::exit(2);
        }
    }
}

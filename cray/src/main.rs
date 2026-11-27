use anyhow::{Context, Result};
use clap::Parser;
use cray_core::{AppConfig, Cx, Input, Registry, build_chains};

#[derive(Parser)]
struct Args {
    #[arg(long, short)]
    config: String,

    #[arg(long)]
    check: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let args = Args::parse();

    let mut reg = Registry::new();
    cray_layers::register(&mut reg);

    let built = AppConfig::load(&args.config).and_then(|cfg| {
        build_chains(&cfg, &reg)
            .context("build chain")
            .map(|engine| (cfg, engine))
    });

    if args.check {
        return match built {
            Ok((cfg, _)) => {
                let main = cfg
                    .chains
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case("main"));
                match main {
                    Some(m) => {
                        println!(
                            "{}: ok (chain '{}': {} inbound layers, {} outbound layers, {} chains total)",
                            args.config,
                            m.name,
                            m.inbound.as_ref().map_or(0, |c| c.layers.len()),
                            m.outbound.as_ref().map_or(0, |c| c.layers.len()),
                            cfg.chains.len()
                        );
                        Ok(())
                    }
                    None => {
                        eprintln!("{}: no chain named 'main'", args.config);
                        std::process::exit(1);
                    }
                }
            }
            Err(e) => {
                eprintln!("{}: {e:#}", args.config);
                std::process::exit(1);
            }
        };
    }

    built?.1.run(Input::None, &Cx::default()).await
}

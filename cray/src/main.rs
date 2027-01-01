use anyhow::{Context, Result};
use clap::Parser;
use cray_core::{AppConfig, Cx, Input, Registry, build_chains, log::init_logging, log_tag};
use cray_layers::{Docs, register_docs};

pub static GITHUB_URL: &str = "https://github.com/3Radiance/Cray";

#[derive(Parser)]
#[command(version = concat!(env!("CARGO_PKG_VERSION"), " (", env!("CRAY_GIT"), ")"))]
struct Args {
    /// Config to run (or the single config to validate with --check).
    #[arg(long, short)]
    config: Option<String>,

    /// Validate config(s) and exit without running anything.
    /// Accepts configs positionally (`--check <CONFIG>...`) or the
    /// single `-c <CONFIG>`; several configs are each checked in a
    /// child process (resolver globals are process-wide singletons).
    #[arg(long)]
    check: bool,

    /// Config(s) to validate with --check, or to run when `-c` is absent.
    #[arg(value_name = "CONFIG")]
    configs: Vec<String>,

    /// List registered layer names.
    #[arg(long)]
    layers: bool,

    /// Language for `--docs <name>`: "eng" (default) or "ru".
    #[arg(long, value_name = "LANG", default_value = "eng")]
    lang: String,

    #[arg(long)]
    github: bool,

    /// Print the embedded doc for one layer (`--docs <name>`), or list
    /// documented layers with their languages (bare `--docs`).
    #[arg(long, value_name = "LAYER", num_args = 0..=1, default_missing_value = "")]
    docs: Option<String>,
}

fn print_doc(doc: &str) {
    use std::io::IsTerminal;
    if std::io::stdout().is_terminal() {
        termimad::print_text(doc);
    } else {
        print!("{doc}");
    }
}

fn check_one(path: &str, reg: &Registry) -> Result<()> {
    let cfg = AppConfig::load(path)?;
    build_chains(&cfg, reg).context("build chain")?;
    let main = cfg
        .chains
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case("main"));
    match main {
        Some(m) => {
            println!(
                "{}: ok (chain '{}': {} inbound layers, {} outbound layers, {} chains total)",
                path,
                m.name,
                m.inbound.as_ref().map_or(0, |c| c.layers.len()),
                m.outbound.as_ref().map_or(0, |c| c.layers.len()),
                cfg.chains.len()
            );
            Ok(())
        }
        None => Err(anyhow::anyhow!("no chain named 'main'")),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging();

    let args = Args::parse();

    if args.github {
        print!("{}", GITHUB_URL);
        return Ok(());
    }

    if let Some(name) = args.docs {
        let mut docs = Docs::new();
        register_docs(&mut docs);
        if name.is_empty() {
            let buf = docs.names_with_langs();
            for (name, langs) in buf {
                println!("{}: {}", name, langs.join(","));
            }
            return Ok(());
        }
        return match docs.get(name.as_str(), &args.lang.as_str()) {
            Some(doc) => {
                print_doc(doc);
                Ok(())
            }
            None => Err(anyhow::anyhow!(
                "unknown layer '{name}' for lang '{}' (check name in --layers / --docs)",
                args.lang,
            )),
        };
    }

    if args.layers {
        let mut reg = Registry::new();
        cray_layers::register(&mut reg);
        for layer in reg.names() {
            println!("{layer}");
        }
        return Ok(());
    }

    if args.check {
        let targets: Vec<String> = if !args.configs.is_empty() {
            args.configs.clone()
        } else if let Some(c) = &args.config {
            vec![c.clone()]
        } else {
            eprintln!("--check needs a config: pass -c <CONFIG> or --check <CONFIG>...");
            std::process::exit(2);
        };

        if targets.len() > 1 {
            // Fresh process per config: resolver mode/map singletons
            // can only be initialized once, so later configs would
            // fail re-init inside this process for unrelated reasons.
            let exe = std::env::current_exe().unwrap();
            let mut failed = 0;
            for path in &targets {
                let ok = std::process::Command::new(&exe)
                    .args(["-c", path, "--check"])
                    .status()
                    .is_ok_and(|s| s.success());
                if !ok {
                    failed += 1;
                }
            }
            if failed == 0 {
                return Ok(());
            }
            eprintln!("\n{failed} of {} config(s) invalid", targets.len());
            std::process::exit(1);
        }

        let mut reg = Registry::new();
        cray_layers::register(&mut reg);
        return match check_one(&targets[0], &reg) {
            Ok(()) => Ok(()),
            Err(e) => {
                eprintln!("{}: {e:#}", targets[0]);
                std::process::exit(1);
            }
        };
    }

    let config = args
        .config
        .or_else(|| args.configs.first().cloned())
        .unwrap_or_else(|| {
            eprintln!("usage: cray -c <CONFIG> [--check [<CONFIG>...]]");
            std::process::exit(2);
        });

    let mut reg = Registry::new();
    cray_layers::register(&mut reg);

    let (cfg, engine) = AppConfig::load(&config).and_then(|cfg| {
        build_chains(&cfg, &reg)
            .context("build chain")
            .map(|e| (cfg, e))
    })?;

    let tags: Vec<&str> = cfg.chains.iter().filter_map(|c| c.tag.as_deref()).collect();
    log_tag!(
        info,
        "MAIN",
        "starting with {} chain(s), tags: {:?}",
        cfg.chains.len(),
        tags
    );
    let cx = Cx::default();
    tokio::select! {
        r = engine.run(Input::None, &cx) => r,
        _ = tokio::signal::ctrl_c() => {
        log_tag!(info, "MAIN", "shutting down");
        Ok(())
    }
    }
}

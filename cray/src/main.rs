use anyhow::{Context, Result};
use clap::Parser;
use cray_core::{AppConfig, Cx, Input, Registry, build_chains, log::init_logging, log_tag};

pub static GITHUB_URL: &str = "https://github.com/3Radiance/Cray";

#[derive(Parser)]
#[command(version)]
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

    /// List registered layers, or print the embedded doc for one layer
    /// (`--layers <name>`). Empty value (bare `--layers`) lists names.
    #[arg(long, value_name = "LAYER", num_args = 0..=1, default_missing_value = "")]
    layers: Option<String>,

    /// Language for `--layers <name>` docs: "eng" (default) or "ru".f
    #[arg(long, value_name = "LANG", default_value = "eng")]
    lang: String,

    #[arg(long)]
    github: bool,
}

fn render_md(doc: &str) -> String {
    use std::io::IsTerminal;
    if !std::io::stdout().is_terminal() {
        return doc.to_string();
    }
    let mut out = String::with_capacity(doc.len() + 1024);
    let mut in_code = false;
    for line in doc.lines() {
        if line.trim_start().starts_with("```") {
            in_code = !in_code;
            continue;
        }
        if in_code {
            out.push_str(&format!("\x1b[2m{line}\x1b[0m\n"));
            continue;
        }
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') {
            let text = trimmed.trim_start_matches('#').trim();
            out.push_str(&format!("\x1b[1;36m{text}\x1b[0m\n"));
            continue;
        }
        if !trimmed.is_empty()
            && trimmed.chars().all(|c| matches!(c, '|' | '-' | ':' | ' '))
            && trimmed.contains('-')
        {
            continue; // table separator
        }
        if let Some(rest) = trimmed.strip_prefix("> ") {
            out.push_str(&format!("\x1b[90m│\x1b[0m {}\n", inline(rest)));
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix("- ") {
            out.push_str(&format!("• {}\n", inline(rest)));
            continue;
        }
        out.push_str(&inline(line));
        out.push('\n');
    }
    out
}

/// Inline cleanup: `code` in cyan, **bold** bolded, [text](url) -> text.
fn inline(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    let mut bold = false;
    let mut code = false;
    while let Some(c) = chars.next() {
        if c == '*' && chars.peek() == Some(&'*') {
            chars.next();
            bold = !bold;
            out.push_str(if bold { "\x1b[1m" } else { "\x1b[22m" });
        } else if c == '`' {
            code = !code;
            out.push_str(if code { "\x1b[36m" } else { "\x1b[39m" });
        } else if c == '[' {
            // link: emit text, skip (url)
            let mut text = String::new();
            let mut closed = false;
            for c in chars.by_ref() {
                if c == ']' {
                    closed = true;
                    break;
                }
                text.push(c);
            }
            if closed && chars.peek() == Some(&'(') {
                chars.next();
                for c in chars.by_ref() {
                    if c == ')' {
                        break;
                    }
                }
            }
            out.push_str(&text);
        } else {
            out.push(c);
        }
    }
    out.push_str("\x1b[0m");
    out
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

    if let Some(name) = &args.layers {
        let mut reg = Registry::new();
        cray_layers::register(&mut reg);
        if name.is_empty() {
            for layer in reg.names() {
                println!("{layer}");
            }
            return Ok(());
        }
        return match cray_layers::layer_docs(name, &args.lang) {
            Some(doc) => {
                print!("{}", render_md(doc));
                Ok(())
            }
            None => Err(anyhow::anyhow!(
                "unknown layer '{name}' for lang '{}' (known: {})",
                args.lang,
                reg.names().join(", ")
            )),
        };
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
    engine.run(Input::None, &Cx::default()).await
}

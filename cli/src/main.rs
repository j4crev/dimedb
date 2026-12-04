//! `dimedb` CLI: schema `diff`, `plan`, `gen`, `export`, and `feed`.

use std::fs;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum};
use dimedb::disk::ReadOnlyDir;
use dimedb::store;
use dimedb_cli::codegen;
use dimedb_cli::diff;
use dimedb_cli::export;
use dimedb_cli::schema::Schema;

#[derive(Parser)]
#[command(
    name = "dimedb",
    version,
    about = "Schema, plan/diff/gen, feed and export CLI for dimeDB"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum Lang {
    Rust,
    Ts,
    WasmRust,
}

#[derive(Subcommand)]
enum Cmd {
    /// Compare two `dimedb.toml` schemas (or a new schema against a database directory).
    Diff {
        /// New schema file (`dimedb.toml`).
        new: PathBuf,
        /// Previous schema file (mutually exclusive with `--db`).
        #[arg(long)]
        old: Option<PathBuf>,
        /// Database directory whose stored `schema` file is used as the old schema.
        #[arg(long)]
        db: Option<PathBuf>,
        /// Exit with non-zero status if breaking changes are detected.
        #[arg(long)]
        fail_on_breaking: bool,
    },
    /// Generate a Markdown migration/review plan comparing a schema against an old schema or DB.
    Plan {
        /// New schema file (`dimedb.toml`).
        new: PathBuf,
        #[arg(long)]
        old: Option<PathBuf>,
        #[arg(long)]
        db: Option<PathBuf>,
        /// Write plan to a file instead of stdout.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Generate typed Rust or TypeScript bindings and invariant checks from `dimedb.toml`.
    Gen {
        config: PathBuf,
        #[arg(long, value_enum, default_value_t = Lang::Rust)]
        lang: Lang,
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Export a database's committed state to SQLite and/or JSONL using `dimedb.toml`.
    Export {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        sqlite: Option<PathBuf>,
        #[arg(long)]
        jsonl: Option<PathBuf>,
    },
    /// Stream committed change events from a database's logs as JSONL.
    Feed {
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        db: PathBuf,
        #[arg(long, default_value_t = 1)]
        from_seq: u64,
    },
}

fn load_old_schema(
    old: Option<PathBuf>,
    db: Option<PathBuf>,
) -> Result<Schema, Box<dyn std::error::Error>> {
    match (old, db) {
        (Some(p), None) => Ok(Schema::from_file(&p, false)?.0),
        (None, Some(dir_path)) => {
            let dir = ReadOnlyDir::open(&dir_path)?;
            let stored = store::read_schema(&dir)?.ok_or("database has no stored schema file")?;
            let toml = stored
                .schema_toml
                .ok_or("database stored layout hashes but no dimedb.toml text")?;
            Ok(Schema::from_toml(&toml)?)
        }
        _ => Err("specify exactly one of --old <file> or --db <dir>".into()),
    }
}

fn run(cli: Cli) -> Result<bool, Box<dyn std::error::Error>> {
    match cli.cmd {
        Cmd::Diff {
            new,
            old,
            db,
            fail_on_breaking,
        } => {
            let old_schema = load_old_schema(old, db)?;
            let (new_schema, _) = Schema::from_file(&new, false)?;
            let d = diff::diff(&old_schema, &new_schema);
            print!("{}", d.render_plan());
            Ok(fail_on_breaking && d.has_breaking())
        }
        Cmd::Plan { new, old, db, out } => {
            let old_schema = load_old_schema(old, db)?;
            let (new_schema, _) = Schema::from_file(&new, false)?;
            let plan = diff::diff(&old_schema, &new_schema).render_plan();
            if let Some(path) = out {
                fs::write(path, plan)?;
            } else {
                print!("{plan}");
            }
            Ok(false)
        }
        Cmd::Gen { config, lang, out } => {
            let (schema, raw) = Schema::from_file(&config, true)?;
            let code = match lang {
                Lang::Rust => codegen::generate_rust(&schema, &raw),
                Lang::Ts => codegen::generate_typescript(&schema),
                Lang::WasmRust => codegen::generate_wasm_rust(&schema),
            };
            if let Some(path) = out {
                fs::write(path, code)?;
            } else {
                print!("{code}");
            }
            Ok(false)
        }
        Cmd::Export {
            config,
            db,
            sqlite,
            jsonl,
        } => {
            if sqlite.is_none() && jsonl.is_none() {
                return Err("specify at least one of --sqlite <file> or --jsonl <file>".into());
            }
            let (schema, _) = Schema::from_file(&config, false)?;
            if let Some(path) = sqlite {
                let stats = export::export_to_sqlite(&schema, &db, &path)?;
                eprintln!(
                    "exported {} rows across {} tables (seq {}) to {}",
                    stats.rows,
                    stats.tables,
                    stats.last_seq,
                    path.display()
                );
            }
            if let Some(path) = jsonl {
                let stats = export::export_to_jsonl(&schema, &db, &path)?;
                eprintln!(
                    "exported {} rows across {} tables (seq {}) to {}",
                    stats.rows,
                    stats.tables,
                    stats.last_seq,
                    path.display()
                );
            }
            Ok(false)
        }
        Cmd::Feed {
            config,
            db,
            from_seq,
        } => {
            let (schema, _) = Schema::from_file(&config, false)?;
            let stdout = io::stdout();
            let mut lock = stdout.lock();
            export::export_feed_jsonl(&schema, &db, from_seq, &mut lock)?;
            Ok(false)
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
        Ok(true) => ExitCode::from(2),
        Ok(false) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

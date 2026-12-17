use clap::{Args, Parser, Subcommand};
use fairsync_core::{
    CompareMode, EntryKind, EventBus, FairSyncError, FilterRules, GoogleDriveBackend,
    GoogleDriveConfig, LocalBackend, OAuthAppCredentials, ResourcePolicy, Result, SchedulerConfig,
    StateDb, StorageBackend, SyncConfig, SyncEngine, SyncEvent, SyncMetrics, SyncMode, TokenStore,
    authorize_google_drive_desktop, refresh_google_drive_token,
};
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Parser)]
#[command(
    name = "fairsync",
    version,
    about = "High-speed multi-threaded file sync & backup (Local + Google Drive) with adaptive worker scaling"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Mirror source to destination (like `rclone sync` / `rsync -a --delete`)
    Sync(TransferArgs),
    /// Copy new/updated files without deleting destination extras (like `rclone copy` / `rsync -a`)
    Copy(TransferArgs),
    /// Update destination with newer source files only (like `rsync -au`)
    Update(TransferArgs),
    /// Bidirectional sync using SQLite state tracking (like `rclone bisync`)
    Bisync(TransferArgs),
    /// List entries on a local directory or Google Drive target (like `rclone ls`)
    Ls {
        /// Target path or `gdrive:<folder_id>`
        target: String,
        #[arg(long)]
        exclude: Vec<String>,
        #[arg(long)]
        include: Vec<String>,
        #[arg(long)]
        ignore_hidden: bool,
        #[arg(long)]
        json: bool,
    },
    /// Authenticate with a cloud provider (e.g. `fairsync auth gdrive`)
    Auth {
        #[command(subcommand)]
        provider: AuthProvider,
    },
}

#[derive(Debug, Subcommand)]
enum AuthProvider {
    /// Authorize Google Drive via OAuth2 desktop flow
    Gdrive {
        #[arg(long, env = "FAIRSYNC_GDRIVE_CLIENT_ID")]
        client_id: Option<String>,
        #[arg(long, env = "FAIRSYNC_GDRIVE_CLIENT_SECRET")]
        client_secret: Option<String>,
        #[arg(long, default_value = "default")]
        account: String,
    },
}

#[derive(Debug, Args, Clone)]
struct TransferArgs {
    /// Source path or `gdrive:<folder_id>`
    src: String,
    /// Destination path or `gdrive:<folder_id>`
    dst: String,

    /// Perform a trial run with no changes made (rsync/rclone -n)
    #[arg(short = 'n', long)]
    dry_run: bool,

    /// Compare files by SHA-256 content hash (rsync -c / rclone --checksum)
    #[arg(short = 'c', long)]
    checksum: bool,

    /// Compare files by size only
    #[arg(long)]
    size_only: bool,

    /// Delete extraneous files on destination (turns `copy` into `sync`/mirror)
    #[arg(long)]
    delete: bool,

    /// Exclude glob pattern (repeatable)
    #[arg(long)]
    exclude: Vec<String>,

    /// Include glob pattern (repeatable)
    #[arg(long)]
    include: Vec<String>,

    /// Skip hidden files/directories starting with `.`
    #[arg(long)]
    ignore_hidden: bool,

    /// Worker scaling policy: `auto`, `balanced:<max_cpu_pct>`, or `<fixed_count>`
    #[arg(long, default_value = "auto")]
    workers: String,

    /// Path to SQLite state/hash cache database
    #[arg(long)]
    db: Option<PathBuf>,

    /// Pair identifier for bidirectional sync state
    #[arg(long, default_value = "cli-default")]
    pair_id: String,

    /// Verbose output
    #[arg(short = 'v', long)]
    verbose: bool,

    /// Suppress progress output
    #[arg(short = 'q', long)]
    quiet: bool,

    /// Emit final summary as JSON
    #[arg(long)]
    json: bool,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let verbose = match &cli.command {
        Commands::Sync(a) | Commands::Copy(a) | Commands::Update(a) | Commands::Bisync(a) => {
            a.verbose
        }
        _ => false,
    };

    let filter_env = if verbose { "info" } else { "warn" };
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter_env)
        .try_init();

    if let Err(err) = run(cli).await {
        eprintln!("Error: {err}");
        std::process::exit(1);
    }
}

async fn run(cli: Cli) -> Result<()> {
    match cli.command {
        Commands::Sync(args) => run_transfer(SyncMode::Mirror, args).await,
        Commands::Copy(args) => {
            let mode = if args.delete {
                SyncMode::Mirror
            } else {
                SyncMode::Copy
            };
            run_transfer(mode, args).await
        }
        Commands::Update(args) => run_transfer(SyncMode::Update, args).await,
        Commands::Bisync(args) => run_transfer(SyncMode::TwoWay, args).await,
        Commands::Ls {
            target,
            exclude,
            include,
            ignore_hidden,
            json,
        } => {
            let filter = build_filter(&exclude, &include, ignore_hidden)?;
            let backend = resolve_backend(&target, None).await?;
            let cancel = CancellationToken::new();
            let entries = backend.scan(&filter, &cancel, None).await?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&entries).unwrap_or_default()
                );
            } else {
                for e in entries {
                    let kind_tag = match e.kind {
                        EntryKind::Directory => "<DIR>",
                        EntryKind::Symlink => "<LNK>",
                        EntryKind::File => "     ",
                    };
                    println!("{:>12}  {}  {}", e.size, kind_tag, e.rel_path);
                }
            }
            Ok(())
        }
        Commands::Auth { provider } => match provider {
            AuthProvider::Gdrive {
                client_id,
                client_secret,
                account,
            } => {
                let creds = match (client_id, client_secret) {
                    (Some(id), Some(sec)) => {
                        let c = OAuthAppCredentials {
                            client_id: id,
                            client_secret: sec,
                        };
                        let saved_path = c.save_to_config_env()?;
                        println!(
                            "Saved OAuth app credentials to {} (0600).",
                            saved_path.display()
                        );
                        c
                    }
                    _ => OAuthAppCredentials::load_for_gdrive()?.ok_or_else(|| {
                        FairSyncError::Auth(format!(
                            "Missing Google Drive OAuth credentials. Pass --client-id/--client-secret or set them in {}",
                            fairsync_core::backend::auth::config_env_path().display()
                        ))
                    })?,
                };
                authorize_google_drive_desktop(&account, &creds, |url| {
                    println!("Open this URL in your browser to authorize FairSync:\n\n  {url}\n");
                    println!("Waiting for localhost OAuth2 callback...");
                })
                .await?;
                println!("Google Drive authorization saved for account '{account}'.");
                Ok(())
            }
        },
    }
}

async fn run_transfer(mode: SyncMode, args: TransferArgs) -> Result<()> {
    let db_path = args.db.clone().unwrap_or_else(default_db_path);
    let db = StateDb::open(&db_path)?;

    let left = resolve_backend(&args.src, Some(db.clone())).await?;
    let right = resolve_backend(&args.dst, Some(db.clone())).await?;

    let compare = if args.checksum {
        CompareMode::ContentHash
    } else if args.size_only {
        CompareMode::SizeOnly
    } else {
        CompareMode::TimeAndSize
    };

    let policy = parse_worker_policy(&args.workers)?;
    let filter = build_filter(&args.exclude, &args.include, args.ignore_hidden)?;

    let config = SyncConfig {
        pair_id: args.pair_id.clone(),
        mode,
        compare,
        dry_run: args.dry_run,
        ..Default::default()
    };
    let scheduler = SchedulerConfig {
        policy,
        ..Default::default()
    };

    let engine = SyncEngine::new(config, scheduler, filter, Some(db));
    let (events, rx) = EventBus::channel();
    let metrics = SyncMetrics::new();
    let cancel = CancellationToken::new();

    // Handle Ctrl+C gracefully.
    let cancel_sig = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            cancel_sig.cancel();
        }
    });

    if !args.quiet && !args.json {
        println!(
            "Scanning {} <-> {} (mode: {:?}, compare: {:?}, workers: {})...",
            left.name(),
            right.name(),
            mode,
            compare,
            args.workers
        );
    }

    let (_l_entries, _r_entries, plan) = engine.compare(&left, &right, &events, &cancel).await?;

    if !args.quiet && !args.json {
        println!(
            "Plan: {} to copy ({}), {} to delete, {} dirs, {} conflicts, {} unchanged",
            plan.copy_to_right_count + plan.copy_to_left_count,
            format_bytes(plan.total_bytes_to_transfer),
            plan.delete_right_count + plan.delete_left_count,
            plan.dir_create_count,
            plan.conflict_count,
            plan.unchanged_count
        );
        if args.dry_run {
            for op in plan.actionable_ops().take(50) {
                println!("  [DRY-RUN] {:?}: {}", op.action, op.rel_path);
            }
        }
    }

    // Spawn live progress printer while executing.
    let show_progress = !args.quiet && !args.json && !args.dry_run;
    let metrics_ui = Arc::clone(&metrics);
    let cancel_ui = cancel.clone();
    let ui_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                _ = cancel_ui.cancelled() => break,
                _ = interval.tick() => {}
            }
            while let Ok(ev) = rx.try_recv() {
                if let SyncEvent::ItemError { rel_path, error } = ev
                    && show_progress {
                        eprintln!("\n[ERROR] {rel_path}: {error}");
                    }
            }
            if show_progress {
                let s = metrics_ui.snapshot();
                let pct = if s.total_bytes_planned > 0 {
                    (s.bytes_transferred as f64 / s.total_bytes_planned as f64) * 100.0
                } else {
                    100.0
                };
                print!(
                    "\r[{:>5.1}%] {}/{} files | {} / {} | {}/s | workers: {}/{} | CPU: {:.0}%   ",
                    pct.min(100.0),
                    s.files_completed,
                    s.total_files_planned,
                    format_bytes(s.bytes_transferred),
                    format_bytes(s.total_bytes_planned),
                    format_bytes(s.throughput_bps),
                    s.active_workers,
                    s.target_workers,
                    s.cpu_usage_pct
                );
                let _ = std::io::stdout().flush();
            }
        }
    });

    let snapshot = engine
        .execute(left, right, &plan, metrics, events, cancel.clone())
        .await?;
    cancel.cancel();
    let _ = ui_handle.await;

    if args.json {
        println!(
            "{}",
            serde_json::to_string_pretty(&snapshot).unwrap_or_default()
        );
    } else if !args.quiet {
        println!(
            "\nDone: {} files transferred ({}), {} failed.",
            snapshot.files_completed,
            format_bytes(snapshot.bytes_transferred),
            snapshot.files_failed
        );
    }

    Ok(())
}

fn build_filter(exclude: &[String], include: &[String], ignore_hidden: bool) -> Result<FilterRules> {
    let mut ex: Vec<&str> = vec!["*.fairsync_tmp", "*.ffs_tmp"];
    ex.extend(exclude.iter().map(String::as_str));
    let inc: Vec<&str> = include.iter().map(String::as_str).collect();
    FilterRules::new(&ex, &inc, ignore_hidden)
}

pub fn parse_worker_policy(spec: &str) -> Result<ResourcePolicy> {
    let s = spec.trim().to_ascii_lowercase();
    if s == "auto" {
        return Ok(ResourcePolicy::AutoMax);
    }
    if let Some(pct_str) = s.strip_prefix("balanced:") {
        let pct: f32 = pct_str.parse().map_err(|_| {
            FairSyncError::InvalidConfig(format!("Invalid balanced CPU percentage: {spec}"))
        })?;
        return Ok(ResourcePolicy::Balanced {
            max_cpu_pct: pct.clamp(10.0, 99.0),
        });
    }
    if let Ok(n) = s.parse::<usize>() {
        if n == 0 {
            return Err(FairSyncError::InvalidConfig(
                "Worker count must be >= 1".into(),
            ));
        }
        return Ok(ResourcePolicy::Fixed(n));
    }
    Err(FairSyncError::InvalidConfig(format!(
        "Invalid --workers value '{spec}'. Expected 'auto', 'balanced:<pct>', or a positive integer."
    )))
}

async fn resolve_backend(target: &str, db: Option<StateDb>) -> Result<Arc<dyn StorageBackend>> {
    if let Some(rest) = target.strip_prefix("gdrive:") {
        let (account_id, root_folder_id) = match rest.split_once('@') {
            Some((acc, folder)) => (acc.to_string(), folder.to_string()),
            None => (
                "default".to_string(),
                if rest.is_empty() {
                    "root".to_string()
                } else {
                    rest.to_string()
                },
            ),
        };

        let access_token = if let Ok(env_tok) = std::env::var("FAIRSYNC_GDRIVE_ACCESS_TOKEN") {
            env_tok
        } else {
            let mut stored = TokenStore::load(&account_id)?.ok_or_else(|| {
                FairSyncError::Auth(format!(
                    "No Google Drive token found for account '{account_id}'. Run `fairsync auth gdrive` first."
                ))
            })?;
            if stored.is_expired()
                && let Some(creds) = OAuthAppCredentials::load_for_gdrive()?
            {
                stored = refresh_google_drive_token(&account_id, &creds, &stored).await?;
            }
            stored.access_token
        };

        let backend = GoogleDriveBackend::new(
            GoogleDriveConfig {
                account_id,
                root_folder_id,
                access_token,
                ignore_google_workspace_docs: true,
            },
            db,
        )?;
        return Ok(Arc::new(backend));
    }

    let backend = LocalBackend::new(PathBuf::from(target), db)?;
    Ok(Arc::new(backend))
}

fn default_db_path() -> PathBuf {
    let base = std::env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".local/share")))
        .unwrap_or_else(std::env::temp_dir);
    base.join("fairsync").join("state.db")
}

fn format_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut val = bytes as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.1} {}", UNITS[idx])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_worker_policies() {
        assert_eq!(parse_worker_policy("auto").unwrap(), ResourcePolicy::AutoMax);
        assert_eq!(
            parse_worker_policy("balanced:75").unwrap(),
            ResourcePolicy::Balanced { max_cpu_pct: 75.0 }
        );
        assert_eq!(parse_worker_policy("8").unwrap(), ResourcePolicy::Fixed(8));
        assert!(parse_worker_policy("0").is_err());
        assert!(parse_worker_policy("invalid").is_err());
    }

    #[test]
    fn cli_parses_rclone_and_rsync_styles() {
        let c1 = Cli::try_parse_from([
            "fairsync",
            "sync",
            "/tmp/a",
            "/tmp/b",
            "--dry-run",
            "--checksum",
            "--workers",
            "balanced:80",
        ])
        .unwrap();
        assert!(matches!(c1.command, Commands::Sync(_)));

        let c2 = Cli::try_parse_from([
            "fairsync",
            "copy",
            "/tmp/a",
            "gdrive:root",
            "--exclude",
            "*.log",
        ])
        .unwrap();
        assert!(matches!(c2.command, Commands::Copy(_)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cli_sync_end_to_end() {
        let src = tempfile::TempDir::new().unwrap();
        let dst = tempfile::TempDir::new().unwrap();
        let db_dir = tempfile::TempDir::new().unwrap();

        std::fs::write(src.path().join("alpha.txt"), b"hello cli").unwrap();
        std::fs::write(dst.path().join("extra.txt"), b"remove").unwrap();

        let args = TransferArgs {
            src: src.path().display().to_string(),
            dst: dst.path().display().to_string(),
            dry_run: false,
            checksum: false,
            size_only: false,
            delete: false,
            exclude: vec![],
            include: vec![],
            ignore_hidden: false,
            workers: "auto".to_string(),
            db: Some(db_dir.path().join("state.db")),
            pair_id: "cli-test".to_string(),
            verbose: false,
            quiet: true,
            json: false,
        };

        run_transfer(SyncMode::Mirror, args).await.unwrap();
        assert_eq!(
            std::fs::read(dst.path().join("alpha.txt")).unwrap(),
            b"hello cli"
        );
        assert!(!dst.path().join("extra.txt").exists());
    }
}

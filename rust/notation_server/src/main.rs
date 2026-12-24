#![forbid(unsafe_code)]

//! The `notation-server` command: `serve` and the admin commands.

use std::io::Read;
use std::net::SocketAddr;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use notation_server::app::{AppState, router};
use notation_server::auth::{AuthKey, Mode};
use notation_server::config::Config;
use notation_server::worker::ServerSecret;
use notation_server::{admin, db, fsstore};

#[derive(Parser)]
#[command(name = "notation-server", version, about = "Notation Server")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs the server (migrations are applied at start).
    Serve,
    /// Admin accounts.
    Admin {
        #[command(subcommand)]
        command: AdminCommand,
    },
    /// Invites for registration.
    Invite {
        #[command(subcommand)]
        command: InviteCommand,
    },
    /// Users.
    User {
        #[command(subcommand)]
        command: UserCommand,
    },
    /// Says what to back up.
    Backup,
    /// Exits 0 when the server on this machine answers /api/health (for container health checks).
    Healthcheck,
    /// Starts the host worker once and checks that it can reach only its account's files.
    CheckWorker,
}

#[derive(Subcommand)]
enum AdminCommand {
    /// Makes the first admin. Without --auth-key-stdin this prints a one-time invite that only
    /// <username> can use and that makes an admin account: register with it from the app. With
    /// --auth-key-stdin the account is made now from an auth key (43 characters, URL-safe base64
    /// of the 32-byte key) read from standard input.
    Create {
        username: String,
        #[arg(long)]
        auth_key_stdin: bool,
        #[arg(long, default_value = "blind")]
        mode: String,
        #[arg(long, default_value = "7d")]
        expires: String,
    },
}

#[derive(Subcommand)]
enum InviteCommand {
    /// Prints a one-time invite token.
    Create {
        #[arg(long, default_value = "7d")]
        expires: String,
    },
}

#[derive(Subcommand)]
enum UserCommand {
    /// Lists accounts with usage.
    List,
    /// Sets a quota (bytes, or 500M, 5G, 1T).
    SetQuota { username: String, quota: String },
    /// Disables an account (--enable turns it back on).
    Disable {
        username: String,
        #[arg(long)]
        enable: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "notation_server=info".into()),
        )
        .with_writer(std::io::stderr)
        .init();
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}

type AnyError = Box<dyn std::error::Error>;

/// Starts the host worker once, confined as for a room, and says how that went.
async fn check_worker() -> Result<(), AnyError> {
    use notation_server::worker::{
        ProcessLauncher, SavedFn, SavedOutcome, WorkerConfig, Workers, sandbox,
    };
    let bin = std::env::var_os("HOST_WORKER_BIN")
        .filter(|v| !v.is_empty())
        .ok_or("HOST_WORKER_BIN is not set")?;
    let data = std::env::var_os("DATA_DIR").unwrap_or_else(|| "data".into());
    let launcher = ProcessLauncher {
        bin: bin.into(),
        root: std::path::PathBuf::from(data).join("store"),
        max_rooms: 1,
        require_sandbox: false,
    };
    let saved: SavedFn = std::sync::Arc::new(|_| Box::pin(async { SavedOutcome::Refused }));
    let launcher = std::sync::Arc::new(launcher);
    let workers = Workers::new(WorkerConfig::default(), Some(launcher), saved);
    workers.warm_up().await;
    let status = workers.status();
    let version = status
        .worker_version
        .ok_or("the host worker did not start")?;
    if !status.usable {
        return Err("the host worker does not fit this server version".into());
    }
    println!("The host worker starts (version {version}).");
    if status.confined == Some(true) && sandbox::works_here().await? {
        println!("The kernel holds each worker to the files of its account.");
        Ok(())
    } else {
        Err(
            "the kernel does not confine host workers here (Landlock is missing or not allowed)"
                .into(),
        )
    }
}

async fn run(cli: Cli) -> Result<(), AnyError> {
    if matches!(cli.command, Command::CheckWorker) {
        return check_worker().await;
    }
    if matches!(cli.command, Command::Healthcheck) {
        let bind = std::env::var("BIND").unwrap_or_else(|_| "127.0.0.1:8080".into());
        let outcome = notation_server::healthcheck::probe(&bind).await;
        return outcome.map_err(Into::into);
    }
    let cfg = Config::from_env()?;
    if matches!(cli.command, Command::Backup) {
        println!("Back up both of these together:");
        println!("  1. the database: pg_dump --format=custom \"$DATABASE_URL\" > notation.dump");
        println!("  2. the files:    {}", cfg.data_dir.display());
        println!(
            "Restore the database with pg_restore, put the data directory back, then start the server."
        );
        return Ok(());
    }
    let pool = db::connect(&cfg.database_url, None).await?;
    db::migrate(&pool).await?;
    match cli.command {
        Command::Serve => serve(pool, cfg).await,
        Command::Backup | Command::Healthcheck | Command::CheckWorker => Ok(()),
        Command::Admin {
            command:
                AdminCommand::Create {
                    username,
                    auth_key_stdin,
                    mode,
                    expires,
                },
        } => {
            let name = notation_server::auth::normalise_username(&username)
                .ok_or("the username must be 3 to 32 characters of a-z 0-9 . _ -")?;
            if auth_key_stdin {
                let mode = Mode::parse(&mode).ok_or("mode is blind or transparent")?;
                let mut text = String::new();
                std::io::stdin().read_to_string(&mut text)?;
                let key =
                    AuthKey::parse(&text).ok_or("the auth key is not 32 bytes of base64url")?;
                let quota = notation_server::settings::load(&pool, &cfg)
                    .await?
                    .default_quota_bytes;
                admin::create_admin_with_key(&pool, &name, &key, mode, quota).await?;
                println!("Admin account {name} created.");
            } else {
                let ttl =
                    admin::parse_duration(&expires).ok_or("bad --expires (use 90m, 12h, 7d)")?;
                let token = admin::create_invite(&pool, ttl, true, Some(&name)).await?;
                println!("Admin invite for {name} (works once, expires in {expires}):");
                println!("{}", token.expose());
            }
            Ok(())
        }
        Command::Invite {
            command: InviteCommand::Create { expires },
        } => {
            let ttl = admin::parse_duration(&expires).ok_or("bad --expires (use 90m, 12h, 7d)")?;
            let token = admin::create_invite(&pool, ttl, false, None).await?;
            println!("{}", token.expose());
            Ok(())
        }
        Command::User {
            command: UserCommand::List,
        } => {
            for u in admin::list_users(&pool).await? {
                println!(
                    "{}\t{}\t{}{}\t{} / {} bytes\t{} devices",
                    u.username,
                    u.mode,
                    if u.is_admin { "admin" } else { "user" },
                    if u.disabled { " (disabled)" } else { "" },
                    u.used_bytes,
                    u.quota_bytes,
                    u.device_count,
                );
            }
            Ok(())
        }
        Command::User {
            command: UserCommand::SetQuota { username, quota },
        } => {
            let bytes = admin::parse_size(&quota).ok_or("bad quota (use 500M, 5G)")?;
            if admin::set_quota(&pool, &username, bytes).await? {
                println!("Quota of {username} is now {bytes} bytes.");
                Ok(())
            } else {
                Err("no such user".into())
            }
        }
        Command::User {
            command: UserCommand::Disable { username, enable },
        } => {
            if admin::set_disabled(&pool, &username, !enable).await? {
                println!(
                    "{username} is now {}.",
                    if enable { "enabled" } else { "disabled" }
                );
                Ok(())
            } else {
                Err("no such user".into())
            }
        }
    }
}

async fn serve(pool: sqlx::PgPool, cfg: Config) -> Result<(), AnyError> {
    tokio::fs::create_dir_all(cfg.store_dir()).await?;
    fsstore::clean_tmp(&cfg.tmp_dir()).await;
    let bind = cfg.bind.clone();
    let secret = ServerSecret::load_or_create(&cfg.data_dir).await?;
    let eager = cfg.host_worker_eager;
    let state = AppState::new(pool, cfg).with_server_secret(secret);
    state.load_settings().await?;
    let workers = std::sync::Arc::clone(&state.workers);
    if eager {
        workers.warm_up().await;
    }
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    tracing::info!(address = %bind, "listening");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await?;
    workers.shutdown().await;
    tracing::info!("stopped");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
}

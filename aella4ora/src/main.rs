use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use fslock::LockFile;
use std::{
    env, fs::{self, OpenOptions}, io::BufWriter, path::{self, Path, PathBuf}, process::exit,
};
use std::io::Write;
use crate::orad::param::init_global_sysvars;

mod error;
mod guard;
mod orad;
mod ps;
mod slog;
mod dbms;
// mod scn;
// mod query;

// Windows service support, see winsvc.rs. On every other platform the
// subcommand still exists but reports that it is not available.
#[cfg(windows)]
mod winsvc;

#[cfg(not(windows))]
mod winsvc {
    use super::ServiceAction;

    pub fn handle(_action: ServiceAction) -> anyhow::Result<()> {
        anyhow::bail!("The 'service' subcommand is only available on Windows.")
    }
}

pub const ABNORMAL_EXIT_CODE: i32 = 127;

#[cfg(debug_assertions)]
pub const BUILD_MODE: &str = "debug";

#[cfg(not(debug_assertions))]
pub const BUILD_MODE: &str = "release";

pub static DEFAULT_PID_FILE: &str = concat!(env!("CARGO_PKG_NAME"), ".pid");

// 命令行
// https://docs.rs/clap/latest/clap/_derive/index.html
#[derive(Parser, Clone, Debug)]
#[command(about, long_about = None)]
pub struct AellaCommand {
    #[command(subcommand)]
    command: AellaSubCommand,
}

#[derive(Subcommand, Clone, Debug)]
enum AellaSubCommand {
    /// Starts the Aella Server.
    Launch {
        /// Aella server variables from the given file
        #[arg(
            short = 'c',
            long,
            env = "AELLA_CONFIG_FILE",
            default_value = "aella4ora.toml",
            value_name = "FILE"
        )]
        config_file: Option<PathBuf>,

        /// The log4rs is a highly configurable logging framework modeled.
        /// Configuration via a toml file
        #[arg(short = 'l', long, env = "AELLA_LOG4RS_FILE", default_value = "log4rs.toml", value_name = "FILE")]
        log4rs_file: Option<PathBuf>,

        /// Pid file used by systemctl
        #[arg(
            short = 'P',
            long,
            env = "AELLA_PID_FILE",
            default_value = DEFAULT_PID_FILE,
            value_name = "FILE"
        )]
        pid_file: Option<PathBuf>,
    },

    /*
    /// Initialize the Aella Server.
    Init {
        //
    }, */
    /// Output version information and exit.
    Version,

    /// Output Aella Server Status.
    Status {
        /// Aella server variables from the given file
        #[arg(
            short = 'c',
            long,
            env = "AELLA_CONFIG_FILE",
            default_value = "aella4ora.toml",
            value_name = "FILE"
        )]
        config_file: Option<PathBuf>,

        /// Pid file used by systemctl
        #[arg(
            short = 'P',
            long,
            env = "AELLA_PID_FILE",
            default_value = DEFAULT_PID_FILE,
            value_name = "FILE"
        )]
        pid_file: Option<PathBuf>,
    },

    /// Install and control the Aella Server as a native Windows service.
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
}

#[derive(Subcommand, Clone, Debug)]
pub enum ServiceAction {
    /// Register the service, run it from an elevated shell.
    Install {
        /// Windows service name
        #[arg(long, default_value = "aella", value_name = "NAME")]
        name: String,

        /// Name shown in the service list
        #[arg(long, default_value = "Aella Server", value_name = "TEXT")]
        display_name: String,

        /// auto, manual or disabled
        #[arg(long, default_value = "auto", value_name = "KIND")]
        start_type: String,

        #[command(flatten)]
        files: ServiceFiles,
    },

    /// Remove the service.
    Uninstall {
        #[arg(long, default_value = "aella", value_name = "NAME")]
        name: String,
    },

    /// Start the service.
    Start {
        #[arg(long, default_value = "aella", value_name = "NAME")]
        name: String,
    },

    /// Stop the service.
    Stop {
        #[arg(long, default_value = "aella", value_name = "NAME")]
        name: String,
    },

    /// Print the service state.
    Status {
        #[arg(long, default_value = "aella", value_name = "NAME")]
        name: String,
    },

    /// Run the server as a service. This is started by the service control
    /// manager, not by a user.
    #[command(hide = true)]
    Run {
        #[arg(long, default_value = "aella", value_name = "NAME")]
        name: String,

        #[command(flatten)]
        files: ServiceFiles,
    },
}

#[derive(Args, Clone, Debug)]
pub struct ServiceFiles {
    /// Aella server variables from the given file
    #[arg(
        short = 'c',
        long,
        env = "AELLA_CONFIG_FILE",
        default_value = "aella4ora.toml",
        value_name = "FILE"
    )]
    config_file: Option<PathBuf>,

    /// The log4rs is a highly configurable logging framework modeled.
    /// Configuration via a toml file
    #[arg(short = 'l', long, env = "AELLA_LOG4RS_FILE", default_value = "log4rs.toml", value_name = "FILE")]
    log4rs_file: Option<PathBuf>,

    /// Pid file used by systemctl
    #[arg(
        short = 'P',
        long,
        env = "AELLA_PID_FILE",
        default_value = DEFAULT_PID_FILE,
        value_name = "FILE"
    )]
    pid_file: Option<PathBuf>,
}

fn get_enabled_features() -> Vec<&'static str> {
    let mut features = Vec::new();

    if cfg!(feature = "ogr") {
        features.push("ogr");
    }

    if features.is_empty() {
        features.push("default");
    }

    features
}

pub fn init_mdc() {
    if let Some(hostname) = env::var_os("AELLA_HOSTNAME") {
        log_mdc::insert("HOST", hostname.to_str().unwrap_or_default().to_string());
    }
}

// https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol
#[tokio::main]
async fn main() -> Result<()> {
    // aella version
    // aella daemon
    // aella init
    // aella
    let ac = AellaCommand::parse();
    match ac.command {
        AellaSubCommand::Launch {
            config_file,
            log4rs_file,
            pid_file,
        } => {

            // aella.rt.log
            // arg print
            {
                let basedir = env::var("basedir").unwrap_or(String::from("./"));
                let rt_log_path = Path::new(&basedir).join("logs");
                if !rt_log_path.exists() {
                    fs::create_dir_all(&rt_log_path)?;
                }
                let f = OpenOptions::new().create(true).truncate(true).write(true).open(rt_log_path.join("aella.rt.log"))?;
                let mut w = BufWriter::new(f);
                let mut i = 0;
                writeln!(w, "Arguments>")?;
                writeln!(w, "arg[{}] = {}={:?}", i, "config_file", config_file.as_deref().unwrap_or(Path::new("")))?;
                i += 1;
                writeln!(w, "arg[{}] = {}={:?}", i, "log4rs_file", log4rs_file.as_deref().unwrap_or(Path::new("")))?;
                i += 1;
                writeln!(w, "arg[{}] = {}={:?}", i, "pid_file", pid_file.as_deref().unwrap_or(Path::new("")))?;
                // env print
                let mut i = 0;
                writeln!(w, "\nEnvironments>")?;
                for (key, value) in env::vars() {
                    if key == "_" {
                        writeln!(w, "env[{}] = {}={}", i, key, env::current_exe()?.display())?;
                    } else {
                        writeln!(w, "env[{}] = {}={}", i, key, value)?;
                    }
                    i += 1;
                }

                let (git_commit_short_version, _) = env!("GIT_COMMIT").split_at(8);
                writeln!(w, "\n{}>", env!("CARGO_PKG_DESCRIPTION"))?;
                writeln!(w, 
                    "Version:         \t{} oracle {}",
                    env!("CARGO_PKG_VERSION"),
                    oracle_common::version()
                )?;
                writeln!(w, "Rustc version:   \t{}", env!("RUSTC_VERSION"))?;
                writeln!(w, "Cargo version:   \t{}", env!("CARGO_VERSION"))?;
                writeln!(w, "Git commit:      \t{}", git_commit_short_version)?;
                writeln!(w, "Built:           \t{}, {}", BUILD_MODE, env!("BUILD_TIME"))?;
                writeln!(w, "OS/Arch:         \t{}/{}", env::consts::OS, env::consts::ARCH)?;
                writeln!(w, "OS product name: \t{}", env!("OS_PRODUCT_NAME"))?;
                writeln!(w, "Features:        \t{}", get_enabled_features().join(","))?;
            }

            if let Some(log4rs_file) = log4rs_file {
                if log4rs_file.exists() {
                    init_mdc();

                    let _ = log4rs::init_file(&log4rs_file, Default::default())?;

                    log::info!("Using log4rs file {:?}", path::absolute(&log4rs_file)?.display());
                } else {
                    println!(
                        "ALA-00006: The log4rs file {} is not exists",
                        path::absolute(&log4rs_file)?.display()
                    );
                    exit(1);
                }
            } else {
                println!("ALA-00005: The log4rs file is not set");
                exit(1);
            }
            // log::info!("basedir: {:?}", env::var("basedir"));

            if pid_file.is_none() {
                log::error!("ALA-00004: Pid file is not set");
                exit(1);
            }

            let port;
            if let Some(config_file) = config_file {
                if config_file.exists() {
                    log::info!("Using config file {:?}", path::absolute(&config_file)?.display());
                    use crate::orad::param::{init_global_sysvars, sysvars};
                    init_global_sysvars(config_file)?;
                    port = sysvars().port();
                } else {
                    log::error!(
                        "ALA-00003: The config file {} is not exists",
                        path::absolute(&config_file)?.display()
                    );
                    exit(1);
                }
            } else {
                log::error!("ALA-00002: The config file is not set");
                exit(1);
            }

            let pid = pid_file.unwrap_or(Path::new(DEFAULT_PID_FILE).to_path_buf());
            let mut pid_lock = LockFile::open(&pid)?;
            if !pid_lock.try_lock_with_pid()? {
                // 锁文件失败
                let pid = fs::read_to_string(&pid)?;
                log::error!(
                    "ALA-00001: {} is already running. [pid {}, exit code {}]\nBye.",
                    env!("CARGO_PKG_DESCRIPTION"),
                    pid.trim_end_matches("\n"),
                    1
                );
                exit(1);
            }

            match orad::init_server(port).await {
                Ok(()) => {
                    pid_lock.unlock()?;
                    exit(0);
                }
                Err(e) => {
                    log::error!("{} startup failed, {e}", env!("CARGO_PKG_DESCRIPTION"));
                    pid_lock.unlock()?;
                    exit(1);
                }
            }
        }
        // AellaSubCommand::Init { .. } => {}
        AellaSubCommand::Version => {
            // https://doc.rust-lang.org/cargo/reference/environment-variables.html

            // name version
            //  Rustc version:
            //  Cargo version:
            //  Git commit:
            //  Built:
            //  OS/Arch:
            //  Features:

            let (git_commit_short_version, _) = env!("GIT_COMMIT").split_at(8);
            println!("{}:", env!("CARGO_PKG_DESCRIPTION"));
            println!(" Version:         \t{} oracle", env!("CARGO_PKG_VERSION"));
            println!(" Rustc version:   \t{}", env!("RUSTC_VERSION"));
            println!(" Cargo version:   \t{}", env!("CARGO_VERSION"));
            println!(" Git commit:      \t{}", git_commit_short_version);
            println!(" Built:           \t{}, {}", BUILD_MODE, env!("BUILD_TIME"));
            println!(" OS/Arch:         \t{}/{}", env::consts::OS, env::consts::ARCH);
            println!(" OS product name: \t{}", env!("OS_PRODUCT_NAME"));
            println!(" Features:        \t{}", get_enabled_features().join(","));

            #[cfg(feature = "ogr")]
            {
                use ogrcc::grapi::version::{OGR_GIT_SHORT_VERSION, OGR_GIT_SHORT_VERSION_DATE};

                println!("  ogr:");
                println!("   Git commit:      \t{}", OGR_GIT_SHORT_VERSION);
                println!("   Git commit date: \t{}", OGR_GIT_SHORT_VERSION_DATE);
            }

            exit(0);
        }
        AellaSubCommand::Status { config_file, pid_file } => {
            if let Some(config_file) = config_file {
                if config_file.exists() {
                    init_global_sysvars(config_file)?;
                } else {
                    eprintln!("The config file {} is not exists", path::absolute(config_file)?.display());
                    exit(1);
                }
            } else {
                eprintln!("The config file is not set");
                exit(1);
            }

            let pid_file = match pid_file {
                Some(pid_file) => pid_file,
                None => {
                    eprintln!("Pid file is not set");
                    exit(1);
                }
            };

            if !pid_file.exists() {
                // 文件不存在，不运行
                eprintln!("{} is not running", env!("CARGO_PKG_DESCRIPTION"));
                exit(ABNORMAL_EXIT_CODE);
            }

            // 文件存在
            // 判断进程是否存在
            // let mut i_pid = None;
            let pid_exists: bool = match fs::read_to_string(&pid_file) {
                Ok(cont) => {
                    if let Ok(pid) = cont.trim_end_matches("\n").parse::<usize>() {
                        ps::pid_exists(pid)
                    } else {
                        false
                    }
                }
                Err(_e) => false,
            };

            if !pid_exists {
                eprintln!("{} is not running", env!("CARGO_PKG_DESCRIPTION"));
                exit(ABNORMAL_EXIT_CODE);
            }

            println!("{} is running", env!("CARGO_PKG_DESCRIPTION"));
        }
        AellaSubCommand::Service { action } => {
            winsvc::handle(action)?;
        }
    }

    Ok(())
}

use crate::{
    auth::handshake::server_capabilities,
    obj::{get_user, save_users},
    variable::{init_global_sysvars, sysvars},
};
use anyhow::Result;
use clap::{Parser, Subcommand};
use fslock::LockFile;
use std::io::BufReader;
use std::{env, fs, path::PathBuf, process::exit};

use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio_rustls::rustls::ServerConfig;

mod auth;
mod codec;
mod com;
mod consts;
mod dump;
mod global_locks;
#[allow(unused)]
mod io;
mod mysqld;
mod obj;
mod packets;
mod process;
mod ps;
mod rpl;
mod variable;
// mod errors;

pub const ABNORMAL_EXIT_CODE: i32 = 127;

#[cfg(debug_assertions)]
pub const BUILD_MODE: &str = "debug";

#[cfg(not(debug_assertions))]
pub const BUILD_MODE: &str = "release";

pub fn get_default_der() -> CertificateDer<'static> {
    let pem = include_bytes!("../ssl/server-cert.pem");
    CertificateDer::from_pem_slice(pem).unwrap()
}

pub fn get_default_key() -> PrivateKeyDer<'static> {
    let pem = include_bytes!("../ssl/server-key.pem");
    PrivateKeyDer::from_pem_slice(pem).unwrap()
}

// 获取公钥文件内容
pub fn get_sys_der() -> CertificateDer<'static> {
    let sysvars = sysvars();
    match std::fs::File::open(sysvars.ssl_cert()) {
        Ok(f) => CertificateDer::from_pem_reader(&mut BufReader::new(f)).unwrap(),
        Err(e) => {
            if !sysvars.skip_ssl() {
                log::error!(
                    "SSL Cert file {} {}, using build-in ssl cert.",
                    sysvars.ssl_cert(),
                    e
                );
            }
            get_default_der()
        }
    }
}

// 加载服务器证书和私钥（用于TLS握手）
pub fn load_tls_config() -> std::io::Result<ServerConfig> {
    // 解析证书和私钥
    let sysvars = sysvars();
    let der = get_sys_der();
    let key = match std::fs::File::open(sysvars.ssl_key()) {
        Ok(f) => PrivateKeyDer::from_pem_reader(&mut BufReader::new(f)).unwrap(),
        Err(e) => {
            if !sysvars.skip_ssl() {
                log::error!(
                    "SSL Key file {} {}, using build-in ssl key.",
                    sysvars.ssl_key(),
                    e
                );
            }
            get_default_key()
        }
    };

    // 配置TLS服务器
    let config = ServerConfig::builder()
        .with_no_client_auth() // 单向认证（仅服务器验证客户端可选）
        .with_single_cert(vec![der], key)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidInput, e))?;

    Ok(config)
}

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
    Daemon {
        /// Aella server variables from the given file
        #[arg(
            short = 'c',
            long,
            env = "AELLA_CONFIG_FILE",
            default_value = "aella.toml",
            value_name = "FILE"
        )]
        config_file: Option<PathBuf>,

        /// The log4rs is a highly configurable logging framework modeled.
        /// Configuration via a toml file
        #[arg(
            short = 'l',
            long,
            env = "AELLA_LOG4RS_FILE",
            default_value = "log4rs.toml",
            value_name = "FILE"
        )]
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
            default_value = "aella.toml",
            value_name = "FILE"
        )]
        config_file: Option<PathBuf>,

        /// Pid file used by systemctl
        #[arg(
            short = 'P',
            long,
            env = "AELLA_PID_FILE",
            default_value = "aella.pid",
            value_name = "FILE"
        )]
        pid_file: Option<PathBuf>,
    },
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

// https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol
#[tokio::main]
async fn main() -> Result<()> {
    // aella version
    // aella daemon
    // aella init
    // aella
    let ac = AellaCommand::parse();
    match ac.command {
        AellaSubCommand::Daemon {
            config_file: _config_file,
            log4rs_file,
            pid_file,
        } => {
            if let Some(log4rs_file) = log4rs_file {
                if log4rs_file.exists() {
                    let _ = log4rs::init_file(log4rs_file, Default::default())?;
                } else {
                    log::error!("The log4rs file {} is not exists", log4rs_file.display());
                    exit(ABNORMAL_EXIT_CODE);
                }
            } else {
                log::error!("The log4rs file is not set");
                exit(ABNORMAL_EXIT_CODE);
            }
            // log::info!("basedir: {:?}", env::var("basedir"));

            if let Some(config_file) = _config_file {
                if config_file.exists() {
                    init_global_sysvars(config_file)?;
                } else {
                    log::error!("The config file {} is not exists", config_file.display());
                    exit(ABNORMAL_EXIT_CODE);
                }
            } else {
                log::error!("The config file is not set");
                exit(ABNORMAL_EXIT_CODE);
            }

            if pid_file.is_none() {
                log::error!("Pid file is not set");
                exit(ABNORMAL_EXIT_CODE);
            }

            let port = sysvars().port();
            log::debug!("server_capabilities: {:?}", server_capabilities());

            // 初始化mysql的数据库
            // mysql.user 用户登录
            let user = get_user("root".to_owned());
            save_users(vec![user.unwrap()]);

            let mut pid_lock = LockFile::open(&pid_file.clone().unwrap()).unwrap();
            if !pid_lock.try_lock_with_pid()? {
                // 锁文件失败
                let pid = fs::read_to_string(&pid_file.unwrap())?;
                log::error!(
                    "{} is already running. [pid {}, exit code {}]\nBye.",
                    env!("CARGO_PKG_DESCRIPTION"),
                    pid.trim_end_matches("\n"),
                    ABNORMAL_EXIT_CODE
                );
                exit(ABNORMAL_EXIT_CODE);
            }

            if let Err(e) = mysqld::init_server(port).await {
                log::error!("{} startup failed, {e}", env!("CARGO_PKG_DESCRIPTION"));
            }

            pid_lock.unlock()?;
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
            println!(" Version:         \t{} mysql|mariadb", env!("CARGO_PKG_VERSION"));
            println!(" Rustc version:   \t{}", env!("RUSTC_VERSION"));
            println!(" Cargo version:   \t{}", env!("CARGO_VERSION"));
            println!(" Git commit:      \t{}", git_commit_short_version);
            println!(" Built:           \t{}, {}", BUILD_MODE, env!("BUILD_TIME"));
            println!(
                " OS/Arch:         \t{}/{}",
                env::consts::OS,
                env::consts::ARCH
            );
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
        AellaSubCommand::Status {
            config_file,
            pid_file,
        } => {
            if let Some(config_file) = config_file {
                if config_file.exists() {
                    init_global_sysvars(config_file)?;
                } else {
                    eprintln!("The config file {} is not exists", config_file.display());
                    exit(ABNORMAL_EXIT_CODE);
                }
            } else {
                eprintln!("The config file is not set");
                exit(ABNORMAL_EXIT_CODE);
            }

            let pid_file = match pid_file {
                Some(pid_file) => pid_file,
                None => {
                    eprintln!("Pid file is not set");
                    exit(ABNORMAL_EXIT_CODE);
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
    }

    Ok(())
}

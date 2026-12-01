use std::{collections::HashMap, env, fs::{self, File}, io::{Read}, path::{Path, PathBuf}, process::exit, str::FromStr};

use anyhow::{Result, anyhow};
use mysql_common::packets::AuthPlugin;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io;
use uuid::Uuid;

use crate::{ABNORMAL_EXIT_CODE, auth::AUTH_PLUGIN_ORDER, global_locks::GLOBAL_SYSVARS, packets::Sid};

pub const VARIABLE_PROTOCOL_VERSION: u8 = 10;

pub const DEFAULT_CHARSET: &'static str = "utf8";

pub fn init_global_sysvars(config: PathBuf) -> Result<()> {
    let data = match File::open(config) {
        Ok(mut f) => {
            let mut buf = String::new();
            f.read_to_string(&mut buf)?;
            buf
        }
        Err(e) => {
            return Err(e.into());
        }
    };

    let config: AellaConfig = toml::from_str(&data)?;
    let mut global_sys_vars = GLOBAL_SYSVARS.write();
    *global_sys_vars = config;
    global_sys_vars.aella_mut().with_defaults()?;

    Ok(())
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
// 自动生成的配置
pub struct AellaConfigAuto {
    aella: VariableAuto,
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
pub struct VariableAuto {
    server_uuid: Option<String>,
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
pub struct AellaConfig {
    aella: Variable,
}

#[allow(unused)]
impl AellaConfig {
    pub fn aella(&self) -> &Variable {
        &self.aella
    }
    pub fn aella_mut(&mut self) -> &mut Variable {
        &mut self.aella
    }
}

#[derive(Deserialize, Serialize, Debug, Clone, Default)]
pub struct Variable {
    port: Option<u16>,
    version: Option<String>,
    version_comment: Option<String>,
    protocol_version: Option<u8>,
    server_id: Option<usize>,
    server_uuid: Option<String>,
    binlog_checksum: Option<String>,
    max_allowed_packet: Option<usize>,

    rpl_semi_sync_master_enabled: Option<u8>,
    rpl_semi_sync_source_enabled: Option<u8>,

    default_authentication_plugin: Option<String>,
    basedir: Option<String>,
    datadir: Option<String>,

    // dev.mysql.com/doc/refman/8.4/en/replication-options-binary-log.html#sysvar_binlog_expire_logs_auto_purge
    binlog_expire_logs_auto_purge: Option<usize>,
    // 自动删除的秒数：默认为2592000s，即 equals 30 days (30*24*60*60 seconds).
    binlog_expire_logs_seconds: Option<u64>,
    log_bin: Option<u8>,
    log_bin_basename: Option<String>,
    log_bin_index: Option<String>,
    // 是否需要重新拉取当前整个文件
    log_recovery: Option<usize>,
    binlog_file_cache_size: Option<usize>,
    //
    master_info_file: Option<String>,

    // 等待从库ack超时时间，单位毫秒，默认10秒
    rpl_semi_sync_master_timeout: Option<usize>,

    // #
    rpl_semi_sync_slave_enabled: Option<u8>,
    rpl_semi_sync_replica_enabled: Option<u8>,
    // # Unused.
    replica_max_allowed_packet: Option<usize>,
    replica_verify_checksum: Option<u8>,

    character_set_client: Option<String>,
    character_set_connection: Option<String>,
    character_set_results: Option<String>,

    gtid_mode: Option<String>,
    gtid_domain_id: Option<usize>,

    gtid_slave_pos: Option<String>,
    gtid_current_pos: Option<String>,
    gtid_binlog_pos: Option<String>,
    // mysql only
    gtid_executed: Option<String>,

    skip_ssl: Option<usize>,
    ssl_ca: Option<String>,
    ssl_cert: Option<String>,
    ssl_key: Option<String>,

    sm4_key: Option<String>,
    sm4_iv: Option<String>,

    // 
    sync_binlog: Option<usize>,
    wait_timeout: Option<usize>,

    // 是否打印日志 `true` 不打印日志
    silent: Option<usize>,

    slave_status_file: Option<String>,

    #[serde(skip_serializing, skip_deserializing)]
    __is_default__: Option<bool>,
    // 
    // <datadir>/channels/<channel_name>/master.info
    #[serde(skip_serializing, skip_deserializing)]
    channels_dir: Option<String>,

    #[serde(skip_serializing, skip_deserializing)]
    default_channel: Option<String>,

    // 
    rsa_public_key_pem_file: Option<String>,
    rsa_private_key_pem_file: Option<String>,

    #[cfg(feature = "ogr")]
    ogr_client_log_path: Option<String>,

    // ogr重连间隔时间，默认60秒
    #[cfg(feature = "ogr")]
    pub ogr_connect_retry: Option<usize>,

    // ogr错误重试间隔时间，默认30秒
    #[cfg(feature = "ogr")]
    pub ogr_error_retry: Option<usize>,

    // ogr重连重试次数/错误重试次数
    #[cfg(feature = "ogr")]
    pub ogr_retry_count: Option<usize>,

    // 协调器轮询间隔时间，默认3秒
    coordinate_period: Option<usize>, 

    // 复制状态轮询间隔时间，默认3秒
    rpl_status_period: Option<usize>,
}

fn canonicalize(dir: Option<String>, default_path: &str) -> String {
    let value = match &dir {
        Some(value) => value,
        None => default_path
    };

    let value = if cfg!(windows) {
        value.replace("/", "\\")
    } else {
        value.to_owned()
    };

    let value = match shellexpand::full(&value) {
        Ok(path) => path.to_string(),
        Err(e) => {
            log::error!("dir canonicalize {} expand failed, {:?}", value, e);
            exit(ABNORMAL_EXIT_CODE);
        }
    };

    let new_path = Path::new(&value.clone()).to_path_buf();
    match fs::canonicalize(&new_path) {
        Ok(path) => path,
        Err(e) => {
            if e.kind() == io::ErrorKind::NotFound {
                // 创建目录
                if let Err(e2) = fs::create_dir_all(&new_path) {
                    log::error!("dir canonicalize: create_dir_all {} failed, {:?}", new_path.display(), e2);
                    exit(ABNORMAL_EXIT_CODE);
                } else {
                    match fs::canonicalize(&new_path) {
                        Ok(path) => {
                            // 删除上面创建的目录
                            let _ = fs::remove_dir_all(&new_path);
                            path
                        }
                        Err(e) => {
                            log::error!("dir canonicalize {} failed, {:?}", new_path.display(), e);
                            exit(ABNORMAL_EXIT_CODE);
                        }
                    }
                }
            } else {
                log::error!("dir canonicalize {} failed, {:?}", new_path.display(), e);
                exit(ABNORMAL_EXIT_CODE);
            }
        }
    }.display().to_string()
}

#[allow(unused)]
impl Variable {
    pub fn port(&self) -> u16 {
        self.port.expect("port not set")
    }
    pub fn log_bin(&self) -> bool {
        self.log_bin.unwrap_or_default() == 1
    }
    
    pub fn basedir(&self) -> &String {
        self.basedir.as_ref().expect("basedir not set")
    }

    pub fn datadir(&self) -> &String {
        self.datadir.as_ref().expect("datadir not set")
    }

    pub fn log_bin_basename(&self) -> &String {
        self.log_bin_basename
            .as_ref()
            .expect("log_bin_basename not set")
    }
    pub fn log_bin_index(&self) -> &String {
        self.log_bin_index.as_ref().expect("log_bin_index not set")
    }

    pub fn default_channel(&self) -> Option<String> {
        self.default_channel.clone()
    }
   
    pub fn master_info_file(&self) -> &String {
        self.master_info_file.as_ref().expect("master_info_file not set")
    }
    pub fn rpl_semi_sync_master_enabled(&self) -> bool {
        self.rpl_semi_sync_master_enabled.unwrap_or_default() == 1
    }
    pub fn rpl_semi_sync_slave_enabled(&self) -> bool {
        self.rpl_semi_sync_slave_enabled.unwrap_or_default() == 1
    }
    pub fn server_id(&self) -> usize {
        self.server_id.expect("server_id not set")
    }
    pub fn max_allowed_packet(&self) -> usize {
        self.max_allowed_packet.expect("max_allowed_packet not set")
    }
    pub fn default_authentication_plugin(&self) -> &String {
        self.default_authentication_plugin
            .as_ref()
            .expect("default_authentication_plugin not set")
    }
    pub fn replica_verify_checksum(&self) -> bool {
        self.replica_verify_checksum.unwrap_or_default() == 1
    }
    
    pub fn version_comment(&self) -> &String {
        self.version_comment
            .as_ref()
            .expect("version_comment not set")
    }
    pub fn version(&self) -> &String {
        self.version.as_ref().expect("version not set")
    }
    pub fn gtid_mode(&self) -> &String {
        self.gtid_mode.as_ref().expect("gtid_mode not set")
    }

    pub fn binlog_file_cache_size(&self) -> usize {
        self.binlog_file_cache_size.unwrap_or(512 * 1024)
    }
    pub fn silent(&self) -> bool {
        self.silent.unwrap_or_default() == 1
    }

    pub fn gtid_binlog_pos(&self) -> &String {
        &self
            .gtid_binlog_pos
            .as_ref()
            .expect("gtid_binlog_pos not set")
    }

    pub fn gtid_current_pos(&self) -> &String {
        &self
            .gtid_current_pos
            .as_ref()
            .expect("gtid_current_pos not set")
    }

    pub fn gtid_slave_pos(&self) -> &String {
        &self
            .gtid_slave_pos
            .as_ref()
            .expect("gtid_slave_pos not set")
    }

    pub fn skip_ssl(&self) -> bool {
        self.skip_ssl.unwrap_or_default() == 1
    }

    pub fn ssl_ca(&self) -> &String {
        &self.ssl_ca.as_ref().expect("ssl_ca not set")
    }
    pub fn ssl_cert(&self) -> &String {
        &self.ssl_cert.as_ref().expect("ssl_cert not set")
    }
    pub fn ssl_key(&self) -> &String {
        &self.ssl_key.as_ref().expect("ssl_key not set")
    }

    pub fn sm4_key(&self) -> &String {
        &self.sm4_key.as_ref().expect("sm4_key not set")
    }
    pub fn sm4_iv(&self) -> &String {
        &self.sm4_iv.as_ref().expect("sm4_iv not set")
    }

    pub fn with_gtid_slave_pos(&mut self, gtid_slave_pos: String) {
        self.gtid_slave_pos = Some(gtid_slave_pos);
    }
    pub fn with_gtid_current_pos(&mut self, gtid_current_pos: String) {
        self.gtid_current_pos = Some(gtid_current_pos);
    }

    pub fn with_gtid_executed(&mut self, gtid_executed: String) {
        self.gtid_executed = Some(gtid_executed);
    }

    pub fn gtid_executed(&self) -> &String {
        &self.gtid_executed.as_ref().expect("gtid_executed not set")
    }


    pub fn sync_binlog(&self) -> usize {
        self.sync_binlog.unwrap_or(1)
    }

    pub fn binlog_checksum(&self) -> &String {
        self.binlog_checksum.as_ref().expect("binlog_checksum not set")
    }

    pub fn rpl_semi_sync_master_timeout(&self) -> usize {
        self.rpl_semi_sync_master_timeout.unwrap_or(10_000)
    }

    pub fn slave_status_file(&self) -> &String {
        &self.slave_status_file.as_ref().expect("slave_status_file not set")
    }

    pub fn binlog_expire_logs_auto_purge(&self) -> bool {
        self.binlog_expire_logs_auto_purge.unwrap_or_default() == 1
    }

    pub fn binlog_expire_logs_seconds(&self) -> u64 {
        self.binlog_expire_logs_seconds.unwrap_or(2592000)
    }

    pub fn log_recovery(&self) -> bool {
        self.log_recovery.unwrap_or_default() != 0
    }

    pub fn rsa_private_key_pem_file(&self) -> &Option<String> {
        &self.rsa_private_key_pem_file
    }

    pub fn rsa_public_key_pem_file(&self) -> &Option<String> {
        &self.rsa_public_key_pem_file
    }

    #[cfg(feature = "ogr")]
    pub fn coordinate_period(&self) -> usize {
        self.coordinate_period.unwrap_or(3000)
    }

    #[cfg(not(feature = "ogr"))]
    pub fn coordinate_period(&self) -> usize {
        self.coordinate_period.unwrap_or(500)
    }

    #[cfg(feature = "ogr")]
    pub fn ogr_client_log_path(&self) -> &Option<String> {
        &self.ogr_client_log_path
    }

    pub fn with_defaults(&mut self) -> anyhow::Result<()> {
        if !self.__is_default__.is_none() {
            return Ok(());
        }
        self.__is_default__ = Some(false);

        self.port.get_or_insert(9527);
        self.version.get_or_insert("10.0.2".to_string());
        self.version_comment
            .get_or_insert(env!("CARGO_PKG_DESCRIPTION").to_string());
        self.protocol_version.get_or_insert(VARIABLE_PROTOCOL_VERSION);
        self.server_id.get_or_insert(9527);
        self.binlog_checksum.get_or_insert("CRC32".to_owned());
        self.max_allowed_packet.get_or_insert(16777216);

        // 两个任意等于1，两个均等于1
        let rpl_semi_sync_master_enabled: u8 = match self.rpl_semi_sync_master_enabled {
            Some(v) if v == 1 => 1,
            _ => 0,
        };
        let rpl_semi_sync_source_enabled = match self.rpl_semi_sync_source_enabled {
            Some(v) if v == 1 => 1,
            _ => 0,
        };
        self.rpl_semi_sync_master_enabled =
            Some(rpl_semi_sync_master_enabled | rpl_semi_sync_source_enabled);
        self.rpl_semi_sync_source_enabled =
            Some(rpl_semi_sync_master_enabled | rpl_semi_sync_source_enabled);


        self.default_authentication_plugin.
                get_or_insert(AUTH_PLUGIN_ORDER.first().unwrap().to_string());
        self.binlog_expire_logs_auto_purge.get_or_insert(1);
        self.binlog_expire_logs_seconds.get_or_insert(2592000);
        self.rpl_status_period.get_or_insert(3000);
        self.log_bin.get_or_insert(1);

        #[cfg(feature = "ogr")]
        {
            self.log_recovery.get_or_insert(1);
        }

        #[cfg(not(feature = "ogr"))]
        {
            self.log_recovery.get_or_insert(0);
        }

        /////////////////////

        // basedir
        let basedir = match env::var_os("basedir") {
            Some(basedir) => basedir.to_string_lossy().to_string(),
            None => {
                let basedir = canonicalize(self.basedir.clone(), &env::current_dir().unwrap().to_string_lossy());
                unsafe {
                    env::set_var("basedir", &basedir);
                }
                basedir.to_owned()
            }
        };
        
        log::debug!("basedir: {}", basedir);
        self.basedir = Some(basedir);

        let datadir = match env::var_os("datadir") {
            Some(datadir) => {
                log::debug!("env::datadir: {:?}", datadir);
                datadir.to_string_lossy().to_string()
            },
            None => {
                log::debug!("conf::datadir: {:?}", self.datadir);
                let datadir = canonicalize(self.datadir.clone(), "${basedir}/data");
                unsafe {
                    env::set_var("datadir", &datadir);
                }
                datadir
            }
        };

        log::debug!("datadir: {}", datadir);
        self.datadir = Some(datadir);

        // 生成默认的UUID，并将其写入datadir/auto.toml文件中
        if self.server_uuid.is_none() {
            let auto_toml_path = format!("{}/auto.toml", self.datadir.as_ref().unwrap());
            if std::path::Path::new(&auto_toml_path).exists() {
                let mut file = File::open(&auto_toml_path).unwrap();
                let mut contents = String::new();
                file.read_to_string(&mut contents).unwrap();
                let auto_config: AellaConfigAuto = toml::from_str(&contents).unwrap();
                self.server_uuid = auto_config.aella.server_uuid;
            } 

            if self.server_uuid.is_none() {
                self.server_uuid = Some(Uuid::new_v4().to_string());
                let auto_config: AellaConfigAuto = AellaConfigAuto {
                    aella: VariableAuto {
                        server_uuid: self.server_uuid.clone(),
                    },
                };
                let auto_toml_content = toml::to_string_pretty(&auto_config)?;
                let auto_toml_path = if cfg!(windows) {
                    auto_toml_path.replace("/", "\\")
                } else {
                    auto_toml_path.to_owned()
                };
                if let Some(parent) = Path::new(&auto_toml_path).parent() && !parent.exists() {
                    fs::create_dir_all(&parent)?;
                }
                std::fs::write(&auto_toml_path, auto_toml_content)?;
            }
            
        };

        // log_bin_basename
        #[cfg(not(feature = "ogr"))]
        {

            let log_bin_basename = canonicalize(self.log_bin_basename.clone(), "${datadir}/mysql-bin");
            unsafe {
                env::set_var("log_bin_basename", &log_bin_basename);
            }
            log::debug!("log_bin_basename: {}", log_bin_basename);
            self.log_bin_basename = Some(log_bin_basename);

            // log_bin_index
            let log_bin_index = canonicalize(self.log_bin_index.clone(), "${log_bin_basename}/mysql-bin.index");
            unsafe {
                env::set_var("log_bin_index", &log_bin_index);
            }

            log::debug!("log_bin_index: {}", log_bin_index);
            self.log_bin_index = Some(log_bin_index);

            // 非ogr默认500
            self.coordinate_period.get_or_insert(500);
        }

        #[cfg(feature = "ogr")]
        {
            let log_bin_basename = self.log_bin_basename.as_deref().unwrap_or("<Unset OGR Address>");
            let value = match shellexpand::full(log_bin_basename) {
                Ok(path) => path.to_string(),
                Err(e) => {
                    log::error!("dir canonicalize {} expand failed, {:?}", log_bin_basename, e);
                    exit(ABNORMAL_EXIT_CODE);
                }
            };
            self.log_bin_basename = Some(value.clone());
            // log_bin_index
            let log_bin_index = format!("{}/{}.index", value, env!("CARGO_PKG_NAME"));
            log::debug!("log_bin_index: {}", log_bin_index);
            self.log_bin_index = Some(log_bin_index);

            // ogr_client_log_path
            let ogr_client_log_path = canonicalize(self.ogr_client_log_path.clone(), "${basedir}/logs");

            self.ogr_client_log_path.get_or_insert(ogr_client_log_path);
            self.ogr_connect_retry.get_or_insert(60);
            self.ogr_error_retry.get_or_insert(30);
            // 重试超过10次没有成功，就退出
            self.ogr_retry_count.get_or_insert(10);
            // ogr默认3秒，非ogr默认500
            self.coordinate_period.get_or_insert(3000);
        }

        // master_info_file
        let master_info_file = canonicalize(self.master_info_file.clone(), "${datadir}/master.info");
        unsafe {
            env::set_var("master_info_file", &master_info_file);
        }
        log::debug!("master_info_file: {}", &master_info_file);
        self.master_info_file = Some(master_info_file);

        let slave_status_file = canonicalize(self.slave_status_file.clone(), "${datadir}/ss.bin");
        log::debug!("slave_status_file: {}", &slave_status_file);
        self.slave_status_file = Some(slave_status_file);

        // 默认启用SSL
        self.skip_ssl.get_or_insert(0);

        let mut ssl_file_not_exists = false;

        let ssl_ca = canonicalize(self.ssl_ca.clone(), "${basedir}/ssl/ca.pem");
        if self.skip_ssl == Some(0) && !Path::new(&ssl_ca).exists() {
            ssl_file_not_exists = true;
            log::error!("SSL CA {} is not exists", ssl_ca);
        }
        log::debug!("ssl_ca: {}", &ssl_ca);
        self.ssl_ca = Some(ssl_ca);
        
        let ssl_cert = canonicalize(self.ssl_cert.clone(), "${basedir}/ssl/server-cert.pem");
        if self.skip_ssl == Some(0) && !Path::new(&ssl_cert).exists() {
            ssl_file_not_exists = true;
            log::error!("SSL Cert {} is not exists", &ssl_cert);
        }
        log::debug!("ssl_cert: {}", &ssl_cert);
        self.ssl_cert = Some(ssl_cert);
        
        let ssl_key = canonicalize(self.ssl_key.clone(), "${basedir}/ssl/server-key.pem");
        if self.skip_ssl == Some(0) && !Path::new(&ssl_key).exists() {
            ssl_file_not_exists = true;
            log::error!("SSL Key {} is not exists", &ssl_key);
        }
        log::debug!("ssl_key: {}", &ssl_key);
        self.ssl_key = Some(ssl_key);
        if ssl_file_not_exists {
            log::info!("Variable skip_ssl is set to 1");
            self.skip_ssl = Some(1)
        }

        // ------------------------  RSA ------------------------

        if let Some(rsa_public_key_pem_file) = env::var_os("RSA_PUBLIC_KEY_PEM_FILE") {
            log::debug!("env::rsa_public_key_pem_file: {:?}", rsa_public_key_pem_file);
            self.rsa_public_key_pem_file.get_or_insert(rsa_public_key_pem_file.to_string_lossy().to_string());
        }

        if let Some(rsa_private_key_pem_file) = env::var_os("RSA_PRIVATE_KEY_PEM_FILE") {
            log::debug!("env::rsa_private_key_pem_file: {:?}", rsa_private_key_pem_file);
            self.rsa_private_key_pem_file.get_or_insert(rsa_private_key_pem_file.to_string_lossy().to_string());
        }
        

        // ------------------------  RSA ------------------------

        /////////////////////
        self.binlog_file_cache_size.get_or_insert(512 * 1024);

        let master_info_file = shellexpand::full(&self.master_info_file.as_ref().unwrap())
            .unwrap()
            .to_string();
        self.master_info_file.get_or_insert(master_info_file);

        // 两个任意等于1，两个均等于1
        let rpl_semi_sync_slave_enabled: u8 = match self.rpl_semi_sync_slave_enabled {
            Some(v) if v == 1 => 1,
            _ => 0,
        };
        let rpl_semi_sync_replica_enabled = match self.rpl_semi_sync_replica_enabled {
            Some(v) if v == 1 => 1,
            _ => 0,
        };
        self.rpl_semi_sync_slave_enabled.get_or_insert(rpl_semi_sync_slave_enabled | rpl_semi_sync_replica_enabled);
        self.rpl_semi_sync_replica_enabled.get_or_insert(rpl_semi_sync_slave_enabled | rpl_semi_sync_replica_enabled);
        self.replica_max_allowed_packet.get_or_insert(67108864);
        self.replica_verify_checksum.get_or_insert(1);
        self.character_set_client.get_or_insert(DEFAULT_CHARSET.to_owned());
        self.character_set_connection.get_or_insert(DEFAULT_CHARSET.to_owned());
        self.character_set_results.get_or_insert(DEFAULT_CHARSET.to_owned());
        self.gtid_mode.get_or_insert("OFF".to_owned());
        self.gtid_domain_id.get_or_insert_default();
        self.gtid_binlog_pos.get_or_insert_default();
        self.gtid_current_pos.get_or_insert_default();
        self.gtid_slave_pos.get_or_insert_default();
        self.gtid_executed.get_or_insert_default();
        self.sm4_key.get_or_insert("D12NkCxycXsHcNjb".to_owned());
        self.sm4_iv.get_or_insert("ihWAEd74BdH0iT6F".to_owned());
        self.rpl_semi_sync_master_timeout.get_or_insert(10_000);
        self.wait_timeout.get_or_insert(28_800);
        self.sync_binlog.get_or_insert(1);
        self.silent.get_or_insert_default();
        self.channels_dir.get_or_insert("channels".to_owned());

        Ok(())
    }

    pub fn set(&mut self, name: &str, value: &str) -> Result<()> {
        match name {
            // readonly
            "port"
            | "version_comment"
            | "protocol_version"
            | "server_uuid"
            | "ssl_ca"
            | "ssl_cert"
            | "ssl_key"
            // | "default_authentication_plugin"
            | "datadir"
            | "log_bin"
            | "log_bin_basename"
            | "gtid_current_pos"
            | "log_bin_index" => {
                return Err(anyhow!("Variable '{}' is a read only variable", name));
            }
            "version" => self.version = Some(value.to_string()),
            "server_id" => match value.parse::<usize>() {
                    Ok(v) => self.server_id = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                },
            "binlog_checksum" => {
                // 参数值合法性校验
                match value {
                    "NONE" | "CRC32" => {}
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
                self.binlog_checksum = Some(value.to_owned())
            }
            "max_allowed_packet" => match bytesize::ByteSize::from_str(value) {
                Ok(size) => self.max_allowed_packet = Some(size.0 as usize),
                Err(_) => {
                    return Err(anyhow!(
                        "Variable '{}' can't be set to the value of '{}'",
                        name,
                        value
                    ));
                }
            },
            "binlog_expire_logs_seconds" => match value.parse::<u64>() {
                    Ok(v) => self.binlog_expire_logs_seconds = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                },
            "rpl_semi_sync_master_timeout" => match value.parse::<usize>() {
                    Ok(v) => self.rpl_semi_sync_master_timeout = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                },
            "wait_timeout" => match value.parse::<usize>() {
                    Ok(v) => self.wait_timeout = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                },
            "binlog_file_cache_size" => match value.parse::<usize>() {
                    Ok(v) => self.binlog_file_cache_size = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                },
            "rpl_semi_sync_master_enabled" | "rpl_semi_sync_source_enabled" => {
                match value.to_lowercase().as_str() {
                    "on" | "yes" | "1" => {
                        self.rpl_semi_sync_master_enabled = Some(1);
                        self.rpl_semi_sync_source_enabled = Some(1);
                    }
                    "off" | "no" | "0" => {
                        self.rpl_semi_sync_master_enabled = Some(0);
                        self.rpl_semi_sync_source_enabled = Some(0);
                    }
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
            }

            "rpl_semi_sync_slave_enabled" | "rpl_semi_sync_replica_enabled" => {
                match value.to_lowercase().as_str() {
                    "on" | "yes" | "1" => {
                        self.rpl_semi_sync_slave_enabled = Some(1);
                        self.rpl_semi_sync_replica_enabled = Some(1);
                    }
                    "off" | "no" | "0" => {
                        self.rpl_semi_sync_slave_enabled = Some(0);
                        self.rpl_semi_sync_replica_enabled = Some(0);
                    }
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
            }

            "silent" => {
                match value.to_lowercase().as_str() {
                    "on" | "yes" | "1" => {
                        self.silent = Some(1);
                    }
                    "off" | "no" | "0" => {
                        self.silent = Some(0);
                    }
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
            }
            "binlog_expire_logs_auto_purge" => {
                match value.to_lowercase().as_str() {
                    "on" | "yes" | "1" => {
                        self.binlog_expire_logs_auto_purge = Some(1);
                    }
                    "off" | "no" | "0" => {
                        self.binlog_expire_logs_auto_purge = Some(0);
                    }
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
            }
            // 
            "log_recovery" => {
                match value.to_lowercase().as_str() {
                    "on" | "yes" | "1" => {
                        self.log_recovery = Some(1);
                    }
                    "off" | "no" | "0" => {
                        self.log_recovery = Some(0);
                    }
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
            }
            // for: set names utf8
            "charset" => {
                self.character_set_client = Some(value.to_owned());
                self.character_set_connection = Some(value.to_owned());
                self.character_set_results = Some(value.to_owned());
            }
            "character_set_client" => {
                self.character_set_client = Some(value.to_owned());
            }
            "character_set_connection" => {
                self.character_set_connection = Some(value.to_owned());
            }
            "character_set_results" => {
                self.character_set_results = Some(value.to_owned());
            }
            "gtid_mode" => match value.to_lowercase().as_str() {
                "off" | "off_permissive" | "on_permissive" | "on" => {
                    self.gtid_mode = Some(value.to_uppercase());
                }
                _ => {}
            },
            "gtid_domain_id" => match value.parse::<usize>() {
                    Ok(v) => self.gtid_domain_id = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                },
            "master_info_file" => {
                self.master_info_file = Some(value.to_owned());
            }
            "gtid_slave_pos" => {
                self.gtid_slave_pos = Some(value.to_owned());
            }
            "gtid_executed" => {
                for sid in value.split(",") {
                    if let Err(e) = Sid::from_str(sid.trim()) {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}', Malformed GTID specification",
                            name,
                            value
                        ))
                    }
                }
                self.gtid_executed = Some(value.to_owned());
            }
            "default_authentication_plugin" => {
                let auth_plugin = AuthPlugin::from_bytes(value.as_bytes());
                match auth_plugin {
                    AuthPlugin::Other(_) => {
                        // 不支持的类型
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                    _ => { self.default_authentication_plugin = Some(value.to_owned()) }
                }
            }
            "skip_ssl" => {
                match value.to_lowercase().as_str() {
                    "on" | "yes" | "1" => {
                        self.skip_ssl = Some(1);
                    }
                    "off" | "no" | "0" => {
                        self.skip_ssl = Some(0);
                    }
                    _ => {
                        return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ));
                    }
                }
            }
            "sm4_key" => {
                // 长度必须等于16
                if value.len() == 16 {
                    self.sm4_key = Some(value.to_owned());
                } else {
                    return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}', value size must be 16",
                            name,
                            value
                        ));
                }
                
            },
            "sm4_iv" => {
                // 长度必须等于16
                if value.len() == 16 {
                    self.sm4_iv = Some(value.to_owned());
                } else {
                    return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}', value size must be 16",
                            name,
                            value
                        ));
                }
            }
            "sync_binlog" => {
                match value.parse::<usize>() {
                    Ok(v) => self.sync_binlog = Some(v),
                    Err(_) => return Err(anyhow!(
                            "Variable '{}' can't be set to the value of '{}'",
                            name,
                            value
                        ))
                }
            }
            "default_channel" => self.default_channel = Some(value.to_owned()),
            _ => {}
        }
        Ok(())
    }
}

// id: @@session, @@global
//
pub fn sysvars() -> Variable {
    let global_sys_vars = GLOBAL_SYSVARS.read();
    global_sys_vars.aella.clone()
}

pub fn get_session_var(session_vars: &Variable, name: &str) -> Result<String> {
    Ok(
        match get_session_vars(session_vars)?.get(&name.to_lowercase()) {
            Some(v) => v.to_owned(),
            None => String::new(),
        },
    )
}

//
pub fn get_global_var(name: &str) -> Result<String> {
    Ok(match get_global_vars()?.get(&name.to_lowercase()) {
        Some(v) => v.to_owned(),
        None => String::new(),
    })
}

pub fn get_session_vars(session_vars: &Variable) -> Result<HashMap<String, String>> {
    let json_value = serde_json::to_value(session_vars)?;
    let vars = if let Value::Object(map) = json_value {
        map.into_iter()
            .map(|(k, v)| (k, value_to_string(v)))
            .collect()
    } else {
        HashMap::new()
    };
    Ok(vars)
}

pub fn get_global_vars() -> Result<HashMap<String, String>> {
    let json_value = serde_json::to_value(&sysvars())?;
    let vars = if let Value::Object(map) = json_value {
        map.into_iter()
            .map(|(k, v)| (k, value_to_string(v)))
            .collect()
    } else {
        HashMap::new()
    };
    Ok(vars)
}

fn value_to_string(v: Value) -> String {
    match v {
        Value::Bool(boolean) => format!("{}", boolean),
        Value::Number(number) => format!("{}", number),
        Value::String(string) => format!("{}", string),
        _ => String::new(),
    }
}


#[cfg(test)]
mod tests {
    use crate::variable::canonicalize;


    #[test]
    fn test(){


        let dir = Some("./data".to_owned());
        let s = canonicalize(dir, "${basedir}/data");
        println!("s: {}", s);

    }
}
use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlparser::{
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::{Token, Word},
};

use crate::{
    rpl::slave::{sm4_decrypt, sm4_encrypt},
    variable::sysvars,
};

// 1, SHOW MASTER STATUS | SHOW BINARY LOG STATUS
// 2,
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
pub enum RplCommand {
    // https://dev.mysql.com/doc/refman/8.0/en/start-slave.html
    // alias: start_slave
    // StartReplica(StartReplica),
    // StartSlave(StartReplica),
    StartReplica(StartUntil, Option<ConnectionOptions>, Option<String>),
    StartSlave(StartUntil, Option<ConnectionOptions>, Option<String>),

    // https://dev.mysql.com/doc/refman/8.0/en/stop-slave.html
    StopReplica(Option<String>),
    StopSlave(Option<String>),

    //
    ResetReplica(bool, Option<String>),
    ResetSlave(bool, Option<String>),

    //
    ResetSource,
    ResetMaster,

    // CHANGE MASTER TO
    // https://dev.mysql.com/doc/refman/5.7/en/change-master-to.html
    // change_master_to: bool,
    // CHANGE REPLICATION SOURCE TO
    // https://dev.mysql.com/doc/refman/8.0/en/change-replication-source-to.html
    // Alias: Change master to
    ChangeReplicationSource(SourceInfo, Option<String>),
    ChangeMaster(SourceInfo, Option<String>),

    // https://dev.mysql.com/doc/refman/5.7/en/change-replication-filter.html
    // ChangeReplicationFilter,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
enum SupportedQuery {
    // https://dev.mysql.com/doc/refman/8.0/en/start-slave.html
    // alias: start_slave
    // StartReplica(StartReplica),
    // StartSlave(StartReplica),
    StartReplica,
    StartSlave,

    // https://dev.mysql.com/doc/refman/8.0/en/stop-slave.html
    StopReplica,
    StopSlave,

    //
    ResetReplica,
    ResetSlave,

    //
    ResetSource,
    ResetMaster,

    // CHANGE MASTER TO
    // https://dev.mysql.com/doc/refman/5.7/en/change-master-to.html
    // change_master_to: bool,
    // CHANGE REPLICATION SOURCE TO
    // https://dev.mysql.com/doc/refman/8.0/en/change-replication-source-to.html
    // Alias: Change master to
    ChangeReplicationSource,
    ChangeMaster,

    ShowReplicaStatus,
    ShowSlaveStatus,
    ShowBinaryLogs,
    PurgeBinaryLogs(bool, bool, String),

    // https://dev.mysql.com/doc/refman/5.7/en/change-replication-filter.html
    // ChangeReplicationFilter,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash, Default)]
pub struct ConnectionOptions {
    user: String,
    password: String,
    default_auth: String,
}

#[derive(Debug, Clone, Default, PartialEq, PartialOrd, Eq, Ord, Hash, Deserialize, Serialize)]
pub enum UseGtidMode {
    // select @@gtid_current_pos;
    //  Replicate in GTID mode and use gtid_current_pos as the position to start downloading transactions from the primary.
    // Using to transition to primary can break the replication state
    // if the replica executes local transactions due to actively updating gtid_current_pos with gtid_binlog_pos and gtid_slave_pos.
    // Use the new, safe, MASTER_DEMOTE_TO_SLAVE= option instead.
    CurrentPos,
    // Replicate in GTID mode and use gtid_slave_pos as the position to start downloading transactions from the primary.
    // select @@gtid_slave_pos ;
    // Example:
    // STOP SLAVE;
    // SET GLOBAL gtid_slave_pos='0-1-153';
    // CHANGE MASTER TO
    //    MASTER_USE_GTID = slave_pos;
    // START SLAVE;
    ReplicaPos,
    // Don't replicate in GTID mode.
    #[default]
    No,
}

// https://mariadb.com/docs/server/reference/sql-statements/administrative-sql-statements/replication-statements/change-master-to
#[derive(Debug, Clone, Default, PartialEq, PartialOrd, Eq, Ord, Hash, Deserialize, Serialize)]
pub struct SourceInfo {
    //
    // #[serde(skip_deserializing, skip_serializing)]
    // change_options: ChangeOptions,
    #[serde(rename = "bind")]
    source_bind: Option<String>,
    #[serde(rename = "host")]
    source_host: Option<String>,
    #[serde(rename = "user_name")]
    source_user: Option<String>,
    // 明文
    #[serde(rename = "user_password")]
    source_password: Option<String>,
    #[serde(rename = "port")]
    source_port: Option<u16>,
    #[serde(skip_deserializing, skip_serializing)]
    privilege_checks_user: Option<String>,
    #[serde(skip_deserializing, skip_serializing)]
    require_row_format: Option<usize>,
    //   | require_table_primary_key_check = {stream | on | off | generate}
    //   | assign_gtids_to_anonymous_transactions = {off | local | uuid}
    #[serde(rename = "master_log_name")]
    source_log_file: Option<String>,
    #[serde(rename = "master_log_pos")]
    source_log_pos: Option<u64>,
    // mysql only
    #[serde(rename = "enabled_auto_position")]
    source_auto_position: Option<usize>,
    //   | relay_log_file = 'relay_log_name'
    //   | relay_log_pos = relay_log_pos
    #[serde(rename = "ignored_server_ids")]
    ignore_server_ids: Vec<u32>,
    #[serde(rename = "heartbeat")]
    source_heartbeat_period: Option<usize>,
    #[serde(rename = "connect_retry")]
    source_connect_retry: Option<usize>,
    #[serde(rename = "retry_count")]
    source_retry_count: Option<usize>,
    //   | source_connection_auto_failover = {0|1}
    #[serde(skip_deserializing, skip_serializing)]
    source_delay: Option<usize>,
    //   | source_compression_algorithms = 'algorithm[,algorithm][,algorithm]'
    //   | source_zstd_compression_level = level
    #[serde(rename = "enabled_ssl")]
    source_ssl: Option<u8>,
    #[serde(rename = "ssl_ca")]
    source_ssl_ca: Option<String>,
    #[serde(rename = "ssl_capath")]
    source_ssl_capath: Option<String>,
    #[serde(rename = "ssl_cert")]
    source_ssl_cert: Option<String>,
    #[serde(rename = "ssl_cipher")]
    source_ssl_cipher: Option<String>,
    #[serde(rename = "ssl_key")]
    source_ssl_key: Option<String>,
    #[serde(rename = "ssl_verify_server_cert")]
    source_ssl_verify_server_cert: Option<u8>,
    //   | source_ssl_crl = 'crl_file_name'
    //   | source_ssl_crlpath = 'crl_directory_name'
    //   | source_tls_version = 'protocol_list'
    //   | source_tls_ciphersuites = 'ciphersuite_list'
    #[serde(rename = "public_key_path")]
    source_public_key_path: Option<String>,
    get_source_public_key: Option<u8>,
    //   | network_namespace = 'namespace'
    //   | gtid_only = {0|1}
    #[serde(skip_deserializing, skip_serializing)]
    channel_name: Option<String>,

    // For Maraidb
    // source_gtid_pos: String,
    #[serde(rename = "use_gtid")]
    source_use_gtid: Option<UseGtidMode>,
    // https://mariadb.com/docs/server/reference/sql-statements/administrative-sql-statements/replication-statements/change-master-to#master_demote_to_slave
    //
    #[serde(rename = "demote_to_slave")]
    source_demote_to_slave: Option<u8>,
}

#[allow(unused)]
impl SourceInfo {
    pub const DEFAULT_LOG_POS: u64 = 4;
    pub const DEFAULT_HEARTBEAT_PERIOD: usize = 30_000_001_024;
    pub const DEFAULT_CONNECT_RETRY: usize = 60;
    pub const DEFAULT_RETRY_COUNT: usize = 86400;
    pub const DEFAULT_PORT: u16 = 3306;
    // pub fn new() -> Self {
    //     Self {
    //         // change_options: ChangeOptions::default(),
    //         source_host: None,
    //         source_user: None,
    //         source_password: None,
    //         source_port: None,
    //         privilege_checks_user: None,
    //         require_row_format: 0,
    //         source_log_file: "".to_owned(),
    //         source_log_pos: 4,
    //         // https://dev.mysql.com/doc/refman/8.4/en/replication-gtids-auto-positioning.html
    //         source_auto_position: None,
    //         // 30s
    //         source_heartbeat_period: 30_000_001_024,
    //         // 10s重试一次
    //         source_connect_retry: 60,
    //         // 重试次数
    //         source_retry_count: 86400,
    //         source_delay: 0,

    //         source_use_gtid: None,
    //         source_demote_to_slave: 0,
    //         channel_name: None,

    //         source_bind: "".to_owned(),
    //         ignore_server_ids: vec![],
    //         source_ssl: 0,
    //         source_ssl_ca: "".to_owned(),
    //         source_ssl_capath: "".to_owned(),
    //         source_ssl_cert: "".to_owned(),
    //         source_ssl_cipher: "".to_owned(),
    //         source_ssl_key: "".to_owned(),
    //         source_ssl_verify_server_cert: 0,

    //         source_public_key_path: "".to_owned(),
    //         get_source_public_key: 0,
    //     }
    // }

    // pub fn change_options(&self) -> &ChangeOptions {
    //     &self.change_options
    // }

    // pub fn is_changed(&self, options: ChangeOptions) -> bool {
    //     self.change_options.contains(options)
    // }

    pub fn with_source_ssl(&mut self, source_ssl: Option<u8>) {
        self.source_ssl = source_ssl;
    }

    pub fn source_ssl(&self) -> Option<u8> {
        self.source_ssl
    }

    pub fn with_source_ssl_ca(&mut self, source_ssl_ca: Option<String>) {
        self.source_ssl_ca = source_ssl_ca;
    }

    pub fn source_ssl_ca(&self) -> Option<String> {
        self.source_ssl_ca.clone()
    }

    pub fn with_source_ssl_cert(&mut self, source_ssl_cert: Option<String>) {
        self.source_ssl_cert = source_ssl_cert;
    }

    pub fn source_ssl_cert(&self) -> Option<String> {
        self.source_ssl_cert.clone()
    }

    pub fn with_source_ssl_key(&mut self, source_ssl_key: Option<String>) {
        self.source_ssl_key = source_ssl_key;
    }

    pub fn source_ssl_key(&self) -> Option<String> {
        self.source_ssl_key.clone()
    }

    pub fn with_source_ssl_verify_server_cert(
        &mut self,
        source_ssl_verify_server_cert: Option<u8>,
    ) {
        self.source_ssl_verify_server_cert = source_ssl_verify_server_cert;
    }

    pub fn source_ssl_verify_server_cert(&self) -> Option<u8> {
        self.source_ssl_verify_server_cert
    }

    pub fn with_source_host(&mut self, source_host: Option<String>) {
        self.source_host = source_host;
    }

    pub fn source_host(&self) -> Option<String> {
        self.source_host.clone()
    }

    pub fn with_source_user(&mut self, source_user: Option<String>) {
        self.source_user = source_user;
    }

    pub fn source_user(&self) -> Option<String> {
        self.source_user.clone()
    }

    pub fn with_source_password(&mut self, source_password: Option<String>) {
        if let Some(password) = source_password {
            let var = sysvars();
            self.source_password = Some(sm4_encrypt(&var.sm4_key(), &var.sm4_iv(), &password));
        }
    }

    pub fn source_password(&self) -> Option<String> {
        if let Some(password) = self.source_password.clone() {
            let var = sysvars();
            Some(sm4_decrypt(&var.sm4_key(), &var.sm4_iv(), &password))
        } else {
            None
        }
    }

    pub fn with_source_port(&mut self, source_port: Option<u16>) {
        self.source_port = source_port;
    }

    pub fn source_port(&self) -> Option<u16> {
        self.source_port
    }

    pub fn with_source_log_file(&mut self, source_log_file: Option<String>) {
        self.source_log_file = source_log_file;
    }

    pub fn source_log_file(&self) -> Option<String> {
        self.source_log_file.clone()
    }

    pub fn with_source_log_pos(&mut self, source_log_pos: Option<u64>) {
        self.source_log_pos = source_log_pos;
    }

    pub fn source_log_pos(&self) -> Option<u64> {
        self.source_log_pos
    }

    pub fn with_source_auto_position(&mut self, source_auto_position: Option<usize>) {
        self.source_auto_position = source_auto_position;
    }

    pub fn source_auto_position(&self) -> Option<usize> {
        self.source_auto_position
    }

    pub fn with_source_heartbeat_period(&mut self, source_heartbeat_period: Option<usize>) {
        self.source_heartbeat_period = source_heartbeat_period;
    }

    pub fn source_heartbeat_period(&self) -> Option<usize> {
        self.source_heartbeat_period
    }

    pub fn with_source_connect_retry(&mut self, source_connect_retry: Option<usize>) {
        self.source_connect_retry = source_connect_retry;
    }

    pub fn source_connect_retry(&self) -> Option<usize> {
        self.source_connect_retry
    }

    pub fn with_source_retry_count(&mut self, source_retry_count: Option<usize>) {
        self.source_retry_count = source_retry_count;
    }

    pub fn source_retry_count(&self) -> Option<usize> {
        self.source_retry_count
    }

    pub fn with_source_delay(&mut self, source_delay: Option<usize>) {
        self.source_delay = source_delay;
    }

    pub fn source_delay(&self) -> Option<usize> {
        self.source_delay
    }

    pub fn with_channel_name(&mut self, channel_name: Option<String>) {
        self.channel_name = channel_name;
    }

    pub fn channel_name(&self) -> Option<String> {
        self.channel_name.clone()
    }

    pub fn with_source_use_gtid(&mut self, source_use_gtid: Option<UseGtidMode>) {
        self.source_use_gtid = source_use_gtid;
    }

    pub fn source_use_gtid(&self) -> Option<UseGtidMode> {
        self.source_use_gtid.clone()
    }

    pub fn with_source_demote_to_slave(&mut self, source_demote_to_slave: Option<u8>) {
        self.source_demote_to_slave = source_demote_to_slave;
    }

    pub fn source_demote_to_slave(&self) -> Option<u8> {
        self.source_demote_to_slave
    }

    pub fn source_public_key_path(&self) -> Option<String> {
        self.source_public_key_path.clone()
    }

    pub fn with_source_public_key_path(&mut self, source_public_key_path: Option<String>) {
        self.source_public_key_path = source_public_key_path;
    }

    pub fn get_source_public_key(&self) -> Option<u8> {
        self.get_source_public_key
    }

    pub fn with_get_source_public_key(&mut self, get_source_public_key: Option<u8>) {
        self.get_source_public_key = get_source_public_key;
    }
}

#[allow(non_camel_case_types)]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
pub enum StartUntil {
    // Mariadb
    SOURCE_LOG_FILE_POS(String, u64),
    SOURCE_GTID_POS(String),

    // 跟sql_thread有关系
    // RELAY_LOG_FILE_POS(String, u64),
    // SQL_BEFORE_GTIDS(String),
    // SQL_AFTER_GTIDS(String),
    NONE,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
pub enum QueryCommand {
    Rpl(RplCommand),
    Server(ServerCommand),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
pub enum ServerCommand {
    // channel
    ShowReplicaStatus(Option<String>),
    // channel
    ShowSlaveStatus(Option<String>),
    // channel
    ShowBinaryLogs(Option<String>),
    // to, before, value, channel
    PurgeBinaryLogs(bool, bool, String, Option<String>),
}

// 支持扩充sql语法
pub fn parse_sql_ext(sql: &str) -> Result<QueryCommand> {
    log::debug!("parse_sql_ext...");
    let mut parser = Parser::new(&MySqlDialect {}).try_with_sql(sql)?;
    let mut source_info = SourceInfo::default();
    let mut key = String::new();
    let mut start_until = StartUntil::NONE;
    let mut start_unitl_log_file = String::new();
    let mut start_unitl_log_pos = 4;
    let mut open_until = false;
    let mut all = false;
    let mut channe_name: Option<String> = None;
    let mut connection_options = ConnectionOptions::default();
    let mut has_connection_options = false;

    let mut c = SupportedQuery::Unknown;
    loop {
        let token = parser.next_token();
        match token.token {
            Token::Word(Word {
                value,
                quote_style: _,
                keyword: _,
            }) => {
                let cloned_key = key.clone();
                key.push_str(&value.to_lowercase());
                match key.as_str() {
                    "changereplicationsourceto" => {
                        c = SupportedQuery::ChangeReplicationSource;
                        key.clear();
                        continue;
                    }
                    "changemasterto" => {
                        c = SupportedQuery::ChangeMaster;
                        key.clear();
                        continue;
                    }
                    "startslave" => {
                        c = SupportedQuery::StartSlave;
                        key.clear();
                        continue;
                    }
                    "startreplica" => {
                        c = SupportedQuery::StartReplica;
                        key.clear();
                        continue;
                    }
                    "stopslave" => {
                        c = SupportedQuery::StopSlave;
                        key.clear();
                        continue;
                    }
                    "stopreplica" => {
                        c = SupportedQuery::StopReplica;
                        key.clear();
                        continue;
                    }
                    "resetslave" => {
                        c = SupportedQuery::ResetSlave;
                        key.clear();
                        continue;
                    }
                    "resetreplica" => {
                        c = SupportedQuery::ResetReplica;
                        key.clear();
                        continue;
                    }
                    "resetmaster" => {
                        c = SupportedQuery::ResetMaster;
                        key.clear();
                        continue;
                    }
                    "resetsource" => {
                        c = SupportedQuery::ResetSource;
                        key.clear();
                        continue;
                    }
                    "showreplicastatus" => {
                        c = SupportedQuery::ShowReplicaStatus;
                        key.clear();
                        continue;
                    }
                    "showslavestatus" => {
                        c = SupportedQuery::ShowSlaveStatus;
                        key.clear();
                        continue;
                    }

                    "showbinarylogs" => {
                        c = SupportedQuery::ShowBinaryLogs;
                        key.clear();
                        continue;
                    }

                    "until"
                        if c == SupportedQuery::StartReplica || c == SupportedQuery::StartSlave =>
                    {
                        open_until = true;
                        key.clear();
                        continue;
                    }
                    "all"
                        if c == SupportedQuery::ResetSlave || c == SupportedQuery::ResetReplica =>
                    {
                        all = true;
                        key.clear();
                        continue;
                    }
                    _ => {}
                }

                // xxxx=Value 非数字 没有引号的情况
                match cloned_key.as_str() {
                    "master_use_gtid=" | "source_use_gtid=" => {
                        let source_use_gtid = match value.to_lowercase().as_str() {
                            "current_pos" => UseGtidMode::CurrentPos,
                            "slave_pos" | "replica_pos" => UseGtidMode::ReplicaPos,
                            _ => UseGtidMode::No,
                        };
                        source_info.with_source_use_gtid(Some(source_use_gtid));
                        key.clear();
                    }
                    _ => {}
                }
            }
            Token::Eq => {
                key.push_str("=");
            }
            Token::SingleQuotedString(value)
            | Token::DoubleQuotedString(value)
            | Token::Number(value, _) => match key.as_str() {
                "master_host=" | "source_host=" => {
                    source_info.with_source_host(Some(value));
                    key.clear();
                }
                "master_user=" | "source_user=" => {
                    source_info.with_source_user(Some(value));
                    key.clear();
                }
                "master_password=" | "source_password=" => {
                    source_info.with_source_password(Some(value));
                    key.clear();
                }
                "master_port=" | "source_port=" => {
                    source_info.with_source_port(Some(value.parse::<u16>()?));
                    key.clear();
                }
                "master_log_file=" | "source_log_file=" => {
                    source_info.with_source_log_file(Some(value.clone()));
                    start_unitl_log_file = value.clone();
                    key.clear();
                    match c {
                        SupportedQuery::StartReplica | SupportedQuery::StartSlave if open_until => {
                            start_until = StartUntil::SOURCE_LOG_FILE_POS(
                                start_unitl_log_file.clone(),
                                start_unitl_log_pos,
                            );
                            continue;
                        }
                        _ => {}
                    }
                }
                "master_log_pos=" | "source_log_pos=" => {
                    start_unitl_log_pos = value.parse::<u64>()?;
                    source_info.with_source_log_pos(Some(start_unitl_log_pos));
                    key.clear();
                    match c {
                        SupportedQuery::StartReplica | SupportedQuery::StartSlave if open_until => {
                            start_until = StartUntil::SOURCE_LOG_FILE_POS(
                                start_unitl_log_file.clone(),
                                start_unitl_log_pos,
                            );
                            continue;
                        }
                        _ => {}
                    }
                }
                "master_auto_position=" | "source_auto_position=" => {
                    source_info.with_source_auto_position(Some(value.parse::<usize>()?));
                    key.clear();
                }
                "master_heartbeat_period=" | "source_heartbeat_period=" => {
                    source_info.with_source_heartbeat_period(Some(value.parse::<usize>()?));
                    key.clear();
                }
                "master_connect_retry=" | "source_connect_retry=" => {
                    source_info.with_source_connect_retry(Some(value.parse::<usize>()?));
                    key.clear();
                }
                "master_retry_count=" | "source_retry_count=" => {
                    source_info.with_source_retry_count(Some(value.parse::<usize>()?));
                    key.clear();
                }
                "master_delay=" | "source_delay=" => {
                    source_info.with_source_delay(Some(value.parse::<usize>()?));
                    key.clear();
                }

                "master_demote_to_slave=" | "source_demote_to_slave=" => {
                    source_info.with_source_demote_to_slave(Some(value.parse()?));
                    key.clear();
                }
                "master_gtid_pos=" | "source_gtid_pos="
                    if c == SupportedQuery::StartReplica || c == SupportedQuery::StartSlave =>
                {
                    start_until = StartUntil::SOURCE_GTID_POS(value.clone());
                    key.clear();
                }
                "forchannel" => {
                    channe_name = Some(value);
                    source_info.with_channel_name(channe_name.clone());
                    key.clear();
                }
                "user=" if c == SupportedQuery::StartReplica || c == SupportedQuery::StartSlave => {
                    connection_options.user = value;
                    has_connection_options = true;
                    key.clear();
                }
                "password="
                    if c == SupportedQuery::StartReplica || c == SupportedQuery::StartSlave =>
                {
                    connection_options.password = value;
                    has_connection_options = true;
                    key.clear();
                }
                "default_auth="
                    if c == SupportedQuery::StartReplica || c == SupportedQuery::StartSlave =>
                {
                    connection_options.default_auth = value;
                    has_connection_options = true;
                    key.clear();
                }
                // ssl
                "master_ssl=" | "source_ssl=" => {
                    source_info.with_source_ssl(Some(value.parse::<u8>()?));
                    key.clear();
                }
                "master_ssl_verify_server_cert=" | "source_ssl_verify_server_cert=" => {
                    source_info.with_source_ssl_verify_server_cert(Some(value.parse::<u8>()?));
                    key.clear();
                }
                "master_ssl_ca=" | "source_ssl_ca=" => {
                    source_info.with_source_ssl_ca(Some(value));
                    key.clear();
                }
                "master_ssl_cert=" | "source_ssl_cert=" => {
                    source_info.with_source_ssl_cert(Some(value));
                    key.clear();
                }
                "master_ssl_key=" | "source_ssl_key=" => {
                    source_info.with_source_ssl_key(Some(value));
                    key.clear();
                }

                // 源端为 mysql 8.0+
                // public_key
                "master_public_key_path=" | "source_public_key_path=" => {
                    source_info.with_source_public_key_path(Some(value));
                    key.clear();
                }
                // public_key
                "get_master_public_key=" | "get_source_public_key=" => {
                    source_info.with_get_source_public_key(Some(value.parse::<u8>()?));
                    key.clear();
                }

                _ => match key.as_str() {
                    "purgebinarylogsbefore" => {
                        c = SupportedQuery::PurgeBinaryLogs(false, true, value);
                        key.clear();
                        continue;
                    }
                    "purgebinarylogsto" => {
                        c = SupportedQuery::PurgeBinaryLogs(true, false, value);
                        key.clear();
                        continue;
                    }
                    _ => {
                        log::debug!("Unknown: key: {:?}, value: {:?}", key, value);
                    }
                },
            },

            Token::Comma => {
                key.clear();
            }
            Token::EOF => {
                break;
            }
            _ => {}
        }
    }

    let rc = match c {
        SupportedQuery::PurgeBinaryLogs(to, before, value) => QueryCommand::Server(
            ServerCommand::PurgeBinaryLogs(to, before, value, channe_name),
        ),
        // change
        SupportedQuery::ChangeReplicationSource => QueryCommand::Rpl(
            RplCommand::ChangeReplicationSource(source_info, channe_name),
        ),
        SupportedQuery::ChangeMaster => {
            QueryCommand::Rpl(RplCommand::ChangeMaster(source_info, channe_name))
        }

        // start
        SupportedQuery::StartReplica => QueryCommand::Rpl(RplCommand::StartReplica(
            start_until,
            if has_connection_options {
                Some(connection_options)
            } else {
                None
            },
            channe_name,
        )),
        SupportedQuery::StartSlave => QueryCommand::Rpl(RplCommand::StartSlave(
            start_until,
            if has_connection_options {
                Some(connection_options)
            } else {
                None
            },
            channe_name,
        )),

        // stop
        SupportedQuery::StopReplica => QueryCommand::Rpl(RplCommand::StopReplica(channe_name)),
        SupportedQuery::StopSlave => QueryCommand::Rpl(RplCommand::StopSlave(channe_name)),

        // reset
        SupportedQuery::ResetSlave => QueryCommand::Rpl(RplCommand::ResetSlave(all, channe_name)),
        SupportedQuery::ResetReplica => {
            QueryCommand::Rpl(RplCommand::ResetReplica(all, channe_name))
        }

        //
        SupportedQuery::ResetMaster => QueryCommand::Rpl(RplCommand::ResetMaster),
        SupportedQuery::ResetSource => QueryCommand::Rpl(RplCommand::ResetSource),

        SupportedQuery::ShowReplicaStatus => {
            QueryCommand::Server(ServerCommand::ShowReplicaStatus(channe_name))
        }
        SupportedQuery::ShowSlaveStatus => {
            QueryCommand::Server(ServerCommand::ShowSlaveStatus(channe_name))
        }
        SupportedQuery::ShowBinaryLogs => {
            QueryCommand::Server(ServerCommand::ShowBinaryLogs(channe_name))
        }

        SupportedQuery::Unknown => {
            return Err(sqlparser::parser::ParserError::ParserError(format!("You have an error in your SQL syntax; check the manual that corresponds to your {} version for the right syntax to use near '{}' at line 1", env!("CARGO_PKG_DESCRIPTION"), sql)).into());
        }
    };

    Ok(rc)
}

#[cfg(test)]
mod tests {
    use crate::com::query::sql_ext::parse_sql_ext;

    #[test]
    pub fn test() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "
CHANGE MASTER TO
MASTER_HOST='127.0.0.1',
MASTER_USER='root',
MASTER_PASSWORD='123456',
MASTER_PORT=4410,
MASTER_USE_GTID = slave_pos
FOR CHANNEL '1234567890'",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test2() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "
STOP REPLICA
for CHANNEL '1234' ",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test3() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "
RESET REPLICA
for CHANNEL '1234' ",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test4() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "
START REPLICA  USER='abc' PASSWORD='user_pass' DEFAULT_AUTH='plugin_name' UNTIL SOURCE_LOG_FILE = 'log_name', SOURCE_LOG_POS = 4
for CHANNEL '1234' ",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test5() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "
START REPLICA USER='abc' PASSWORD='user_pass' DEFAULT_AUTH='plugin_name'
for CHANNEL '1234' ",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test6() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "purge binary logs to 'mysql-bin.000015' for CHANNEL '1234';",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test7() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "purge binary logs before '2026-03-11 07:24:05' for CHANNEL '1234';",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }

    #[test]
    pub fn test8() {
        // let rpl_com = parse_sql_ext("START REPLICA UNTIL MASTER_GTID_POS='1-1-1'").unwrap();
        let rpl_com = parse_sql_ext(
            "purge binary logs before '2026-03-11 07:24:05';",
        )
        .unwrap();
        println!("{:?}", rpl_com);
    }
}

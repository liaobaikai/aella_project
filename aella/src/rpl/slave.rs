#[allow(unused)]
use crate::{
    com::query::{
        select_func::unix_timestamp,
        sql_ext::{SourceInfo, StartUntil, UseGtidMode},
    },
    consts::MariadbSlaveCapability,
    global_locks::{
        add_process, get_process, get_slave_info, remove_token_and_process, start_rpl_slave_status,
    },
    io::{EventWriter, native::NativeEventWriter},
    mysqld::{StatusTypes, WatchCommand},
    packets::{EventTypeExt, GnoInterval, Sid},
    process::{Process, ProcessCommand},
    rpl::{
        events::{
            PreviousGtidsEvent,
            gtid_event::{MaGtid, MaGtidEvent, MaGtidListEvent},
        },
        info::SlaveInfo,
        my_dump::merge_gtid_executed_intervals,
        status::{MySQLFlags, SlaveStatus},
        write_master_info,
    },
    variable::{Variable, sysvars},
};
use anyhow::Result;
use base64::prelude::*;
use byteorder::{ByteOrder, LittleEndian};
use chrono::{Local, TimeZone, Utc};
use futures_util::StreamExt;
use libsm::sm4::{self, Mode};
use mysql_async::{
    BinlogStream, BinlogStreamRequest, ClientIdentity, Conn, IoError, OptsBuilder, ServerError,
    SslOpts,
    binlog::{
        BinlogChecksumAlg, EventFlags, EventType,
        events::{BinlogEventFooter, Event, EventData, GtidEvent},
    },
    prelude::Queryable,
};
use mysql_common::{
    binlog::BinlogFileHeader,
    io::ParseBuf,
    proto::{MyDeserialize, MySerialize},
};
#[cfg(feature = "ogr")]
use ogrcc::io::EventWriter as OgrEventWriter;
use regex::Regex;
use std::{
    borrow::Cow,
    fs::{OpenOptions, create_dir_all},
    io::Write,
    path::{Path, PathBuf},
    process::exit,
    str::FromStr,
    sync::LazyLock,
    time::Duration,
};
use tokio::{io::AsyncReadExt, sync::watch::Sender, time::Instant};
use uuid::Uuid;

#[allow(unused)]
#[derive(Debug, Clone)]
pub struct RplSemiSyncSlave {
    // 当前的半同步复制是否启用
    enabled: bool,
}

#[allow(unused)]
impl RplSemiSyncSlave {
    pub fn new(enabled: bool) -> Self {
        Self { enabled }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }
}

pub fn dump_event(
    log_basename: PathBuf,
    log_filename: &str,
    log_file_pos: u64,
    event: Event,
) -> Result<()> {
    create_dir_all(&log_basename)?;
    let filename = Path::new(&log_basename).join(&format!("{log_filename}_{log_file_pos}.dump"));
    let mut dump_file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&filename)?;
    dump_file.write_all(&BinlogFileHeader::VALUE)?;

    match event.write(mysql_async::binlog::BinlogVersion::Version4, &dump_file) {
        Ok(()) => log::info!(
            "Event {} {} dumped to {}",
            log_filename,
            log_file_pos,
            filename.display()
        ),
        Err(e) => log::error!("Event dump failed: {e}"),
    }
    dump_file.flush()?;
    Ok(())
}

/*
This is a MySQL/MariaDB slave.

Supported:
1, Compression Transactions
2, Semisynchronous replication and reply ACK to server
3, SSL session, mysql_native_password sha256_password caching_sha2_password authorization plugins
4, Multi Source sync and setting channel
5, Start with GTID or Start with log_filename and log_pos
6, Commands:
    show slave status
    show processlist
    Start unitl
7, when sync_binlog set to `1`, write transaciton one by one.
8, Binlog Event Checksum
9, MySQL Version: 5.1+, MariaDB Version: 10.+
10, Always request pos=4 when reconnecting only with tradition replication (log_recovery=1)

*/
pub struct BinlogClient<'a> {
    // 是否为半同步复制
    semi_sync: bool,
    source_info: &'a SourceInfo,

    su: StartUntil,
    is_mariadb: bool,
    master_binlog_checksum: Option<String>,
    gtid_mode: bool,
    source_server_id: usize,
    // MySQL Only
    slave_gtid_executed: Vec<Sid<'a>>,
    // Slave是否启用检查
    relay_log_checksum_alg: Option<BinlogChecksumAlg>,
    // 主库是否启用半同步复制
    rpl_semi_sync_master_enabled: bool,

    ma_gtid: MaGtid,
    channel_name: Option<String>,

    // 线程状态
    state: String,
    // 线程ID
    slave_tid: u32,
    // 异步消息处理
    async_tx: Sender<WatchCommand>,
    // 线程状态
    process: Process,
    // 全局参数
    global_variable: Variable,
    // slave_info
    slave_info: SlaveInfo,
}

pub static MARIADB_VERSION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:5.5.5-)?(\d{1,2})\.(\d{1,2})\.(\d{1,3})-MariaDB").unwrap());

// 读取文件并返回文件内容的字节
async fn read_file_bytes<'a>(
    p: Option<String>,
    err_msg: &str,
) -> Result<Option<Cow<'a, [u8]>>, std::result::Result<BinlogStream, mysql_async::Error>> {
    let content = match p {
        Some(value) if !value.trim().is_empty() => {
            match tokio::fs::OpenOptions::new().read(true).open(&value).await {
                Ok(mut file) => {
                    let mut buf = Vec::new();
                    if let Err(e) = file.read_to_end(&mut buf).await {
                        log::error!("read file {} failed: {:?}", &value, e);
                        return Err(Err(mysql_async::Error::Io(IoError::from(e))));
                    }
                    Some(buf.into())
                }
                Err(_e) => {
                    let server_err =
                        mysql_common::packets::ServerError::new(1593, None, err_msg.as_bytes());
                    return Err(Err(mysql_async::Error::Server(ServerError::from(
                        server_err,
                    ))));
                }
            }
        }
        _ => None,
    };
    Ok(content)
}

impl<'a> BinlogClient<'a> {
    const SET_GTID_VARS: &'static str =
        "SET @slave_gtid_strict_mode=0, @slave_gtid_ignore_duplicates=0";
    pub fn new(
        semi_sync: bool,
        source_info: &'a SourceInfo,
        su: StartUntil,
        channel_name: Option<String>,
        slave_tid: u32,
        async_tx: Sender<WatchCommand>,
    ) -> Self {
        let process = Process::default()
            .with_pid(slave_tid)
            .with_user("system user")
            .with_command(ProcessCommand::SlaveIO(channel_name.clone()))
            .with_time(unix_timestamp());

        Self {
            source_info,
            semi_sync,
            su,
            is_mariadb: false,
            master_binlog_checksum: None,
            gtid_mode: false,
            source_server_id: 1,
            slave_gtid_executed: Vec::new(),
            relay_log_checksum_alg: None,
            rpl_semi_sync_master_enabled: false,
            ma_gtid: MaGtid::new_fake_gtid(),
            slave_info: get_slave_info(&channel_name),
            channel_name,
            state: Default::default(),
            process,
            slave_tid,
            async_tx,
            global_variable: sysvars(),
        }
    }

    pub async fn get_binlog_stream(&mut self) -> Result<BinlogStream, mysql_async::Error> {
        let time_zone = Local::now()
            .timezone()
            .offset_from_utc_datetime(&Utc::now().naive_utc());
        log::info!("SET time_zone = '{}'", time_zone);
        let mut init_sql: Vec<String> = vec![format!("SET time_zone = '{}'", time_zone)];
        let source_heartbeat_period = match self.source_info.source_heartbeat_period() {
            Some(value) => value,
            None => {
                log::info!(
                    "The heartbeat-period is unset, default set to {}",
                    SourceInfo::DEFAULT_HEARTBEAT_PERIOD
                );
                SourceInfo::DEFAULT_HEARTBEAT_PERIOD
            }
        };
        if source_heartbeat_period > 0 {
            init_sql.push(format!(
                "SET @master_heartbeat_period={}",
                source_heartbeat_period
            ));
        }

        if self.semi_sync {
            init_sql.push("SET @rpl_semi_sync_replica = 1, @rpl_semi_sync_slave = 1".to_owned());
        }

        log::debug!("get_binlog_stream::init_sql: {:?}", init_sql);

        let ssl_opts = if self.source_info.source_ssl().unwrap_or_default() == 0 {
            SslOpts::default().with_danger_accept_invalid_certs(
                self.source_info
                    .source_ssl_verify_server_cert()
                    .unwrap_or_default()
                    == 0,
            )
        } else {
            let mut root_certs = Vec::new();
            match read_file_bytes(
                self.source_info.source_ssl_ca(),
                "Fatal error: SSL Ca file open failed",
            )
            .await
            {
                Ok(value) => {
                    root_certs.push(value.unwrap_or_default().to_vec().into());
                }
                Err(e) => {
                    return e;
                }
            };

            let mut ssl_key_bytes = Vec::new();
            match read_file_bytes(
                self.source_info.source_ssl_key(),
                "Fatal error: SSL Key file open failed",
            )
            .await
            {
                Ok(value) => {
                    if let Some(data) = value {
                        ssl_key_bytes = data.into();
                    }
                }
                Err(e) => {
                    return e;
                }
            };

            let mut ssl_cert_bytes = Vec::new();
            match read_file_bytes(
                self.source_info.source_ssl_cert(),
                "Fatal error: SSL Cert file open failed",
            )
            .await
            {
                Ok(value) => {
                    if let Some(data) = value {
                        ssl_cert_bytes = data.into();
                    }
                }
                Err(e) => {
                    return e;
                }
            };

            SslOpts::default()
                .with_root_certs(root_certs)
                .with_client_identity(Some(ClientIdentity::new(
                    ssl_cert_bytes.into(),
                    ssl_key_bytes.into(),
                )))
        };

        // mysql_async:0.37.0 已支持

        // let mut public_key = None;
        // match read_file_bytes(
        //     self.source_info.source_public_key_path(),
        //     "Fatal error: Public key file open failed",
        // )
        // .await
        // {
        //     Ok(value) => {
        //         if let Some(bytes) = value {
        //             public_key = Some(bytes.into())
        //         }
        //     }
        //     Err(value) => return value,
        // };

        let server_port = self
            .source_info
            .source_port()
            .unwrap_or(SourceInfo::DEFAULT_PORT);
        let user = self.source_info.source_user().unwrap_or_default();
        let host = self.source_info.source_host().unwrap_or_default();

        log::info!("Connecting to {}@{}:{}...", user, host, server_port);

        let opts = OptsBuilder::default()
            .ssl_opts(ssl_opts)
            .ip_or_hostname(host.clone())
            .user(self.source_info.source_user())
            .pass(self.source_info.source_password())
            .max_allowed_packet(Some(self.global_variable.max_allowed_packet()))
            .tcp_port(server_port)
            .init(init_sql)
            // mysql_async:0.37.0 已支持
            //.public_key(public_key)  
            // .get_server_public_key(self.source_info.get_source_public_key() >= Some(1))  // 这个驱动mysql_async:0.37.0默认支持，设置不设置意义不大
            .server_key_path(self.source_info.source_public_key_path().map(|s| Path::new(&s).to_path_buf()));

        let mut conn = Conn::new(opts).await?;
        log::debug!("conn: {:?}", conn);

        // 检查是否为mariadb
        let version: String = match conn.query_first("SELECT @@version").await? {
            Some(value) => value,
            None => {
                let server_err = mysql_common::packets::ServerError::new(
                    0000,
                    None,
                    "Fatal error: query server version failed".as_bytes(),
                );
                let err = mysql_async::Error::Server(ServerError::from(server_err));
                return Err(err);
            }
        };
        self.source_server_id = match conn.query_first("SELECT @@server_id").await? {
            Some(value) => value,
            None => {
                let server_err = mysql_common::packets::ServerError::new(
                    0000,
                    None,
                    "Fatal error: query server_id failed".as_bytes(),
                );
                let err = mysql_async::Error::Server(ServerError::from(server_err));
                return Err(err);
            }
        };

        // Master_server_id 和 Slave_server_id 一样
        if self.source_server_id == self.global_variable.server_id() {
            let server_err = mysql_common::packets::ServerError::new(1593, None, "Fatal error: The slave I/O thread stops because master and slave have equal MySQL server ids; these ids must be different for replication to work".as_bytes());
            let err = mysql_async::Error::Server(ServerError::from(server_err));
            return Err(err);
        }
        self.slave_info
            .with_source_server_id(self.source_server_id as u32);

        self.master_binlog_checksum =
            match conn.query_first("SELECT @@global.binlog_checksum").await {
                Ok(value) => {
                    if let Err(_) = conn
                        .query_drop("SET @master_binlog_checksum= @@global.binlog_checksum")
                        .await
                    {}
                    value
                }
                Err(_) => None,
            };

        self.rpl_semi_sync_master_enabled = match conn
            .query_first("SELECT @@global.rpl_semi_sync_master_enabled")
            .await
        {
            Ok(value) if value == Some("1".to_owned()) => true,
            Err(_) => {
                match conn
                    .query_first("SELECT @@global.rpl_semi_sync_source_enabled")
                    .await
                {
                    Ok(value) if value == Some("1".to_owned()) => true,
                    _ => false,
                }
            }
            _ => false,
        };

        self.is_mariadb = MARIADB_VERSION_RE.is_match(&version);
        let pos = self
            .source_info
            .source_log_pos()
            .unwrap_or(SourceInfo::DEFAULT_LOG_POS);
        let log_filename = self.source_info.source_log_file().unwrap_or_default();

        let request = if self.is_mariadb {
            self.slave_info.with_mysql_flags(MySQLFlags::MariaDB);
            let version = conn.server_version();
            log::info!(
                "Connected to {}@{}:{}, MariaDB Server {}.{}.{}",
                &user,
                &host,
                server_port,
                version.0,
                version.1,
                version.2
            );
            if version >= (10, 0, 1) {
                // 默认开启gtid
                self.gtid_mode = true;

                // 断开连接后如何准确的读取到binlog日志呢？
                // 当RPL_STATUS中的source_server_id和 server_id不一样的时候，需要通过GTID开始；否则默认通过FILE_POS开始。
                //
                conn.query_drop(format!(
                    "SET @mariadb_slave_capability={}",
                    MariadbSlaveCapability::MARIA_SLAVE_CAPABILITY_GTID as u8,
                ))
                .await?;

                let source_server_id = self.slave_info.source_server_id();
                if let Some(source_use_gtid) = self.source_info.source_use_gtid() {
                    match source_use_gtid {
                        // change master to ... master_use_gtid=current_pos
                        UseGtidMode::CurrentPos => {
                            // gtid_current_pos 和 gtid_slave_pos 是一样的，没有做特殊处理，在原生数据库中，这两个会有区别
                            let gtid_current_pos = self.slave_info.gtid_current_pos().clone();
                            ma_start_with_gtid(&mut conn, gtid_current_pos).await?;
                        }

                        // change master to ... master_use_gtid=slave_pos
                        UseGtidMode::ReplicaPos => {
                            let gtid_slave_pos = self.slave_info.gtid_slave_pos().clone();
                            // 应该只有在 sysvar::gtid_slave_pos 和 rpl::gtid_slave_pos 不同时才需要:
                            //   中途停止slave但未修改sysvar::gtid_slave_pos时,再启动应该以File_pos为准
                            //   如有修改sysvar::gtid_slave_pos则以sysvar::gtid_slave_pos为准
                            let rpl_gtid_slave_pos = self.slave_info.gtid_slave_pos().clone();

                            // 方案1：参数配置为空
                            if gtid_slave_pos.is_empty() {
                                if !rpl_gtid_slave_pos.is_empty()
                                    && source_server_id != self.source_server_id as u32
                                {
                                    // 重启方案
                                    ma_start_with_gtid(&mut conn, rpl_gtid_slave_pos).await?;
                                }
                            } else {
                                let slave_pos = if rpl_gtid_slave_pos != gtid_slave_pos {
                                    // 通过set 命令设置/变更 gtid_slave_pos
                                    gtid_slave_pos
                                } else {
                                    // 源被切换了。
                                    // 这时需要通过gtid_slave_pos来开始
                                    rpl_gtid_slave_pos
                                };
                                ma_start_with_gtid(&mut conn, slave_pos).await?;
                            }
                        }
                        // change master to ... master_use_gtid=no(default)
                        UseGtidMode::No => { /* Nothing to do */ }
                    }
                } else {
                    //
                    // 未知类型，需要更新内存和刷新到 master.info文件
                    self.slave_info
                        .source_info_mut()
                        .with_source_use_gtid(Some(UseGtidMode::No));

                    write_master_info(
                        self.slave_info.source_info().clone(),
                        self.channel_name.clone(),
                    )
                    .await;
                }
            } else {
                // 不支持
                let server_err = mysql_common::packets::ServerError::new(
                    0000,
                    None,
                    "Fatal error: Not supported MariaDB version.".as_bytes(),
                );
                let err = mysql_async::Error::Server(ServerError::from(server_err));
                return Err(err);
            }

            // https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/5-replica-registration
            // GTID Mode:
            //
            // SELECT UNIX_TIMESTAMP();
            // SHOW VARIABLES LIKE 'SERVER_ID';
            // SET @master_heartbeat_period= 30000001024;
            // SET @master_binlog_checksum= @@global.binlog_checksum;
            // SELECT @master_binlog_checksum;
            // SET @mariadb_slave_capability=4;
            // SELECT @@GLOBAL.gtid_domain_id;
            // SET @slave_connect_state='0-10201-9868';
            // SET @slave_gtid_strict_mode=0;
            // SET @slave_gtid_ignore_duplicates=0;

            // 总是从4开始，从头开始取
            let pos = if self.global_variable.log_recovery() {
                4
            } else {
                pos
            };

            BinlogStreamRequest::new(self.global_variable.server_id() as u32)
                .with_filename(log_filename.as_bytes())
                .with_pos(pos)
                .with_port(self.global_variable.port())
                .with_hostname(self.global_variable.version_comment().as_bytes())
        } else {
            self.slave_info.with_mysql_flags(MySQLFlags::MySQL);
            let version = conn.server_version();
            log::info!(
                "Connected to {}@{}:{}, MySQL Server {}.{}.{}",
                &user,
                &host,
                server_port,
                version.0,
                version.1,
                version.2
            );
            // SELECT UNIX_TIMESTAMP()
            // SELECT @@GLOBAL.SERVER_ID
            // SET @master_heartbeat_period= 30000001024
            // SET @master_binlog_checksum= @@global.binlog_checksum
            // SELECT @master_binlog_checksum
            // SELECT @@GLOBAL.GTID_MODE
            // SELECT @@GLOBAL.SERVER_UUID
            // SET @slave_uuid= 'b63e3b14-a51a-11f0-aa14-dacd99e2b2cb'
            // 查询GTID_MODE
            self.gtid_mode = match conn.query_first("SELECT @@GLOBAL.GTID_MODE").await {
                Ok(value) if value == Some("ON".to_owned()) => true,
                _ => false,
            };

            if let Ok(value) = conn.query_first("SELECT @@GLOBAL.SERVER_UUID").await {
                let value: Option<String> = value;

                match value {
                    Some(uuid_value) => {
                        self.slave_info.with_source_uuid(uuid_value);
                    }
                    None => {}
                }
            }

            let version = conn.server_version();

            // 如果server_id变更了，则需要通过GTID来获取日志
            if version >= (5, 6, 0) && self.source_info.source_auto_position() > Some(0) {
                // With Gtid
                let gtid_executed = self.slave_info.slave_gtid_executed();

                let mut request_gtid_set = Vec::new();
                for gtid in gtid_executed.iter() {
                    let sid = match mysql_common::packets::Sid::from_str(&gtid.trim()) {
                        Ok(sid) => sid,
                        Err(e) => {
                            log::error!("Fatal error: Executed_Gtid_Set format error, {:?}", e);
                            let server_err = mysql_common::packets::ServerError::new(
                                0000,
                                None,
                                "Fatal error: Executed_Gtid_Set format error".as_bytes(),
                            );
                            let err = mysql_async::Error::Server(ServerError::from(server_err));
                            return Err(err);
                        }
                    };
                    request_gtid_set.push(sid);
                }

                self.slave_gtid_executed = gtid_executed
                    .iter()
                    .map(|s| Sid::from_str(s.trim()).unwrap())
                    .collect();

                log::info!(
                    "GTID registration: the requested Executed_Gtid_Set '{}'",
                    gtid_executed.join(", ")
                );
                BinlogStreamRequest::new(self.global_variable.server_id() as u32)
                    .with_gtid()
                    .with_gtid_set(request_gtid_set)
                    .with_port(self.global_variable.port())
                    .with_hostname(self.global_variable.version_comment().as_bytes())
            } else {
                // No Gtid
                self.slave_info
                    .source_info_mut()
                    .with_source_auto_position(Some(0));

                // 总是从4开始，从头开始取
                let pos = if self.global_variable.log_recovery() {
                    4
                } else {
                    pos
                };

                BinlogStreamRequest::new(self.global_variable.server_id() as u32)
                    .with_filename(log_filename.as_bytes())
                    .with_pos(pos)
                    .with_port(self.global_variable.port())
                    .with_hostname(self.global_variable.version_comment().as_bytes())
            }
        };

        conn.get_binlog_stream(self.is_mariadb, request).await
    }

    // 更新gtid_executed，如果分段变连续，也要合并，比如
    // 66d40f4c-a581-11f0-a509-0242ac110004:1-19:20-24:25-27 需要合并为 66d40f4c-a581-11f0-a509-0242ac110004:1-27
    fn update_slave_gtid_executed(
        &mut self,
        sid: [u8; GtidEvent::ENCODED_SID_LENGTH],
        gno: u64,
    ) -> Result<()> {
        if self.slave_gtid_executed.is_empty() {
            // 如果是空的话，需要自己生成
            let sid = Sid::new(sid).with_interval(GnoInterval::new(gno, gno + 1));
            self.slave_gtid_executed.push(sid);
            return Ok(());
        }

        let mut is_match_uuid = false;
        for gtid in self.slave_gtid_executed.iter_mut() {
            if gtid.uuid() == sid {
                is_match_uuid = true;
                // GTID可以通过`set @@gtid_next`配置不连续的Gno
                // 因此暂时无法验证GTID是否有效
                let mut is_match_range = false;
                // 范围
                let mut intervals = gtid.intervals().to_vec();
                for intv in intervals.iter_mut() {
                    if intv.end() == gno {
                        // 连续的GNO
                        is_match_range = true;
                        intv.with_end(intv.end() + 1);
                    }
                }

                // 分段
                if !is_match_range {
                    intervals.push(GnoInterval::new(gno, gno + 1));
                }
                gtid.with_intervals(intervals);
            }
        }

        if !is_match_uuid {
            // 没有对应的UUID的话，需要新增
            self.slave_gtid_executed
                .push(Sid::new(sid).with_interval(GnoInterval::new(gno, gno + 1)));
        }
        log::trace!("slave_gtid_executed: {:?}", self.slave_gtid_executed);
        Ok(())
    }

    // 每次更新状态都需要新构造一个SlaveStatus
    // 更新状态
    fn new_slave_status(&self, end_log_pos: u64, log_filename: &str) -> Vec<u8> {
        let chan = self.channel_name.clone().unwrap_or_default();

        let ss = if self.is_mariadb {
            // MariaDB
            SlaveStatus::new_ma_status(
                self.slave_info.status(),
                self.ma_gtid.clone(),
                self.source_server_id as u32,
                end_log_pos,
                log_filename.as_bytes(),
                chan.as_bytes(),
            )
        } else {
            // MySQL
            SlaveStatus::new_my_status(
                self.slave_info.status(),
                PreviousGtidsEvent::new(self.slave_gtid_executed.clone()),
                self.source_server_id as u32,
                if self.slave_info.source_uuid().is_empty() {
                    None
                } else {
                    Some(self.slave_info.source_uuid().clone())
                },
                end_log_pos,
                log_filename.as_bytes(),
                chan.as_bytes(),
            )
        };
        let mut raw = Vec::new();
        ss.serialize(&mut raw);
        raw
    }

    // 写状态信息
    fn watch_for_status(&mut self, raw: Option<Vec<u8>>) {
        self.slave_info.with_state(self.state.clone());
        if let Err(e) = self.async_tx.send(WatchCommand::UpdateSlave(
            self.channel_name.clone(),
            raw,
            self.slave_info.clone(),
            self.process.clone(),
        )) {
            log::error!("slave::watch_for_status failed, {:?}", e);
        }
    }

    // 更新状态为Waiting
    fn update_slave_state_to_waiting(&mut self) {
        self.state = "Waiting for master to send event".to_owned();
    }

    pub async fn start(&mut self) -> Result<(), mysql_async::Error> {
        let mut binlog_stream = self.get_binlog_stream().await?;

        let mut log_filename = self
            .slave_info
            .source_info()
            .source_log_file()
            .unwrap_or_default();

        let log_file_pos = self
            .slave_info
            .source_info()
            .source_log_pos()
            .unwrap_or(SourceInfo::DEFAULT_LOG_POS);

        let server_port = self
            .source_info
            .source_port()
            .unwrap_or(SourceInfo::DEFAULT_PORT);

        let user = self.source_info.source_user().unwrap_or_default();
        let host = self.source_info.source_host().unwrap_or_default();

        log::info!(
            "Slave I/O thread: Start asynchronous replication to master '{}@{}:{}' in log '{}' at position {}",
            user,
            host,
            server_port,
            log_filename,
            log_file_pos
        );

        // FileFormat: {source_server_id}_{source_filename}
        // let (mut binlog_file, mut file_size) = index
        //     .rotate(self.source_server_id, &log_filename, &self.global_variable)
        //     .await
        //     .unwrap();
        //

        // let mut recorder: Box<dyn EventWriter> = Box::new(
        //     EventWriter::new_dummy_writer(),
        // );

        // if cfg!(feature = "ogr") {
        //     ogrcc::ogr_test().await?;
        // } else {

        // }

        #[cfg(not(feature = "ogr"))]
        let mut recorder = {
            NativeEventWriter::new(
                &self.global_variable.log_bin_index(),
                self.channel_name.clone().unwrap_or_default(),
                self.global_variable.log_recovery(),
                self.global_variable.binlog_expire_logs_auto_purge(),
                self.global_variable.binlog_expire_logs_seconds(),
                self.global_variable.binlog_file_cache_size(),
                0,
            )
            .await
        };

        // let vfs;
        #[cfg(feature = "ogr")]
        let mut recorder = {
            use ogrcc::io::writer::HWoGREventWriter;

            let (hw_ogr_addr, hw_ogr_vfs_id) = match self
                .global_variable
                .log_bin_basename()
                .trim()
                .split_once("/")
            {
                Some((addr, vfs_id)) => (addr, vfs_id),
                None => {
                    log::error!(
                        "Invalid log_bin_basename=`{}` format, expect `${{HW_OGR_ADDR}}/${{HW_OGR_VFS_ID}}`",
                        self.global_variable.log_bin_basename()
                    );
                    return Err(mysql_async::Error::Other(
                        "Invalid log_bin_basename format, expect `${HW_OGR_ADDR}/${HW_OGR_VFS_ID}`"
                            .into(),
                    ));
                }
            };

            // 只取文件名部分
            let index_file_path = Path::new(self.global_variable.log_bin_index());
            let index_file_name = match index_file_path.file_name() {
                Some(name) => name.to_string_lossy().to_string(),
                None => {
                    log::error!(
                        "Invalid log_bin_index path: {}",
                        self.global_variable.log_bin_index()
                    );
                    return Err(mysql_async::Error::Other(
                        "Invalid log_bin_index path".into(),
                    ));
                }
            };

            let recorder = match HWoGREventWriter::new(
                self.global_variable
                    .ogr_client_log_path()
                    .as_ref()
                    .unwrap_or(&"./logs".to_string()),
                hw_ogr_addr,
                hw_ogr_vfs_id,
                &index_file_name,
                &self.channel_name.clone().unwrap_or_default(),
                self.global_variable.log_recovery(),
                false,
                "slave",
                self.global_variable.ogr_connect_retry.unwrap_or(60),
                self.global_variable.ogr_error_retry.unwrap_or(30),
                self.global_variable.ogr_retry_count.unwrap_or(10),
            )
            .await
            {
                Ok(rec) => rec,
                Err(e) => {
                    log::error!("external writer init failed: {}", e);
                    return Err(mysql_async::Error::Other(
                        anyhow::anyhow!("external writer init failed: {}", e).into(),
                    ));
                }
            };

            self.process = self
                .process
                .clone()
                .with_info(&format!("Connected oGRecorder Server {}", hw_ogr_addr));

            recorder
        };

        self.watch_for_status(None);

        // 是否为伪造的rotate_event
        // 首次连接获取binlog事件流的时候，会产生一个假的事件
        // 而且这个事件比FORMAT_DESCRIPTION_EVENT还要早
        let mut fake_rotate_event = true;
        let mut end_log_pos: u64;
        let mut gtid = String::new();
        let mut cloned_gtid = String::new();
        let mut last_gtid = String::new();
        let mut buffer = Vec::new();

        // 添加 IO_thread 线程信息
        add_process(self.slave_tid, self.process.clone());

        // 更新 ss 状态，如果 kill了，然后再通过 start 启动，状态需要变更会 running 状态
        start_rpl_slave_status(&self.channel_name);

        self.state = "Requesting binlog dump".to_owned();
        self.watch_for_status(None);

        // 多少个事件提交一次
        let sync_binlog = self.global_variable.sync_binlog();
        // 事务计数
        let mut trans = 0;

        // 是否跳过开头的事件，主要避免当程序异常重启时，开头的事件会再次写入binlog
        // 开头的事件有：0x0f -> 0xa3 -> 0xa1
        let mut skip_prelude = false;
        //
        //
        // 网络断开后，感知不到，直接hang死了。
        // 加上一个读事件超时的功能，因为默认有心跳事件，超过这个心跳的事件，则代表读取不到数据了。
        // 心跳事件
        // 加1秒
        let source_heartbeat_period = self
            .source_info
            .source_heartbeat_period()
            .unwrap_or(SourceInfo::DEFAULT_HEARTBEAT_PERIOD)
            + 1_000_000_000;
        let timeout_duration = Duration::from_nanos(source_heartbeat_period as u64);
        let enable_binlog_checksum = self.master_binlog_checksum == Some("CRC32".to_owned());

        // 静默日志，就是不打印info日志
        let silent = self.global_variable.silent();
        // 只打印显示一次半同步复制情况
        let mut first_show_semi_sync_status = false;
        // 只有首次连接的时候，才会存在文件名后有crc校验码
        let mut first_enable_binlog_checksum = self.is_mariadb;
        // 最后一次event timestamp
        let mut last_event_timestamp = 0;
        // 如果last_event_timestamp和当前事件的event timestamp没有差异的话，那behind也不用变化，否则会影响性能
        let mut behind = 0;
        let mut db_time = String::new();

        // 当前的binlog大小
        let mut may_file_size = 0;
        let mut start_time = Instant::now();

        // 是否已经将启动状态发送
        let mut started = false;

        // 是否覆盖整个文件
        let log_recovery = self.global_variable.log_recovery();

        // 是否为第一次rotate_event
        let mut is_first_rotate_event = true;

        // 计算io耗时
        let mut write_io_wait = Instant::now().elapsed();
        loop {
            let event = match tokio::time::timeout(timeout_duration, binlog_stream.next()).await {
                Ok(Some(ev)) => ev,
                Ok(None) => continue,
                Err(_) => {
                    // timeout
                    self.state =
                        "Waiting to reconnect after a failed binlog dump request".to_owned();
                    self.watch_for_status(None);

                    let msg = format!(
                        "The slave I/O thread read event timeout ({} ms), exit",
                        timeout_duration.as_millis()
                    );
                    remove_token_and_process(self.slave_tid);
                    return Err(mysql_async::Error::Other(msg.into()));
                }
            };

            let event = event?;

            // 是否已经发送startslave状态
            if !started {
                started = true;

                self.slave_info.with_state(self.state.clone());
                self.slave_info.add_status(StatusTypes::SLAVE_IO_RUNNING);
                self.slave_info.with_last_io_errno(0);
                self.slave_info.with_last_io_error(String::new());

                if let Err(e) = self.async_tx.send(WatchCommand::StartSlave(
                    self.channel_name.clone(),
                    self.slave_info.clone(),
                )) {
                    log::error!("async_tx send failed, {}", e);
                }
                // 避免刷的太快，冲掉消息
                tokio::time::sleep(Duration::from_millis(100)).await;
            }

            let header = event.header();
            let event_type = header.event_type_raw();
            end_log_pos = header.log_pos() as u64;
            // 可能不是真正的文件大小
            may_file_size += header.event_size();

            if event_type == EventType::FORMAT_DESCRIPTION_EVENT as u8 {
                fake_rotate_event = false;
                let ev = match event.read_data()?.unwrap() {
                    EventData::FormatDescriptionEvent(ev) => ev,
                    _ => continue,
                };
                if let Ok(checksum_alg) = ev.footer().get_checksum_alg() {
                    self.relay_log_checksum_alg = checksum_alg;
                }

                // 如果从头覆盖写，则不需要跳过前奏事件
                if !log_recovery && recorder.file_size() > BinlogFileHeader::VALUE.len() as u64 {
                    // 上次的文件接着写,可以跳过这个事件
                    if !silent {
                        log::info!(
                            "Event 0x{:02x} at {} {}, skip prelude.",
                            event_type,
                            log_filename,
                            end_log_pos,
                        );
                    }

                    skip_prelude = true;
                    self.update_slave_state_to_waiting();
                    continue;
                }
            } else if skip_prelude
                && (event_type == EventTypeExt::BINLOG_CHECKPOINT_EVENT as u8
                    || event_type == EventType::PREVIOUS_GTIDS_EVENT as u8)
            {
                if event_type == EventType::PREVIOUS_GTIDS_EVENT as u8 {
                    let pge = PreviousGtidsEvent::deserialize((), &mut ParseBuf(&event.data()))?;
                    log::debug!("PreviousGtidsEvent: {:?}", pge);
                }
                // 跳过前奏事件
                if !silent {
                    log::info!(
                        "Event 0x{:02x} at {} {}, skip prelude.",
                        event_type,
                        log_filename,
                        end_log_pos,
                    );
                }
                self.update_slave_state_to_waiting();
                continue;
            } else if event_type == EventType::HEARTBEAT_EVENT as u8 {
                // https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/heartbeat_log_event
                log::debug!("Heartbeat event...");
                // 如果心跳事件超过10秒，则应该退出
                if get_process(self.slave_tid).is_some() {
                    // 如果被kill掉，会话信息就没有了。
                    self.update_slave_state_to_waiting();
                }

                #[cfg(feature = "ogr")]
                if let Err(e) = recorder.heartbeat().await {
                    log::error!("OGR heartbeat failed: {}", e);

                    if let Some(e2) = e.downcast_ref::<std::io::Error>() {
                        if e2.kind() == std::io::ErrorKind::ConnectionAborted {
                            let intv = self.global_variable.ogr_connect_retry.unwrap_or(60) as u64;
                            for _ in 0..=self.global_variable.ogr_retry_count.unwrap_or(10) {
                                log::info!("HWoGREventWriter connection aborted, reset ogr.");
                                if let Err(e2) = recorder.reset_ogr().await {
                                    log::error!(
                                        "reset_ogr failed: {}, retry after {} seconds..",
                                        e2,
                                        intv
                                    );
                                    tokio::time::sleep(Duration::from_secs(intv)).await;
                                    continue;
                                } else {
                                    // success
                                    break;
                                }
                            }
                        }
                    }
                } else {
                    // 刷新一下缓冲区数据（如果有数据的话）
                    recorder.flush().await?;
                }
                continue;
            } else if event_type == EventType::ROTATE_EVENT as u8 {
                let ev = match event.read_data()?.unwrap() {
                    EventData::RotateEvent(ev) => ev,
                    _ => continue,
                };
                if fake_rotate_event
                    || ev.is_fake()
                    || header.flags() == EventFlags::LOG_EVENT_ARTIFICIAL_F
                {
                    if !silent {
                        log::debug!("Fake ROTATE event, skip.");
                    }
                    // 假事件用来切换文件

                    // https://github.com/blackbeam/mysql_async/issues/189
                    if log::log_enabled!(log::Level::Trace) {
                        log::trace!("Event data: {:?}", ev);
                    }
                    //
                    // https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/fake-rotate_event
                    // 重启恢复后,不应该切换文件,因为源端的数据库还是用的原文件名
                    // 请求的文件名和当前的文件名一样,那就不用切文件
                    let name_raw = if self.is_mariadb {
                        // https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/fake-rotate_event
                        if enable_binlog_checksum && first_enable_binlog_checksum {
                            first_enable_binlog_checksum = false;
                            &ev.name_raw()
                                [0..ev.name_raw().len() - BinlogEventFooter::BINLOG_CHECKSUM_LEN]
                        } else {
                            ev.name_raw()
                        }
                    } else {
                        // 测试了Mysql5.7.34版本，主库  `master_binlog_checksum` == `CRC32` 这种 场景应该是要生效的，但是不生效
                        // sql/rpl_slave.cc: queue_event
                        //      case binary_log::ROTATE_EVENT:
                        ev.name_raw()
                    };

                    let filename = String::from_utf8_lossy(name_raw).to_string();

                    // 当前的文件名和请求的文件名不一样
                    // log_filename.is_empty() 不是通过GTID请求
                    if !is_first_rotate_event {
                        recorder.flush().await?;

                        // 计算速度
                        let kb = may_file_size.div_ceil(1024) as u64;
                        let elapsed = start_time.elapsed().as_secs();

                        #[cfg(not(feature = "ogr"))]
                        log::info!(
                            "Estimated speed: {} KB/s, file: {}, elapsed: {}s, write: {}s",
                            if elapsed > 0 {
                                kb.div_ceil(elapsed)
                            } else {
                                kb
                            },
                            log_filename,
                            elapsed,
                            write_io_wait.as_secs()
                        );

                        #[cfg(feature = "ogr")]
                        {
                            let secs = if let Some(writer) = &mut recorder.writer_mut() {
                                match writer.write_io_wait().await {
                                    Ok(v) => v,
                                    Err(e) => {
                                        log::error!("writer get write_io_wait failed, {}", e);
                                        0
                                    }
                                }
                            } else {
                                log::error!("writer get write_io_wait failed, writer is none");
                                0
                            };
                            log::info!(
                                "Estimated speed: {} KB/s, file: {}, elapsed: {}s, io-wait: {}s, write: {}s",
                                if elapsed > 0 {
                                    kb.div_ceil(elapsed)
                                } else {
                                    kb
                                },
                                log_filename,
                                elapsed,
                                secs,
                                write_io_wait.as_secs()
                            );
                        }

                        start_time = Instant::now();
                        may_file_size = 0;
                    } else {
                        is_first_rotate_event = false;
                    }

                    recorder.rotate(self.source_server_id, &filename).await?;
                    log_filename = filename;

                    if ev.position() > 4 {
                        // 不完整的文件
                        if !silent {
                            log::info!("Switch to {} {}", log_filename, ev.position());
                        }
                    } else {
                        if !silent {
                            log::info!("Rotated log to {} {}", log_filename, ev.position());
                        }
                    }

                    // 下个文件就不要跳过了
                    skip_prelude = false;
                    self.update_slave_state_to_waiting();

                    // 重新计算IO_wait
                    write_io_wait = Instant::now().elapsed();
                    continue;
                }

                // 下一个有可能是fake_rotate_event
                fake_rotate_event = true;
            } else if event_type == EventTypeExt::GTID_LIST_EVENT as u8 {
                // https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/fake-gtid_list-event
                // This event is sent by master server to the registering replica.
                // It is sent only once, after the Format Description Event.
                // The fake GTID_LIST event is not written in the binlog file.
                // It's created by the master and sent to newly connected replica before any "real" binlog event.
                let gtid_list_event =
                    MaGtidListEvent::deserialize((), &mut ParseBuf(&event.data()))?;
                log::debug!("gtid_list_event:header: {:?}", header);
                log::debug!("gtid_list_event: {:?}", gtid_list_event);
                if header.timestamp() == 0 && header.flags() == EventFlags::LOG_EVENT_ARTIFICIAL_F {
                    // Fake GTID_LIST event
                    if !silent {
                        log::debug!(
                            "Fake Event 0x{:02x} at {} {}, skip.",
                            event_type,
                            log_filename,
                            end_log_pos,
                        );
                    }
                    self.update_slave_state_to_waiting();
                    continue;
                }

                if skip_prelude {
                    if !silent {
                        log::info!(
                            "Event 0x{:02x} at {} {}, skip prelude.",
                            event_type,
                            log_filename,
                            end_log_pos,
                        );
                    }
                    self.update_slave_state_to_waiting();
                    continue;
                }
                // https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/gtid_list_event
                // continue;
            } else if event_type == EventTypeExt::GTID_EVENT as u8 {
                // Mariadb GTID EVENT ONLY
                let gtid_event = MaGtidEvent::deserialize((), &mut ParseBuf(&event.data()))?;
                gtid.push_str(&format!(
                    "{}-{}-{}",
                    gtid_event.domain_id(),
                    header.server_id(),
                    gtid_event.sequence_id()
                ));
                self.ma_gtid = MaGtid::new(
                    gtid_event.domain_id(),
                    header.server_id(),
                    gtid_event.sequence_id(),
                );
                //
                last_gtid.clear();
                last_gtid.push_str(&cloned_gtid);
                cloned_gtid = gtid.clone();
            } else if event_type == EventType::GTID_EVENT as u8 {
                // MySQL ONLY with gtid_mode=ON
                //
                // The Bugs: bytes remaining on stream while reading mysql_common::binlog::events::gtid_event::GtidEvent
                let gtid_event = match event.read_data()?.unwrap() {
                    EventData::GtidEvent(ev) => ev,
                    _ => continue,
                };
                //
                if log::log_enabled!(log::Level::Trace) {
                    log::trace!("gtid_event: {:?}", gtid_event);
                }
                gtid.push_str(&format!(
                    "{}:{}",
                    Uuid::from_bytes(gtid_event.sid()).to_string(),
                    gtid_event.gno()
                ));
                //
                last_gtid.clear();
                last_gtid.push_str(&cloned_gtid);
                cloned_gtid = gtid.clone();

                // 更新
                if let Err(_) = self.update_slave_gtid_executed(gtid_event.sid(), gtid_event.gno())
                {
                    log::error!(
                        "Fatal error: Invalid GTID event at {} {}",
                        log_filename,
                        end_log_pos
                    );
                    let server_err = mysql_common::packets::ServerError::new(
                        0000,
                        None,
                        "Fatal error: Invalid GTID event".as_bytes(),
                    );
                    let err = mysql_async::Error::Server(ServerError::from(server_err));
                    return Err(err);
                }
            }

            if header.timestamp() != last_event_timestamp {
                db_time = Utc
                    .timestamp_opt(header.timestamp() as i64, 0)
                    .unwrap()
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string();

                // 如果header.timestamp()不变的话，那就不需要重新计算（主要是数据量大的时候，会影响性能）
                behind = unix_timestamp() as i32 - header.timestamp() as i32;
            }

            // Checksum
            // 是否需要判断checksum的条件应该来源于FDE事件中的footer中的checksumalg值
            if self.global_variable.replica_verify_checksum() && event.checksum().is_some() {
                let cc = event.calc_checksum(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32);
                let cksum = LittleEndian::read_u32(&event.checksum().unwrap());
                if cksum != cc {
                    // 考虑写到一个目录，以事件命名
                    // format: {log_file_name}.{log_file_pos}.dump
                    if !silent {
                        log::error!(
                            "Event 0x{:02x} at {} {} verification failed, cc: 0x{:x}, cksum: 0x{:x}",
                            event_type,
                            log_filename,
                            end_log_pos,
                            cc,
                            cksum,
                        );
                    }
                    // relay_log_basename/diag/{current_relaylog}_{log_file_name}_{log_file_pos}.dump
                    let log_bin_basename = { self.global_variable.log_bin_basename().clone() };

                    if let Err(e) = dump_event(
                        Path::new(&log_bin_basename).join("diag"),
                        &log_filename,
                        end_log_pos,
                        event.clone(),
                    ) {
                        log::error!("dump_event failed, {}", e);
                    }

                    // 事件一致性校验失败，直接退出, MySQL 原生也是一样
                    self.state =
                        "Replication event checksum verification failed while reading from network"
                            .to_string();
                    self.watch_for_status(None);

                    let server_err = mysql_common::packets::ServerError::new(
                        1743,
                        None,
                        "Fatal error: Replication event checksum verification failed while reading from network".as_bytes(),
                    );
                    let err = mysql_async::Error::Server(ServerError::from(server_err));
                    return Err(err);
                }
            }

            // Write event,
            buffer.clear();

            // 一般来说，这个状态是瞬间的
            self.state = "Queueing master event to the relay log".to_owned();
            self.watch_for_status(None);
            //
            match event.write(mysql_async::binlog::BinlogVersion::Version4, &mut buffer) {
                Ok(()) => {
                    // 更新内存
                    {
                        let source_info = self.slave_info.source_info_mut();
                        source_info.with_source_log_file(Some(log_filename.clone()));
                        source_info.with_source_log_pos(Some(end_log_pos));

                        // XID_EVENT，代表GTID已经结束
                        if event_type == EventType::XID_EVENT as u8
                            || event_type == EventType::TRANSACTION_PAYLOAD_EVENT as u8
                        {
                            // 持久化，重启的时候会读取
                            if self.is_mariadb {
                                // XID_EVENT事件能保证事务完整性
                                self.slave_info.with_gtid_slave_pos(cloned_gtid.clone());
                                self.slave_info.with_gtid_current_pos(cloned_gtid.clone());
                            } else {
                                // 合并intervals
                                merge_gtid_executed_intervals(&mut self.slave_gtid_executed);
                                // 转成可视化GTIDs
                                let sids: Vec<String> = self
                                    .slave_gtid_executed
                                    .iter()
                                    .map(|sid| sid.to_string())
                                    .collect();
                                self.slave_info.with_slave_gtid_executed(sids.clone());
                            }
                        }
                        // 计算延时，只是计算事件的时间与本地系统事件的差值
                        self.slave_info.with_seconds_behind_master(behind);
                        self.update_slave_state_to_waiting();
                    }

                    if !silent {
                        let gtid_output = if gtid.is_empty() {
                            String::new()
                        } else {
                            format!(", Gtid {}", gtid)
                        };
                        gtid.clear();

                        if event_type == EventType::XID_EVENT as u8
                            || event_type == EventType::TRANSACTION_PAYLOAD_EVENT as u8
                        {
                            if log::log_enabled!(log::Level::Debug) {
                                log::debug!(
                                    "Event 0x{:02x} at {} {}, db-time {}, behind {}s, up{}",
                                    event_type,
                                    log_filename,
                                    end_log_pos,
                                    db_time,
                                    behind,
                                    gtid_output,
                                );
                            }
                        } else {
                            if log::log_enabled!(log::Level::Debug) {
                                log::debug!(
                                    "Event 0x{:02x} at {} {}, up{}",
                                    event_type,
                                    log_filename,
                                    end_log_pos,
                                    gtid_output,
                                );
                            }
                        }
                    }

                    // 写入文件
                    let now = Instant::now();
                    match recorder.write_all(&buffer).await {
                        Ok(_) => {}
                        Err(e) => {
                            log::error!(
                                "Event 0x{:02x} at {} {} write to relay log failed, {}",
                                event_type,
                                log_filename,
                                end_log_pos,
                                e
                            );

                            #[cfg(feature = "ogr")]
                            if e.kind() == std::io::ErrorKind::ConnectionAborted {
                                let intv =
                                    self.global_variable.ogr_connect_retry.unwrap_or(60) as u64;
                                for _ in 0..=self.global_variable.ogr_retry_count.unwrap_or(10) {
                                    log::info!("OGR Connection aborted, reset...");
                                    if let Err(e2) = recorder.reset_ogr().await {
                                        log::error!(
                                            "reset_ogr failed: {}, retry after {} seconds..",
                                            e2,
                                            intv
                                        );
                                        tokio::time::sleep(Duration::from_secs(intv)).await;
                                        continue;
                                    }

                                    if let Err(e2) = recorder.write_all(&buffer).await {
                                        log::error!("write_all after reset_ogr failed: {}", e2);
                                    } else {
                                        log::trace!("write_all after reset_ogr success.");
                                        break;
                                    }
                                    tokio::time::sleep(Duration::from_secs(intv)).await;
                                }
                            }

                            #[cfg(not(feature = "ogr"))]
                            loop {
                                if let Err(e2) = recorder.write_all(&buffer).await {
                                    log::error!("write_all failed: {}", e2);
                                } else {
                                    log::trace!("write_all success.");
                                    break;
                                }
                                tokio::time::sleep(Duration::from_secs(3)).await;
                            }
                        }
                    }

                    // 按事务刷盘
                    // 提交事件、查询事件、日志切换事件
                    // MySQL8.0.20: binlog_transaction_compression = 1 ==> 0x10事件编号变成：0x28
                    if event_type == EventType::XID_EVENT as u8
                        || event_type == EventType::TRANSACTION_PAYLOAD_EVENT as u8
                    {
                        trans += 1;
                        if trans >= sync_binlog {
                            // sync_binlog 可以控制最后一个事务是否落盘，不完整的事务不用落盘
                            trans = 0;

                            #[cfg(not(feature = "ogr"))]
                            recorder.flush().await?;
                            self.watch_for_status(Some(
                                self.new_slave_status(end_log_pos, &log_filename),
                            ));
                        }
                    } else if event_type == EventType::PREVIOUS_GTIDS_EVENT as u8
                        || event_type == EventTypeExt::GTID_LIST_EVENT as u8
                        || event_type == EventTypeExt::BINLOG_CHECKPOINT_EVENT as u8
                        || event_type == EventType::QUERY_EVENT as u8
                        || event_type == EventType::ROTATE_EVENT as u8
                    {
                        // 直接刷盘
                        #[cfg(not(feature = "ogr"))]
                        recorder.flush().await?;
                        self.watch_for_status(Some(
                            self.new_slave_status(end_log_pos, &log_filename),
                        ));
                    }

                    write_io_wait += now.elapsed();
                }
                Err(e) => log::error!("Event record failed: {e}"),
            }

            let (semi_sync, need_ack) = binlog_stream.get_semi_sync_status();

            if semi_sync {
                if !silent && (need_ack || !first_show_semi_sync_status) {
                    log::info!("Semi-sync status {}", if need_ack { "on" } else { "off" },);
                    first_show_semi_sync_status = true;
                }
                if need_ack {
                    match binlog_stream
                        .get_conn_mut()
                        .reply_ack(end_log_pos, log_filename.as_bytes())
                        .await
                    {
                        Ok(()) => {
                            if !silent {
                                log::info!(
                                    "Event 0x{:02x} at {} {}, ack sent",
                                    event_type,
                                    log_filename,
                                    end_log_pos,
                                );
                            }

                            self.slave_info.add_rpl_semi_sync_slave_yes_tx();
                            self.watch_for_status(None);
                        }
                        Err(e) => {
                            log::error!(
                                "Event 0x{:02x} at {} {}, ack send failed, {}",
                                event_type,
                                log_filename,
                                end_log_pos,
                                e,
                            );
                        }
                    }
                }
            } else {
                if !silent && !first_show_semi_sync_status {
                    log::info!("Semi-sync disabled");
                    first_show_semi_sync_status = true;
                }
            }

            match self.su.clone() {
                StartUntil::SOURCE_GTID_POS(gtid_list) if self.is_mariadb => {
                    for gtid_value in gtid_list.split_terminator(",") {
                        // 任意符合一个就退出
                        if gtid == gtid_value.trim() {
                            // 满足退出条件，暂停
                            log::info!(
                                "Start until master_gtid_pos={}[{}], The slave I/O thread exit.",
                                gtid_list,
                                gtid
                            );
                            break;
                        }
                    }
                }
                StartUntil::SOURCE_LOG_FILE_POS(filename, pos) => {
                    if log_filename == filename && end_log_pos == pos {
                        // 满足退出条件，暂停
                        log::info!(
                            "Start until master_log_file={}, master_log_pos={}, The slave I/O thread exit.",
                            log_filename,
                            pos
                        );
                        break;
                    }
                }
                _ => {}
            }

            self.update_slave_state_to_waiting();
            last_event_timestamp = header.timestamp();
        }

        // 直接刷盘
        recorder.flush().await?;

        // 未刷盘的事件：可能仅仅是半个事务事件
        // 丢弃未落盘的数据
        // 取出底层写入器，并丢弃
        #[cfg(not(feature = "ogr"))]
        let _ = recorder.writer_mut().take();
        // drop(recorder);
        // log::trace!("Slave I/O thread exited loop. drop recorder");
        remove_token_and_process(self.slave_tid);

        Ok(())
    }
}

async fn ma_start_with_gtid(
    conn: &mut Conn,
    gtid_slave_pos: String,
) -> Result<(), mysql_async::Error> {
    log::info!("GTID registration: the requested GTID {:?}", gtid_slave_pos);
    Ok(conn
        .query_drop(format!(
            "{}, @slave_connect_state='{}'",
            BinlogClient::SET_GTID_VARS,
            gtid_slave_pos
        ))
        .await?)
}

// SM4解密
pub fn sm4_decrypt(key: &str, iv: &str, input: &str) -> String {
    let sm4 = sm4::Cipher::new(key.as_bytes(), Mode::Cbc).unwrap();
    let data = BASE64_STANDARD.decode(input).unwrap();
    let decrypt = match sm4.decrypt(&[], &data, iv.as_bytes()) {
        Err(e) => {
            eprintln!("Decryption failed: {e}");
            exit(1);
        }
        Ok(decrypt) => decrypt,
    };
    String::from_utf8_lossy(&decrypt).to_string()
}

// SM4加密
pub fn sm4_encrypt(key: &str, iv: &str, input: &str) -> String {
    let sm4 = sm4::Cipher::new(key.as_bytes(), Mode::Cbc).unwrap();
    let encrypt = match sm4.encrypt(&[], &input.as_bytes(), iv.as_bytes()) {
        Err(e) => {
            eprintln!("Encryption failed: {e}");
            exit(1);
        }
        Ok(encrypt) => encrypt,
    };
    BASE64_STANDARD.encode(encrypt)
}

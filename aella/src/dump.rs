use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow};
use bytes::{BufMut, BytesMut};
use mysql_async::{
    binlog::{
        BinlogChecksumAlg, EventType, SemiSyncFlags,
        events::{BinlogEventHeader, Event, EventData, FormatDescriptionEvent},
    },
    consts::CapabilityFlags,
};

use mysql_common::{
    binlog::BinlogFileHeader,
    io::ParseBuf,
    packets::{ComBinlogDump, SemiSyncAckPacket, SqlState},
    proto::{MyDeserialize, MySerialize},
};

use regex::Regex;
use tokio::{
    io::{self, AsyncWrite},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[cfg(not(feature = "ogr"))]
use crate::io::{EventReader, native::NativeEventReader, native::Reader, to_real_filename};
#[cfg(feature = "ogr")]
use ogrcc::{
    grapi::handle::HWoGRecorderAsyncFile,
    io::{EventReader, reader::HWoGREventReader, to_real_filename},
};

use crate::{
    codec::PacketCodec,
    com::query::{
        SqlCommand,
        select_func::{timestamp_millis, unix_timestamp},
    },
    consts::{MariadbSlaveCapability, SEMI_SYNC_INDICATOR},
    global_locks::{
        CONN_BINLOG_DUMP_STREAM_ACK, RPL_SEMI_SYNC_MASTER, SEMI_SYNC_ACK_LOCK, add_process,
        get_process, update_process,
    },
    mysqld::{MyCommand, WatchCommand, server_status_flags},
    packets::{ComBinlogDumpGtid, ErrPacket, EventTypeExt, OkPacket, ServerError, Sid},
    process::{Process, ProcessCommand},
    rpl::{
        events::{
            HeartbeatEvent, PreviousGtidsEvent,
            gtid_event::{MaGtid, MaGtidEvent, MaGtidListEvent, SimpleGtidEvent},
        },
        ma_dump::{
            MaPreludeEvent, RplStartEventWith, ma_fake_rotate_event, ma_gtid_list_event2,
            ma_heartbeat_event_header, ma_serialize_event, start_rpl_event_with_gtid,
            start_rpl_event_with_gtid_list,
        },
        my_dump::{
            MyPreludeEvent, gtid_executed_to_strings, is_after_previous_gtid, my_fake_rotate_event,
            start_rpl_event_with_gtid_executed,
        },
        slave::MARIADB_VERSION_RE,
    },
    variable::sysvars,
};

static _MYSQL_GTID_TAG: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-zA-Z_][a-zA-Z0-9_]{0,7}$").unwrap());

#[allow(unused)]
static ERR_1236: &'static str = "Since the master's binlog contains GTIDs with higher sequence numbers, it probably means that the slave has diverged due to executing extra erroneous transactions";

const MAX_EVENT_BODY_SIZE: usize = 1024 * 1024; // 1MB

#[derive(Debug, Clone, Default)]
pub struct DumpState {
    // 文件和POS
    filename: String,
    filename_stripped: String,
    filesize: u64,
    pos: u64,
    // binlog文件缺失字节数
    ate_file_bytes: i64,

    // 是否需要发送假事件
    // 首次连接的时候，需要发送假事件，默认需要发送 `true`
    need_send_prelude_events: bool,

    // 是否启动了复制
    rpl_start: bool,
    // 事件状态：Unknown, Current, Next
    rpl_start_event_with: RplStartEventWith,

    // 状态：show processlist中的State字段
    state: String,
    last_state: String,

    #[cfg(feature = "ogr")]
    pub(crate) event_reader: Option<HWoGREventReader>,
}

#[allow(unused)]
impl DumpState {
    pub fn with_filename(&mut self, filename: String) {
        if self.filename != filename {
            self.reset_ate_file_bytes();
        }
        self.filename = filename;
        self.filename_stripped = to_real_filename(
            &sysvars().default_channel().unwrap_or_default(),
            &self.filename,
        );
    }

    pub fn with_pos(&mut self, pos: u64) {
        self.pos = pos
    }

    pub fn with_filesize(&mut self, filesize: u64) {
        self.filesize = filesize
    }

    pub fn filename(&self) -> &String {
        &self.filename
    }

    pub fn filename_stripped(&self) -> String {
        self.filename_stripped.clone()
    }

    pub fn pos(&self) -> u64 {
        self.pos
    }

    pub fn filesize(&self) -> u64 {
        self.filesize
    }

    pub fn with_ate_file_bytes(&mut self, ate_file_bytes: i64) {
        self.ate_file_bytes = ate_file_bytes;
    }

    pub fn ate_file_bytes(&self) -> i64 {
        self.ate_file_bytes
    }

    pub fn is_default_ate_file_bytes(&self) -> bool {
        self.ate_file_bytes == -1
    }

    pub fn reset_ate_file_bytes(&mut self) {
        log::debug!("reset_ate_file_bytes...");
        self.ate_file_bytes = -1
    }
}

#[allow(unused)]
#[derive(Debug, Clone)]
pub struct RplSemiSyncMaster {
    // 网络等待时间
    net_waits: usize,
    // 已半同步模式连过来的客户端有多少个
    clients: u32,
    // 当前是否启用半同步复制状态
    status: bool,
    // ack提交次数
    yes_tx: u32,
    // 没有接收到ack提交次数
    no_tx: u32,
}

#[allow(unused)]
impl RplSemiSyncMaster {
    pub fn new() -> Self {
        Self {
            net_waits: 0,
            clients: 0,
            status: sysvars().rpl_semi_sync_master_enabled(),
            yes_tx: 0,
            no_tx: 0,
        }
    }

    pub fn net_waits(&self) -> usize {
        self.net_waits
    }

    pub fn clients(&self) -> u32 {
        self.clients
    }

    pub fn status(&self) -> bool {
        self.status
    }

    pub fn yes_tx(&self) -> u32 {
        self.yes_tx
    }

    pub fn no_tx(&self) -> u32 {
        self.no_tx
    }
}

// 客户端请求binlog流时缓存的信息
#[allow(unused)]
#[derive(Debug, Clone)]
pub struct ReplicaInfo {
    // slave server_id
    // From COM_REGISTER_SLAVE
    server_id: u32,

    // Request from COM_BINLOG_DUMP
    binlog_dump: bool,
    request_filename: String,
    request_pos: u32,

    // Request from COM_BINLOG_DUMP_GTID
    binlog_dump_gtid: bool,
    request_gtid: String,

    // From `set @rpl_semi_sync_replica=1, rpl_semi_sync_slave=1`
    // alias: rpl_semi_sync_replica
    rpl_semi_sync_slave: bool,
    // alias: rpl_semi_sync_slave
    rpl_semi_sync_replica: bool,
}

#[allow(unused)]
impl ReplicaInfo {
    pub fn new() -> Self {
        Self {
            server_id: 0,
            binlog_dump: false,
            request_filename: "".to_owned(),
            request_pos: 0,
            binlog_dump_gtid: false,
            request_gtid: "".to_owned(),
            rpl_semi_sync_slave: false,
            rpl_semi_sync_replica: false,
        }
    }

    pub fn with_filename_pos(&mut self, filename: String, pos: u32) {
        self.request_filename = filename;
        self.request_pos = pos;
        self.binlog_dump = true;
    }

    pub fn with_rpl_semi_sync_replica(&mut self, enable: bool) {
        self.rpl_semi_sync_slave = enable;
        self.rpl_semi_sync_replica = enable;
    }

    pub fn with_server_id(&mut self, server_id: u32) {
        self.server_id = server_id;
    }

    pub fn server_id(&self) -> u32 {
        self.server_id
    }

    pub fn rpl_semi_sync_replica(&self) -> bool {
        self.rpl_semi_sync_replica
    }

    pub fn binlog_dump(&self) -> bool {
        self.binlog_dump
    }

    pub fn binlog_dump_gtid(&self) -> bool {
        self.binlog_dump_gtid
    }

    pub fn with_binlog_dump_gtid(&mut self, binlog_dump_gtid: bool) {
        self.binlog_dump_gtid = binlog_dump_gtid;
    }

    pub fn with_request_gtid(&mut self, gtid: String) {
        self.request_gtid = gtid;
        self.with_binlog_dump_gtid(true);
    }

    pub fn request_gtid(&self) -> &String {
        &self.request_gtid
    }
}

#[derive(Debug)]
pub struct Dumper<'a, T> {
    write_half: &'a mut T,
    packet_codec: PacketCodec,
    #[cfg(not(feature = "ogr"))]
    event_reader: NativeEventReader,
    #[cfg(feature = "ogr")]
    event_reader: Option<HWoGREventReader>,

    replica_info: ReplicaInfo,
    client_capabilities: CapabilityFlags,
    mariadb_slave_capability: MariadbSlaveCapability,
    conn_id: u32,
    user: String,
    // 默认为mysql
    is_mariadb: bool,
    canceller: CancellationToken,
    // 心跳间隔时间，单位纳秒，默认10秒
    heartbeat_period: u64,
    // 是否需要Slave回复ack
    current_need_ack: bool,
    // 是否为binlog流
    is_binlog_dump_stream: bool,
    // 是否当前是空闲状态
    is_idle_binlog_dump_stream: bool,
    // 最后一次发送的时间戳
    last_send_event_time: i64,
    // 是否为半同步复制状态
    semi_sync_status: bool,
    // 是否需要checksum
    binlog_checksum_alg: Option<BinlogChecksumAlg>,

    state: DumpState,
    // binlog dump buffer
    _dump_buffer: Vec<u8>,
    // 网络等待时间统计
    net_wait: Duration,
}

impl<'a, T> Dumper<'a, T> {
    pub async fn new(write_half: &'a mut T, conn_id: u32, canceller: CancellationToken) -> Self {
        let event_reader;
        #[cfg(not(feature = "ogr"))]
        {
            let global_var = sysvars();
            event_reader = NativeEventReader::new(
                global_var.log_bin_index(),
                global_var.default_channel().clone(),
                None,
                Some(global_var.binlog_file_cache_size()),
            )
            .await;
        }
        #[cfg(feature = "ogr")]
        {
            // 按需连接
            event_reader = None;
        }

        Self {
            write_half,
            packet_codec: PacketCodec::default(),
            event_reader,
            replica_info: ReplicaInfo::new(),
            client_capabilities: CapabilityFlags::default(),
            mariadb_slave_capability: MariadbSlaveCapability::MARIA_SLAVE_CAPABILITY_UNKNOWN,
            conn_id,
            user: Default::default(),
            is_mariadb: false,
            canceller,
            // 纳秒，默认10秒
            // 5.5.0-m2-community-log:
            //             1_799_999_979_520   == 30min
            heartbeat_period: 10_000_000_000,
            current_need_ack: false,
            is_binlog_dump_stream: false,
            is_idle_binlog_dump_stream: false,
            last_send_event_time: timestamp_millis(),
            semi_sync_status: false,

            binlog_checksum_alg: None,

            state: DumpState::default(),
            // binlog dump buffer
            _dump_buffer: Vec::with_capacity(8192),
            net_wait: Instant::now().elapsed(),
        }
    }

    pub fn with_client_capabilities(&mut self, client_capabilities: CapabilityFlags) {
        self.client_capabilities.insert(client_capabilities);
    }

    pub fn with_packet_codec(&mut self, packet_codec: PacketCodec) {
        self.packet_codec = packet_codec;
    }

    pub fn with_db_capabilities(&mut self, _client_name: &str) {
        self.is_mariadb = match _client_name {
            "libmariadb" => true,
            "libmysql" | _ => false,
        };
    }

    pub fn with_user(&mut self, user: String) {
        self.user = user;
    }

    pub fn decode(&mut self, src: &mut BytesMut) -> Result<BytesMut> {
        let mut dst = BytesMut::with_capacity(src.len() - 4);
        self.packet_codec.decode(src, &mut dst)?;
        Ok(dst)
    }

    // 添加包头
    pub fn encode(&mut self, src: &mut BytesMut) -> Result<BytesMut> {
        let mut dst = BytesMut::with_capacity(src.len() + 4);
        self.packet_codec.encode(src, &mut dst).unwrap();
        Ok(dst)
    }

    #[cfg(feature = "ogr")]
    pub fn event_reader_mut(&mut self) -> &mut Option<HWoGREventReader> {
        &mut self.event_reader
    }

    // 检查收到的ack
    // 检查是否为有效ack
    // //mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/4-semi-sync-replication
    // Example of Semi-Sync ACK
    pub fn check_ack(&self, buffer: &BytesMut) -> Result<bool> {
        let ack = SemiSyncAckPacket::deserialize((), &mut ParseBuf(&buffer))?;
        log::debug!(
            "Ack log_file: {}, end_log_pos: {} recv",
            ack.filename().to_string(),
            ack.position(),
        );
        // mariadb_10.3.39
        //   [9, 0, 0, 0, 239, 24, 158, 0, 0, 0, 0, 0, 0]
        // 当返回的包中只有POS时，不用判断文件名
        // 如果超过10秒，没有返回ack，则转换为异步复制
        let dump_state = &self.state;
        let is_valid_file = ack.filename() == dump_state.filename_stripped()
            || ack.filename().to_string().is_empty();
        let is_valid_ack = if !is_valid_file || dump_state.pos != ack.position() {
            log::error!(
                "Ack is not compatible with local info, local:filename:{:?}, pos:{}, ack:filename:{:?}, pos:{}",
                dump_state.filename_stripped(),
                dump_state.pos,
                ack.filename(),
                ack.position()
            );
            false
        } else {
            log::info!("Ack {} {} is accepted", ack.filename(), ack.position());
            true
        };

        Ok(is_valid_ack)
    }

    // set
    pub fn idle_binlog_dump_stream(&mut self) {
        self.is_idle_binlog_dump_stream = true;
        self.state.state =
            "Master has sent all binlog to slave; waiting for binlog to be updated".to_owned();
    }

    pub fn init_binlog_dump_stream(&mut self) {
        self.is_idle_binlog_dump_stream = false;
        self.state.state = "".to_owned();
        add_process(
            self.conn_id,
            Process::default()
                .with_pid(self.conn_id)
                .with_user(&self.user)
                .with_command(
                    if self.replica_info.binlog_dump_gtid() {
                        ProcessCommand::BinlogDumpGTID
                    } else {
                        ProcessCommand::BinlogDump
                    }
                    .to_owned(),
                )
                .with_state(""),
        );
    }

    // 初始化HW OGR实例
    #[cfg(feature = "ogr")]
    pub async fn init_ogr_instance(&mut self) -> Result<()> {

        use ogrcc::io::reader::HWoGREventReader;
        use std::path::Path;

        let global_var = sysvars();
        let (hw_ogr_addr, hw_ogr_vfs_id) = match global_var
            .log_bin_basename()
            .trim()
            .split_once("/")
        {
            Some((addr, vfs_id)) => (addr, vfs_id),
            None => {
                log::error!(
                    "Invalid log_bin_basename=`{}` format, expect `${{HW_OGR_ADDR}}/${{HW_OGR_VFS_ID}}`",
                    global_var.log_bin_basename()
                );
                return Err(anyhow!(
                    "Invalid log_bin_basename=`{}` format, expect `${{HW_OGR_ADDR}}/${{HW_OGR_VFS_ID}}`",
                    global_var.log_bin_basename()
                ));
            }
        };

        // 只取文件名部分
        let index_file_path = Path::new(global_var.log_bin_index());
        let index_file_name = match index_file_path.file_name() {
            Some(name) => name.to_string_lossy().to_string(),
            None => {
                log::error!("Invalid log_bin_index path: {}", global_var.log_bin_index());
                return Err(anyhow!(
                    "Invalid log_bin_index path: {}",
                    global_var.log_bin_index()
                ));
            }
        };
        // // 出错直接退出
        let reader = match HWoGREventReader::new(
            global_var
                .ogr_client_log_path()
                .as_ref()
                .unwrap_or(&"./logs".to_string()),
            hw_ogr_addr,
            hw_ogr_vfs_id,
            &index_file_name,
            &global_var.default_channel().unwrap_or_default(),
            "master",
            global_var.log_recovery(),
            false,
            global_var.ogr_connect_retry.unwrap_or(60),
            global_var.ogr_error_retry.unwrap_or(30),
            global_var.ogr_retry_count.unwrap_or(10),
        )
        .await
        {
            Ok(reader) => reader,
            Err(e) => {
                return Err(anyhow!("OGR reader initialization failed: {}", e));
            }
        };

        self.state.event_reader = Some(reader.clone());
        self.event_reader = Some(reader);

        let process = get_process(self.conn_id);
        match process {
            Some(process) => {
                update_process(
                    self.conn_id,
                    process.with_info(&format!("Connected oGRecorder Server {}", hw_ogr_addr)),
                );
            }
            _ => {}
        }

        Ok(())
    }

    // 处理所有的com_binlog_dump命令
    // 包括响应ack, COM_BINLOG_DUMP, COM_BINLOG_DUMP_GTID
    // 每次binlog_dump开始都需要发送：
    // MariaDB: 1) Fake ROTATE_EVENT -> 2) FORMAT_DESCRIPTION_EVENT -> 3) GTID_LIST_EVENT -> 4) BINLOG_CHECKPOINT_EVENT
    // MySQL:   1) 未实现
    pub async fn handle_dump(
        &mut self,
        sql_command: &mut SqlCommand<'_>,
        com_binlog_dump: &ComBinlogDump<'_>,
    ) -> Result<DumpState>
    where
        T: AsyncWrite + Unpin,
    {
        // 开始接收监听事件
        // open_binlog_dump = true;
        // 解析命令
        let var1 = sql_command.get_user_vars("@rpl_semi_sync_slave");
        let var2 = sql_command.get_user_vars("@rpl_semi_sync_replica");
        self.replica_info.with_rpl_semi_sync_replica(
            var1 == Some(&"1".to_owned()) || var2 == Some(&"1".to_owned()),
        );

        let rpl_semi_sync_master_enabled = {
            let mut rpl_semi_sync_master = RPL_SEMI_SYNC_MASTER.write();
            if self.replica_info.rpl_semi_sync_replica() {
                rpl_semi_sync_master.clients += 1;
            }
            rpl_semi_sync_master.status
        };
        self.semi_sync_status =
            rpl_semi_sync_master_enabled && self.replica_info.rpl_semi_sync_replica();

        if !self.semi_sync_status {
            log::info!("Semi-sync disabled");
        }

        // Mariadb:
        // SET @master_heartbeat_period= 30000001024;
        // SET @master_binlog_checksum= @@global.binlog_checksum;
        // SET @mariadb_slave_capability=4;
        // SET @slave_connect_state='0-10201-9868';     或  SELECT binlog_gtid_pos('',4) 从头开始
        // SET @slave_gtid_strict_mode=0;
        // SET @slave_gtid_ignore_duplicates=0;
        if let Some(gtid) = sql_command.get_user_vars("@slave_connect_state") {
            self.replica_info.with_request_gtid(gtid.into());
        }

        let mariadb_slave_capability = self.mariadb_slave_capability.clone();
        if let Some(mariadb_slave_capability) =
            sql_command.get_user_vars("@mariadb_slave_capability")
        {
            self.mariadb_slave_capability =
                MariadbSlaveCapability::from(mariadb_slave_capability.parse().unwrap());
            self.is_mariadb = true;
        }
        log::debug!(
            "Mariadb_slave_capability: {:?} switch to {:?}",
            mariadb_slave_capability,
            self.mariadb_slave_capability
        );

        self.is_binlog_dump_stream = true;
        if let Some(hb_period) = sql_command.get_user_vars("@master_heartbeat_period") {
            self.heartbeat_period = hb_period.parse().unwrap();
        }

        // if self.replica_info.binlog_dump_gtid() {
        //     log::info!(
        //         "Switch to binlog dump stream with GTID {:?}",
        //         self.replica_info.request_gtid()
        //     );
        // } else {
        //     log::info!(
        //         "Switch to binlog dump stream with filename {:?} and pos {:?}",
        //         com_binlog_dump.filename(),
        //         com_binlog_dump.pos()
        //     );
        // }

        // 需要发送假事件
        self.state.need_send_prelude_events = true;

        if self.is_mariadb {
            self.ma_binlog_dump(
                Arc::from(com_binlog_dump.filename()),
                com_binlog_dump.pos(),
                Some(self.replica_info.request_gtid().to_owned()),
                self.replica_info.binlog_dump_gtid(),
            )
            .await
        } else {
            self.my_binlog_dump(
                Arc::from(com_binlog_dump.filename()),
                com_binlog_dump.pos() as u64,
                &[],
                false, // when `true` ref `my_handle_dump_gtid`
            )
            .await
        }
    }

    // 只针对MYSQL ComBinlogDumpGtid COMMAND
    pub async fn my_handle_dump_gtid(
        &mut self,
        sql_command: &mut SqlCommand<'_>,
        com_binlog_dump_gtid: &ComBinlogDumpGtid<'_>,
    ) -> Result<DumpState>
    where
        T: AsyncWrite + Unpin,
    {
        self.replica_info.with_binlog_dump_gtid(true);
        // 解析命令
        let var1 = sql_command.get_user_vars("@rpl_semi_sync_slave");
        let var2 = sql_command.get_user_vars("@rpl_semi_sync_replica");
        self.replica_info.with_rpl_semi_sync_replica(
            var1 == Some(&"1".to_owned()) || var2 == Some(&"1".to_owned()),
        );

        // 这个是Master的，只有一个
        let rpl_semi_sync_master_enabled = {
            let mut rpl_semi_sync_master = RPL_SEMI_SYNC_MASTER.write();
            if self.replica_info.rpl_semi_sync_replica() {
                rpl_semi_sync_master.clients += 1;
            }
            rpl_semi_sync_master.status
        };

        // 当前线程是否启用半同步复制
        self.semi_sync_status =
            rpl_semi_sync_master_enabled && self.replica_info.rpl_semi_sync_replica();
        if !self.semi_sync_status {
            log::info!("Semi-sync disabled");
        }
        // MySQL:
        // SELECT UNIX_TIMESTAMP()
        // SELECT @@GLOBAL.SERVER_ID
        // SET @master_heartbeat_period= 30000001024
        // SET @master_binlog_checksum= @@global.binlog_checksum
        // SELECT @master_binlog_checksum
        // SELECT @@GLOBAL.GTID_MODE
        // SELECT @@GLOBAL.SERVER_UUID
        // SET @slave_uuid= 'b63e3b14-a51a-11f0-aa14-dacd99e2b2cb'
        // COMM => com_binlog_dump_gtid

        self.is_binlog_dump_stream = true;
        if let Some(hb_period) = sql_command.get_user_vars("@master_heartbeat_period") {
            self.heartbeat_period = hb_period.parse().unwrap_or(30000001024);
        }

        log::info!(
            "Switch to binlog dump stream with GTIDs {:?}",
            gtid_executed_to_strings(com_binlog_dump_gtid.sids())
        );

        // 需要发送假事件
        self.state.need_send_prelude_events = true;

        self.my_binlog_dump(
            Arc::from(com_binlog_dump_gtid.filename()),
            com_binlog_dump_gtid.pos(),
            com_binlog_dump_gtid.sids(),
            true,
        )
        .await
    }

    // 通过COM_TX事件来触发的
    pub async fn handle_changed(
        &mut self,
        watch_command: WatchCommand,
        rpl_com_enable: bool,
        com_tx: mpsc::Sender<MyCommand>,
    ) -> Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        match watch_command.clone() {
            WatchCommand::BinlogFilenameChange(stat) | WatchCommand::BinlogFileChange(stat)
                if self.is_binlog_dump_stream =>
            {
                let rpl_semi_sync_master_enabled = { sysvars().rpl_semi_sync_master_enabled() };
                log::debug!(
                    "rpl_semi_sync_master_enabled={}, need_ack={}, filename: {}",
                    rpl_semi_sync_master_enabled & self.replica_info.rpl_semi_sync_replica(),
                    self.current_need_ack,
                    stat.filename()
                );

                // 不需要发送假事件
                self.state.need_send_prelude_events = false;

                #[cfg(not(feature = "ogr"))]
                let real_filename = {
                    to_real_filename(
                        &sysvars().default_channel().unwrap_or_default(),
                        &stat.filename(),
                    )
                };

                #[cfg(feature = "ogr")]
                let real_filename = {
                    to_real_filename(
                        &sysvars().default_channel().unwrap_or_default(),
                        &stat.filename(),
                    )
                };

                if let Err(e) = if self.is_mariadb {
                    self.ma_binlog_dump(Arc::from(real_filename), stat.pos() as u32, None, false)
                        .await
                } else {
                    self.my_binlog_dump(
                        Arc::from(real_filename),
                        stat.pos() as u64,
                        &[],
                        false, //
                    )
                    .await
                } {
                    log::error!("binlog_dump_v2: {:?}", e);
                }

                // 日志发送完毕后，需要将再次发送事件告诉Watcher，开始watch。
                com_tx
                    .send(MyCommand::Server(WatchCommand::StartBinlogFileWatch(
                        self.state.clone(),
                    )))
                    .await
                    .unwrap();

                // 读完后将后续可以接受ack
                self.current_need_ack = true;
                return Ok(());
            }

            WatchCommand::Heartbeat if self.is_binlog_dump_stream => {
                if self.is_idle_binlog_dump_stream {
                    // 只有空闲的时候，才发送心跳时间
                    // 间隔的秒数
                    let now = timestamp_millis();
                    let intv_mills = match now.checked_sub(self.last_send_event_time) {
                        Some(intv_secs) => intv_secs,
                        None => {
                            log::trace!(
                                "last_send_event_time={}, now: {}",
                                self.last_send_event_time,
                                now
                            );
                            return Ok(());
                        }
                    };

                    let intv_nanos = Duration::from_millis(intv_mills as u64).as_nanos() as u64;
                    //
                    // 超过heartbeat_period这个时间，连接就会断开，在这个时间范围内发送多个心跳也没关系
                    if intv_nanos >= self.heartbeat_period - 500_000_000 {
                        // 超过这个时间，就发送心跳
                        self.write_heartbeat_event().await?;
                        // 更新发送的时间
                        self.last_send_event_time = now;
                    }
                }

                // 用于更新线程信息，便于 show processlist 查看状态
                // 500毫秒更新一次
                if self.state.state != self.state.last_state {
                    let process = get_process(self.conn_id);
                    match process {
                        Some(process) => {
                            update_process(self.conn_id, process.with_state(&self.state.state));
                        }
                        _ => {}
                    }
                    self.state.last_state = self.state.state.clone();
                }
            }
            WatchCommand::Ok() if rpl_com_enable => {
                // 答复数据给客户端
                log::trace!("Ok");
                self.post_ok(false).await?;
            }

            WatchCommand::Err((code, state, msg)) if rpl_com_enable => {
                // 答复数据给客户端
                log::trace!("Err:: {:?}", code);
                self.post_error(code, state, msg).await?;
            }
            _ => {}
        }
        Ok(())
    }

    // 发送心跳事件
    async fn write_heartbeat_event(&mut self) -> io::Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let filename = self.state.filename_stripped();
        let enable_binlog_checksum =
            self.binlog_checksum_alg == Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32);

        log::debug!(
            "Master heartbeat_period: {}, filename: {:?}, pos: {:?}",
            self.heartbeat_period,
            filename,
            self.state.pos()
        );

        // // 发送心跳事件给slave
        let my_server_id = sysvars().server_id() as u32;
        let header = ma_heartbeat_event_header(
            my_server_id,
            self.state.pos() as u32,
            filename.len(),
            enable_binlog_checksum,
        );
        let packet = ma_serialize_event(
            header,
            HeartbeatEvent::new(filename.as_bytes()),
            enable_binlog_checksum,
        );

        // 不需要回复ack
        if let Err(e) = self.binlog_net_write(&packet, false).await {
            return Err(e.into());
        }

        if !sysvars().silent() {
            log::debug!(
                "Event 0x{:02x} at {} {}, sent",
                EventType::HEARTBEAT_EVENT as u8,
                filename,
                self.state.pos(),
            );
        }

        Ok(())
    }

    async fn binlog_net_write(&mut self, packet: &[u8], need_ack: bool) -> io::Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let mut src = BytesMut::new();
        src.put_u8(0x00);
        if self.semi_sync_status {
            src.put_u8(SEMI_SYNC_INDICATOR); // 魔术字符
            if need_ack {
                src.put_u8(SemiSyncFlags::SEMI_SYNC_ACK_REQ.bits()); // 是否需要回復ack
            } else {
                src.put_u8(0x00);
            }
        }

        src.extend_from_slice(packet);

        let start_time = Instant::now();

        if let Err(e) = self.net_write_raw(&mut src).await {
            self.is_binlog_dump_stream = false;
            return Err(e.into());
        }
        self.net_wait += start_time.elapsed();

        Ok(())
    }

    // silent: 静默日志打印，不打印info日志
    // event_header_buf: 事件头
    // event_data_buf: 事件body
    // need_ack: 是否要求响应ack
    // event_type: 事件类型
    // event_type: 事件类型
    async fn write_event_v2(
        &mut self,
        silent: bool,
        event_header_buf: Option<&[u8]>,
        event_data_buf: &[u8],
        need_ack: bool,
        event_type: u8,
        gtid_output: String,
        pos: u64,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let mut packet = BytesMut::new();
        if let Some(event_header_buf) = event_header_buf {
            packet.extend_from_slice(event_header_buf);
        }
        packet.extend_from_slice(&event_data_buf);

        if let Err(e) = self.binlog_net_write(&packet, need_ack).await {
            self.is_binlog_dump_stream = false;
            return Err(e.into());
        }

        // 只有事务提交的时候,才打印,避免打印太多日志导致性能差
        if (event_type == EventType::XID_EVENT as u8
            || event_type == EventType::TRANSACTION_PAYLOAD_EVENT as u8)
            && !silent
            && self.semi_sync_status
            && need_ack
        {
            log::info!("Semi-sync status on");
        }

        // 日志摊开
        if !silent {
            log::debug!(
                "Event 0x{:02x} at {} {}, sent{}",
                event_type,
                self.state.filename_stripped(),
                pos,
                gtid_output
            );
        }

        self.last_send_event_time = timestamp_millis();

        //
        // 网络正常的情况下：2毫秒可以释放锁
        //
        if self.semi_sync_status && need_ack {
            {
                CONN_BINLOG_DUMP_STREAM_ACK
                    .write()
                    .insert(self.conn_id, true);
            }
            // Waiting for semi-sync ACK from slave
            self.state.state = "Waiting for semi-sync ACK from slave".to_owned();

            let rpl_semi_sync_master_timeout = { sysvars().rpl_semi_sync_master_timeout() };
            let timeout =
                Instant::now() + Duration::from_millis(rpl_semi_sync_master_timeout as u64);
            // Acquired Lock: ReadWrite
            log::debug!("Requesting lock");

            if let Some(mut lock) = SEMI_SYNC_ACK_LOCK.try_write_until(timeout) {
                // 获取到数据
                log::debug!("Acquired lock");
                if let Some(buffer) = lock.get(&self.conn_id) {
                    let mut dst = BytesMut::new();
                    let mut src = buffer.clone();
                    self.packet_codec.decode(&mut src, &mut dst).unwrap();

                    if self.check_ack(&dst).unwrap() {
                        {
                            // Acquired Lock: ReadWrite
                            RPL_SEMI_SYNC_MASTER.write().yes_tx += 1;
                        };
                        lock.remove(&self.conn_id);
                    } else {
                        {
                            // Acquired Lock: ReadWrite
                            RPL_SEMI_SYNC_MASTER.write().no_tx += 1;
                        };
                        log::error!("Error reading ack packet from slave");
                    }
                }
            } else {
                log::debug!(
                    "Lock request time out period ({} ms) exceeded, switch semi-sync status off",
                    rpl_semi_sync_master_timeout
                );
                {
                    let mut lock = RPL_SEMI_SYNC_MASTER.write();
                    // Acquired Lock: ReadWrite
                    lock.no_tx += 1;
                    lock.net_waits += rpl_semi_sync_master_timeout;
                };
                self.current_need_ack = false;
                return Ok(());
            }

            self.state.state =
                "Slave has read all relay log; waiting for the slave I/O thread to update it"
                    .to_owned();

            log::debug!("Released lock");

            // 删除
            {
                CONN_BINLOG_DUMP_STREAM_ACK.write().remove(&self.conn_id);
            }
        }

        Ok(())
    }

    // GTID模式发送前奏事件
    // 在启动binlog_dump之前，发送前奏事件：
    // MariaDB: 1) Fake ROTATE EVENT -> 2) FORMAT_DESCRIPTION_EVENT -> 3) Fake GTID_LIST EVENT -> 4) BINLOG_CHECKPOINT_EVENT
    async fn ma_binlog_dump(
        &mut self,
        request_filename: Arc<str>,
        mut request_pos: u32,
        request_gtid: Option<String>,
        binlog_dump_gtid: bool,
    ) -> Result<DumpState>
    where
        T: AsyncWrite + Unpin,
    {
        let replica_id = self.replica_info.server_id();
        log::info!(
            "Start binlog_dump to slave_server({}), pos({}, {}), using_gtid({}), gtid('{}')",
            replica_id,
            request_filename,
            request_pos,
            if binlog_dump_gtid { 1 } else { 0 },
            request_gtid.clone().unwrap_or_default()
        );
        let silent = sysvars().silent();
        // 解决：
        // Mariadb:
        // 1、异步读取事件
        // 2、通过GTID查找下一个GTID的位点
        // 3、如果GTID指定的是0-1-0（即开头的位点），则表示从第一个事件开始
        //
        // 每次进来都要关闭空闲状态
        self.init_binlog_dump_stream();
        // 按需初始化
        #[cfg(feature = "ogr")]
        if self.event_reader.is_none() {
            self.init_ogr_instance().await?;
        }

        let mut last_event_is_xid = false;
        //
        let request_ma_gtid = match request_gtid.clone() {
            Some(value) => match MaGtid::try_from(value.clone()) {
                Ok(v) => v,
                Err(_) => {
                    return Err(anyhow!("request_gtid {:?} format error", value));
                }
            },
            None => MaGtid::new_fake_gtid(),
        };

        // 开始读取文件解析
        let mut filename = self
            .get_binlog_filename(&*request_filename, binlog_dump_gtid)
            .await?;

        // 当前文件大小
        let mut file_size;
        // 整个文件的大小，包含源库没有发送过来的事件，从log_end_pos可以找到整个文件大小
        let mut full_file_size;
        // 当前的 POS
        let mut pos: u64;

        // 发送前奏事件的情况有3点：
        // 1、指定GTID从头开始读
        // 2、指定GTID从中间开始读，且突然断开连接，日志无更新时，需要发送前奏事件
        // 3、指定FILE_POS开始读

        let mut event_header_buf = Vec::with_capacity(BinlogEventHeader::LEN);
        let mut data: Vec<u8> = Vec::with_capacity(MAX_EVENT_BODY_SIZE);

        let channel_name = sysvars().default_channel().unwrap_or_default();

        'outer: loop {
            // 更新文件名
            pos = 0;
            self.state.with_filename(filename.clone());
            // 切换文件后就可以获取文件大小
            #[cfg(not(feature = "ogr"))]
            {
                file_size = self.event_reader.file_size();
            }

            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    file_size = 0;
                    break 'outer;
                };
                file_size = reader.file_size();
            }

            let binlog_filename = to_real_filename(&channel_name, &filename);

            log::debug!(
                "Start with binlog file {:?} {:?}, GTID: {:?}, rpl_start: {}, request_pos: {}, file_size: {}",
                binlog_filename,
                pos,
                request_gtid,
                self.state.rpl_start,
                request_pos,
                file_size
            );

            // 校验文件头
            #[cfg(not(feature = "ogr"))]
            {
                check_binlog_header(self.event_reader.reader_mut(), &mut pos).await?;
            }

            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    break 'outer;
                };
                let Some(file) = reader.reader_mut() else {
                    log::error!("event_reader file is none, break");
                    break 'outer;
                };

                check_binlog_header(file, &mut pos).await?;
            }

            // 指的是binlog日志缺失多少字节（增量日志文件）
            // 计算规则：通过第一个GTID事件中的end_log_pos-pos
            // let mut ate_file_bytes: i64 = -1;
            // binlog文件大小，应该包含ate_file_bytes的大小
            full_file_size = file_size;

            if !self.state.is_default_ate_file_bytes() {
                self.seek_start_pos(&mut pos, &mut full_file_size, request_pos as u64)
                    .await?;
            }

            let mut prev = false;
            let mut gtid = String::new();

            // 是否开始真实的binlog事件
            let mut is_read_real_binlog_event = false;

            // 主要是为了生成Fake Rotate Event，事件头需要上一个事件的POS
            let mut last_pos;

            // 这个主要是控制匹配切换的场景，比如传入的是0-1-0，切换到0-1-1后需要发送fake_gtid_list_event
            // 且fake_gtid_list_event需要在0xa2事件后
            let mut need_send_fake_gtid_list_event = false;

            // 这个是存储没有找到匹配的GTID前保存的前奏事件
            let mut prelude_events: Vec<MaPreludeEvent> = Vec::with_capacity(8);

            // 统计解析时间
            let mut read_duration = Instant::now().elapsed();
            // 统计发送时间和速度
            let start_time = Instant::now();
            self.net_wait = start_time.elapsed();
            log::info!("Rotated log to {} {}", binlog_filename, pos);

            'inner: loop {
                if self.canceller.is_cancelled() {
                    break 'outer;
                }

                self.state.with_pos(pos);
                if !gtid.is_empty() {
                    gtid.clear();
                }

                // 如果是首次连接的话，那不应该退出，需要发送前奏事件
                // 场景1、binlog是增量文件，可能就只有半个日志，这时的POS会大于>FILE_SIZE，需要通过OFFSET补充
                // 场景2、binlog是全量文件，这时的POS会等于FILE_SIZE，OFFSET会等于0
                if full_file_size <= pos {
                    // 读取到最新的GTID了，
                    // 没有最新的事件
                    match self.state.rpl_start_event_with {
                        RplStartEventWith::Next => {
                            log::debug!("read binlog file to end.");
                            if !self.state.rpl_start {
                                self.state.rpl_start = true;
                            }
                            break 'inner;
                        }
                        RplStartEventWith::Current if self.state.rpl_start => break 'inner,
                        _ => {}
                    }

                    // 找不到对应的GTID，切换到上一个文件
                    if binlog_dump_gtid && !self.state.rpl_start {
                        #[cfg(not(feature = "ogr"))]
                        {
                            filename = match self.event_reader.previous_file().await? {
                                Some(f) => f.clone(),
                                // 无其他binlog文件
                                None => {
                                    return Err(anyhow!(
                                        "GTID {:?} is not found, exit",
                                        request_gtid
                                    ));
                                }
                            };
                        }

                        #[cfg(feature = "ogr")]
                        {
                            let Some(reader) = &mut self.event_reader else {
                                log::error!("event_reader is none, break");
                                break 'outer;
                            };
                            let Some(f) = reader.previous_file().await? else {
                                return Err(anyhow!("GTID {:?} is not found, exit", request_gtid));
                            };
                            filename = f.clone();
                        }

                        log::info!("Switch to binlog file {}", filename);
                        prev = true;
                        break 'inner;
                    }
                }

                unsafe {
                    event_header_buf.set_len(BinlogEventHeader::LEN);
                }

                #[cfg(not(feature = "ogr"))]
                {
                    let s = Instant::now();
                    if let Err(_e) = self
                        .event_reader
                        .reader_mut()
                        .read_exact(&mut event_header_buf)
                        .await
                    {
                        break;
                    }
                    read_duration += s.elapsed();
                }

                #[cfg(feature = "ogr")]
                {
                    let s = Instant::now();
                    let Some(reader) = &mut self.event_reader else {
                        log::error!("event_reader is none, break");
                        break 'outer;
                    };
                    let Some(file) = reader.reader_mut() else {
                        log::error!("event_reader file is none, break");
                        break 'outer;
                    };
                    if let Err(_e) = file.read_exact(&mut event_header_buf).await {
                        break;
                    }
                    read_duration += s.elapsed();
                }

                let header = BinlogEventHeader::deserialize((), &mut ParseBuf(&event_header_buf))?;
                // 上游数据库id
                let server_id = header.server_id();
                if server_id == replica_id {
                    return Err(anyhow!(
                        "Fatal error: The slave I/O thread stops because master and slave have equal MariaDB server ids({}); these ids must be different for replication to work",
                        replica_id
                    ));
                }

                let event_body_len = header
                    .event_size()
                    .checked_sub(BinlogEventHeader::LEN as u32)
                    .ok_or_else(|| anyhow!("invalid event size"))?
                    as usize;

                if event_body_len > MAX_EVENT_BODY_SIZE {
                    return Err(anyhow!(
                        "event body too large: {} > {}",
                        event_body_len,
                        MAX_EVENT_BODY_SIZE
                    ));
                }

                if data.capacity() < event_body_len {
                    data.reserve(event_body_len - data.capacity());
                }
                unsafe {
                    data.set_len(event_body_len);
                }

                #[cfg(not(feature = "ogr"))]
                {
                    if let Err(_e) = self
                        .event_reader
                        .reader_mut()
                        .read_exact(&mut data[..])
                        .await
                    {
                        break;
                    }
                }
                #[cfg(feature = "ogr")]
                {
                    let s = Instant::now();
                    let Some(reader) = &mut self.event_reader else {
                        log::error!("event_reader is none, break");
                        break 'outer;
                    };
                    let Some(file) = reader.reader_mut() else {
                        log::error!("event_reader file is none, break");
                        break 'outer;
                    };
                    if let Err(_e) = file.read_exact(&mut data[..]).await {
                        break;
                    }
                    read_duration += s.elapsed();
                }
                last_pos = pos;
                pos += header.event_size() as u64;

                last_event_is_xid = false;
                let event_type = header.event_type_raw();
                let end_log_pos = header.log_pos();

                log::trace!(
                    "event_type: 0x{:02x}, end_log_pos: {:?}, pos: {}",
                    event_type,
                    end_log_pos,
                    pos,
                );

                // 判断当前事件是否为"真实"事件
                if !(event_type == EventType::FORMAT_DESCRIPTION_EVENT as u8
                    || event_type == EventTypeExt::GTID_LIST_EVENT as u8)
                {
                    if !is_read_real_binlog_event && request_pos > pos as u32 {
                        // 如果开始真实事件，而且中途断开连接，比如认为stop或程序异常重启时，
                        // 不应该发送前奏事件，否则slave请求时会把前奏事件作为真实事件。当再次断开时，请求的位点会不正确
                        // 如请求如下：
                        // 1) LOGFILE_POS
                        // 2) 断开
                        // 3) 重连请求LOG_POS正确
                        // 4) 发送前奏事件，下游slave位点会加上 384 (把FDE等事件作为真实事件)
                        // 5) 再次断开
                        // 6) 重连（请求位点错误，BINLOG文件中找不到正确位点）
                        // 解决办法：就是当请求位点大于当前位点（非FDE和GLE事件），则清空前奏事件，不发送
                        log::debug!(
                            "Skip sending prelude events, request_pos: {}, current pos: {}",
                            request_pos,
                            pos
                        );
                        self.state.need_send_prelude_events = false;
                        prelude_events.clear();
                    }
                    is_read_real_binlog_event = true;
                }

                match header.event_type() {
                    Ok(typ) => match typ {
                        EventType::ROTATE_EVENT
                            if self.state.rpl_start && full_file_size == pos =>
                        {
                            // 最后一个事件
                            request_pos = BinlogFileHeader::LEN as u32;
                        }
                        EventType::FORMAT_DESCRIPTION_EVENT => {
                            // FDE事件
                            let mut raw = Vec::new();
                            raw.extend_from_slice(&event_header_buf);
                            raw.extend_from_slice(&data);
                            let event = Event::read(
                                &FormatDescriptionEvent::new(
                                    mysql_async::binlog::BinlogVersion::Version4,
                                ),
                                &raw[..],
                            )?;
                            let ev = match event.read_data()?.unwrap() {
                                EventData::FormatDescriptionEvent(ev) => ev,
                                _ => continue,
                            };

                            // 如果是MariaDB的日志，则直接抛出错误
                            if !MARIADB_VERSION_RE.is_match(&ev.server_version()) {
                                return Err(anyhow!(
                                    "Parse Error: This is not a MariaDB binary log, format error"
                                ));
                            }

                            if let Ok(checksum_alg) = ev.footer().get_checksum_alg() {
                                self.binlog_checksum_alg = checksum_alg;
                            }

                            // 重连请求过来，但是没有新的事件读取
                            if !binlog_dump_gtid
                                && binlog_filename == *request_filename
                                && full_file_size == request_pos as u64
                            {
                                // 已经在读取到最后
                                pos = request_pos.into();
                                log::info!("No Change Events.");
                                break 'outer;
                            }

                            // 添加至前奏事件
                            if self.state.need_send_prelude_events {
                                prelude_events.push(MaPreludeEvent::FakeRotate(
                                    ma_fake_rotate_event(
                                        header.server_id(),
                                        binlog_filename.as_bytes(),
                                        self.binlog_checksum_alg
                                            == Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32),
                                        if binlog_dump_gtid {
                                            last_pos
                                        } else {
                                            request_pos as u64
                                        },
                                    ),
                                ));
                                prelude_events
                                    .push(MaPreludeEvent::FormatDescription(raw[..].into()));
                            }
                            continue;
                        }
                        EventType::XID_EVENT => {
                            // 发送ack
                            last_event_is_xid = true;
                        }
                        _ => { /* Nothing to do */ }
                    },
                    Err(_) => match EventTypeExt::try_from(event_type) {
                        // MariaDB 类型
                        Ok(typ) => match typ {
                            EventTypeExt::GTID_LIST_EVENT => {
                                if !self.state.rpl_start && binlog_dump_gtid {
                                    // 查找GTID是否在GTID_LIST里
                                    let gtid_list_event =
                                        MaGtidListEvent::deserialize((), &mut ParseBuf(&data))?;
                                    log::debug!("gtid_list_event: {:?}", gtid_list_event);

                                    match self
                                        .ma_check_start_file(
                                            &gtid_list_event,
                                            &request_ma_gtid,
                                            &mut filename,
                                        )
                                        .await
                                    {
                                        // 切换至上一个文件
                                        Ok(is_current_file) if !is_current_file => {
                                            prev = true;
                                            break 'inner;
                                        }
                                        Ok(_) => {}
                                        Err(e) => return Err(e.into()),
                                    }
                                }

                                // 添加至前奏事件
                                if self.state.need_send_prelude_events {
                                    let mut raw = Vec::new();
                                    raw.extend_from_slice(&event_header_buf);
                                    raw.extend_from_slice(&data);
                                    prelude_events.push(MaPreludeEvent::GtidList(raw[..].into()));
                                }
                                continue;
                            }

                            EventTypeExt::BINLOG_CHECKPOINT_EVENT => {
                                let mut raw = Vec::new();
                                raw.extend_from_slice(&event_header_buf);
                                raw.extend_from_slice(&data);
                                prelude_events
                                    .push(MaPreludeEvent::BinlogCheckpoint(raw[..].into()));
                                continue;
                            }

                            EventTypeExt::GTID_EVENT => {
                                let gtid_event =
                                    MaGtidEvent::deserialize((), &mut ParseBuf(&data))?;
                                gtid = format!(
                                    "{}-{}-{}",
                                    gtid_event.domain_id(),
                                    header.server_id(),
                                    gtid_event.sequence_id()
                                );

                                self.init_ate_file_bytes(
                                    &mut full_file_size,
                                    &mut pos,
                                    end_log_pos,
                                );

                                // GTID查找功能
                                if binlog_dump_gtid && !self.state.rpl_start {
                                    start_rpl_event_with_gtid(
                                        &mut self.state.rpl_start_event_with,
                                        header.server_id(),
                                        &request_ma_gtid,
                                        &gtid_event,
                                    )?;
                                }

                                // 查找GTID
                                match self
                                    .check_start_pos(
                                        &mut pos,
                                        end_log_pos,
                                        request_pos as u64,
                                        binlog_dump_gtid,
                                        full_file_size,
                                    )
                                    .await
                                {
                                    Ok(is_next) if !is_next => continue,
                                    Ok(_) => {}
                                    Err(e) => return Err(e.into()),
                                }
                            }

                            _ => { /* Nothing to do */ }
                        },
                        Err(_) => { /* Nothing to do */ }
                    },
                }

                // 未开始复制
                if !self.state.rpl_start {
                    if !binlog_dump_gtid && is_read_real_binlog_event {
                        if self.state.is_default_ate_file_bytes() {
                            self.init_ate_file_bytes(&mut full_file_size, &mut pos, end_log_pos);
                        }
                        // pos=end_log_pos
                        // 到达指定的POS，开始复制
                        if pos >= request_pos as u64 {
                            self.state.rpl_start_event_with = RplStartEventWith::Current;
                            self.state.rpl_start = true;
                        }
                    }

                    if !self.state.rpl_start {
                        let gtid_output = if gtid.is_empty() {
                            String::new()
                        } else {
                            format!(", Gtid {}", gtid)
                        };
                        log::debug!(
                            "Event 0x{:02x} at {} {}, fast scan and ignored{}",
                            event_type,
                            binlog_filename,
                            end_log_pos,
                            gtid_output,
                        );
                        need_send_fake_gtid_list_event = true;
                        continue;
                    }
                }
                //
                self.write_ma_prelude_events(silent, &prelude_events)
                    .await?;
                // 发送Fake gtid_list
                if need_send_fake_gtid_list_event {
                    // 需要上一个事件的位点
                    self.write_fake_gtid_list_event(
                        silent,
                        header.server_id(),
                        last_pos,
                        &request_ma_gtid,
                    )
                    .await?;
                    need_send_fake_gtid_list_event = false;
                }

                // 为了验证ack
                self.state.with_pos(pos);

                let gtid_output = if gtid.is_empty() {
                    String::new()
                } else {
                    format!(", Gtid {}", gtid)
                };

                // 发送后续的事件
                self.write_event_v2(
                    silent,
                    Some(&event_header_buf),
                    &data,
                    self.current_need_ack & last_event_is_xid,
                    event_type,
                    gtid_output,
                    end_log_pos as u64,
                )
                .await?;
            }

            self.write_ma_prelude_events(silent, &prelude_events)
                .await?;
            if need_send_fake_gtid_list_event {
                self.write_fake_gtid_list_event(
                    silent,
                    sysvars().server_id() as u32,
                    pos,
                    &request_ma_gtid,
                )
                .await?;
            }

            log::debug!("binlog_dump_v3::pos: {}", pos);
            log::debug!(
                "binlog_dump_v3::file_size: {}, full_file_size: {}",
                file_size,
                full_file_size
            );
            log::debug!("binlog_dump_v3::binlog_dump_gtid: {}", binlog_dump_gtid);
            log::debug!("binlog_dump_v3::prev: {}", prev);
            log::debug!("binlog_dump_v3::rpl_start: {}", self.state.rpl_start);

            let skip_bytes = if self.state.ate_file_bytes() > 0 {
                self.state.ate_file_bytes() as u64
            } else {
                0
            };
            let kb = (full_file_size - skip_bytes).div_ceil(1024) as u64;
            let elapsed = start_time.elapsed().as_secs();

            #[cfg(not(feature = "ogr"))]
            log::info!(
                "Estimated speed: {} KB/s, file: {}, elapsed: {}s, skip: {}",
                if elapsed > 0 {
                    kb.div_ceil(elapsed)
                } else {
                    kb
                },
                binlog_filename,
                elapsed,
                skip_bytes
            );

            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    break 'outer;
                };
                let Some(file) = reader.reader_mut() else {
                    log::error!("event_reader file is none, break");
                    break 'outer;
                };

                log::info!(
                    "Estimated speed: {} KB/s, file: {}, elapsed: {}s, io-wait: {}s, net-wait: {}s, read: {}s, skip: {}",
                    if elapsed > 0 {
                        kb.div_ceil(elapsed)
                    } else {
                        kb
                    },
                    binlog_filename,
                    elapsed,
                    file.read_io_wait().await?,
                    self.net_wait.as_secs(),
                    read_duration.as_secs(),
                    skip_bytes
                );
            }

            // 非GTID模式，不用反向查找
            if prev {
                continue;
            }

            // 切换到下一个文件（如有）

            #[cfg(not(feature = "ogr"))]
            {
                filename = match self.event_reader.next_file().await? {
                    Some(f) => {
                        // 需要发送前奏事件
                        self.state.need_send_prelude_events = true;
                        f.clone()
                    }
                    None => {
                        log::debug!("No more binlog files");
                        break 'outer;
                    }
                };
            }
            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    break 'outer;
                };
                let Some(f) = reader.next_file().await? else {
                    log::debug!("No more binlog files");
                    break 'outer;
                };
                // 需要发送前奏事件
                self.state.need_send_prelude_events = true;
                filename = f.clone();
            }
        }

        self.current_need_ack = last_event_is_xid;
        self.idle_binlog_dump_stream();

        self.state.with_filename(filename);
        self.state.with_filesize(file_size);
        self.state.with_pos(pos);

        log::debug!("binlog_dump_v3...end...");

        Ok(self.state.clone())
    }

    // 当通过FILE_POS读取事件时，Fake Ratate Event的 POS=request_pos；通过GTID读取时，通常为4
    // 主要是要计算 Fake Gtid List事件，事件中end_log_pos可以决定slave读取的位置
    async fn write_ma_prelude_events(
        &mut self,
        silent: bool,
        prelude_events: &Vec<MaPreludeEvent>,
    ) -> Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        if !self.state.need_send_prelude_events {
            return Ok(());
        }

        log::debug!("write_ma_prelude_events: {:?}", prelude_events);
        for prelude_event in prelude_events {
            match prelude_event {
                MaPreludeEvent::FormatDescription(data)
                | MaPreludeEvent::BinlogCheckpoint(data)
                | MaPreludeEvent::GtidList(data)
                | MaPreludeEvent::FakeRotate(data) => {
                    let header = BinlogEventHeader::deserialize(
                        (),
                        &mut ParseBuf(&data[..BinlogEventHeader::LEN]),
                    )?;
                    self.write_event_v2(
                        silent,
                        None,
                        data,
                        false,
                        header.event_type_raw(),
                        String::new(),
                        header.log_pos() as u64,
                    )
                    .await?;
                } // _ => { /*Fake Gtid List*/ }
            }
        }
        self.state.need_send_prelude_events = false;
        Ok(())
    }

    // async fn get_binlog_file_buf(
    //     &mut self,
    //     filename: &String,
    //     file_size: &mut u64,
    // ) -> Result<io::BufReader<tokio::fs::File>, anyhow::Error> {
    //     let binlog_file = match self.binlog_index.get_binlog_file(filename).await {
    //         Ok(f) => f,
    //         Err(_) => {
    //             return Err(anyhow!(
    //                 "Could not find first log file name {:?} in binary log index file",
    //                 filename
    //             ));
    //         }
    //     };
    //     *file_size = binlog_file.metadata().await?.len();
    //     Ok(tokio::io::BufReader::with_capacity(1048576, binlog_file))
    // }

    // 发送假的gtid_list事件
    async fn write_fake_gtid_list_event(
        &mut self,
        silent: bool,
        server_id: u32,
        pos: u64,
        request_ma_gtid: &MaGtid,
    ) -> Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let data = ma_gtid_list_event2(
            server_id,
            pos as u32,
            vec![request_ma_gtid.clone()],
            self.binlog_checksum_alg == Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32),
        );

        self.write_event_v2(
            silent,
            None,
            &data,
            false,
            EventTypeExt::GTID_LIST_EVENT as u8,
            String::new(),
            pos,
        )
        .await?;

        Ok(())
    }

    // MySQL binlog dump
    async fn my_binlog_dump(
        &mut self,
        request_filename: Arc<str>,
        mut request_pos: u64,
        request_gtid_executed: &[Sid<'_>],
        binlog_dump_gtid: bool,
    ) -> Result<DumpState>
    where
        T: AsyncWrite + Unpin,
    {
        let replica_id = self.replica_info.server_id();
        let gtid_executed_strings = gtid_executed_to_strings(request_gtid_executed);
        log::info!(
            "Start binlog_dump to slave_server({}), pos({}, {}), using_gtid({}), gtid({})",
            replica_id,
            request_filename,
            request_pos,
            if binlog_dump_gtid { 1 } else { 0 },
            if !gtid_executed_strings.is_empty() {
                &gtid_executed_strings
            } else {
                "''"
            }
        );
        let silent = sysvars().silent();

        // 解决：
        // 1、异步读取事件
        // 2、通过GTID查找下一个GTID的位点
        // 3、如果GTID指定的是0-1-0（即开头的位点），则表示从第一个事件开始
        //
        // 每次进来都要关闭空闲状态
        self.init_binlog_dump_stream();
        // 按需初始化
        #[cfg(feature = "ogr")]
        if self.event_reader.is_none() {
            self.init_ogr_instance().await?;
        }

        let mut last_event_is_xid = false;

        // 开始读取文件解析
        let mut filename = self
            .get_binlog_filename(&request_filename, binlog_dump_gtid)
            .await?;
        // 是否已经开始复制

        // 当前文件大小
        let mut file_size;
        // 整个文件的大小，包含源库没有发送过来的事件，从log_end_pos可以找到整个文件大小
        let mut full_file_size;
        // 当前的 POS
        let mut pos: u64;
        // 发送前奏事件的情况有3点：
        // 1、指定GTID从头开始读
        // 2、指定GTID从中间开始读，且突然断开连接，日志无更新时，需要发送前奏事件
        // 3、指定FILE_POS开始读

        // 如果PREVIOUS_GTIDS_EVENT事件是一样的，那么说明已经读取过这个文件
        // 比如存在多个binlog文件
        // mysql-bin.000001 --- 只有1/3
        // mysql-bin.000001 --- 只有1/2
        // mysql-bin.000001 --- 完整
        // mysql-bin.000002
        // 标识一个文件是否已经读过，只能通过PREVIOUS_GTIDS_EVENT事件了。
        //
        // PREVIOUS_GTIDS_EVENT: offset
        let mut m_previous_gtids_events = HashMap::new();

        let mut event_header_buf = Vec::with_capacity(BinlogEventHeader::LEN);
        let mut data: Vec<u8> = Vec::with_capacity(MAX_EVENT_BODY_SIZE);

        let channel_name = sysvars().default_channel().unwrap_or_default();

        'outer: loop {
            // 更新文件名
            pos = 0;
            self.state.with_filename(filename.clone());

            #[cfg(not(feature = "ogr"))]
            {
                file_size = self.event_reader.file_size();
            }

            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    file_size = 0;
                    break 'outer;
                };

                file_size = reader.file_size();
            }
            let binlog_filename = to_real_filename(&channel_name, &filename);

            log::debug!(
                "Start with binlog file {:?} {:?}, GTID: {:?}, rpl_start: {}, request_pos: {}, file_size: {}",
                binlog_filename,
                pos,
                gtid_executed_strings,
                self.state.rpl_start,
                request_pos,
                file_size
            );

            // 校验文件头
            #[cfg(not(feature = "ogr"))]
            {
                check_binlog_header(self.event_reader.reader_mut(), &mut pos).await?;
            }

            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    break 'outer;
                };
                let Some(file) = reader.reader_mut() else {
                    log::error!("event_reader file is none, break");
                    break 'outer;
                };
                check_binlog_header(file, &mut pos).await?;
            }

            // 指的是binlog日志缺失多少字节（增量日志文件）
            // 计算规则：通过第一个GTID事件中的end_log_pos-pos
            // binlog文件大小，应该包含ate_file_bytes的大小
            full_file_size = file_size;

            if !self.state.is_default_ate_file_bytes() {
                self.seek_start_pos(&mut pos, &mut full_file_size, request_pos)
                    .await?;
            }

            let mut prev = false;
            let mut gtid = String::new();

            // 是否开始真实的binlog事件
            let mut is_read_real_binlog_event = false;

            // 前奏事件
            let mut prelude_events: Vec<MyPreludeEvent> = Vec::with_capacity(8);

            // 上一个POS
            let mut last_pos;

            // 通过previous_gtids_event中的GTID来标识一个文件。
            // previous_gtids_event 中的GTID一样，那就是说明是同一个文件
            let mut s_previous_gtids_event = String::new();

            'inner: loop {
                if self.canceller.is_cancelled() {
                    break 'outer;
                }
                self.state.with_pos(pos);
                if !gtid.is_empty() {
                    gtid.clear();
                }

                // 文件读取到最后
                if full_file_size == pos {
                    // 读取到最新的GTID了，
                    // 没有最新的事件
                    match self.state.rpl_start_event_with {
                        RplStartEventWith::Next => {
                            // 这里和mariadb还是有区别。
                            // mysql Fake_Rotate_event 和 FDE 在前面已发送，读到最后时，开启复制
                            log::debug!("read binlog file to end.");
                            if !self.state.rpl_start {
                                self.state.rpl_start = true;
                            }
                            break 'inner;
                        }
                        RplStartEventWith::Current if self.state.rpl_start => break 'inner,
                        _ => {}
                    }

                    // 找不到对应的GTID，切换到上一个文件
                    if binlog_dump_gtid && !self.state.rpl_start {
                        #[cfg(not(feature = "ogr"))]
                        {
                            filename = match self.event_reader.previous_file().await? {
                                Some(f) => f.clone(),
                                // 无其他binlog文件
                                None => {
                                    return Err(anyhow!(
                                        "GTID {:?} is not found, exit",
                                        gtid_executed_strings
                                    ));
                                }
                            };
                        }

                        #[cfg(feature = "ogr")]
                        {
                            let Some(reader) = &mut self.event_reader else {
                                log::error!("event_reader is none, break");
                                break 'outer;
                            };
                            let Some(f) = reader.previous_file().await? else {
                                return Err(anyhow!(
                                    "GTID {:?} is not found, exit",
                                    gtid_executed_strings
                                ));
                            };
                            filename = f.clone();
                        }

                        log::info!("Switch to binlog file {}", filename);
                        prev = true;
                        break 'inner;
                    }
                }

                unsafe {
                    event_header_buf.set_len(BinlogEventHeader::LEN);
                }

                #[cfg(not(feature = "ogr"))]
                {
                    if let Err(_e) = self
                        .event_reader
                        .reader_mut()
                        .read_exact(&mut event_header_buf)
                        .await
                    {
                        break;
                    }
                }

                #[cfg(feature = "ogr")]
                {
                    let Some(reader) = &mut self.event_reader else {
                        log::error!("event_reader is none, break");
                        break 'outer;
                    };
                    let Some(file) = reader.reader_mut() else {
                        log::error!("event_reader file is none, break");
                        break 'outer;
                    };
                    if let Err(_e) = file.read_exact(&mut event_header_buf).await {
                        break;
                    }
                }

                let header = BinlogEventHeader::deserialize((), &mut ParseBuf(&event_header_buf))?;
                // 上游数据库id
                let server_id = header.server_id();
                if server_id == replica_id {
                    return Err(anyhow!(
                        "Fatal error: The slave I/O thread stops because master and slave have equal MySQL server ids({}); these ids must be different for replication to work",
                        replica_id
                    ));
                }

                let event_body_len = header
                    .event_size()
                    .checked_sub(BinlogEventHeader::LEN as u32)
                    .ok_or_else(|| anyhow!("invalid event size"))?
                    as usize;

                if event_body_len > MAX_EVENT_BODY_SIZE {
                    return Err(anyhow!("event body too large: {}", event_body_len));
                }

                if data.capacity() < event_body_len {
                    data.reserve(event_body_len - data.capacity());
                }
                unsafe {
                    data.set_len(event_body_len);
                }

                #[cfg(not(feature = "ogr"))]
                {
                    if let Err(_e) = self
                        .event_reader
                        .reader_mut()
                        .read_exact(&mut data[..])
                        .await
                    {
                        break;
                    }
                }
                #[cfg(feature = "ogr")]
                {
                    let Some(reader) = &mut self.event_reader else {
                        log::error!("event_reader is none, break");
                        break 'outer;
                    };
                    let Some(file) = reader.reader_mut() else {
                        log::error!("event_reader file is none, break");
                        break 'outer;
                    };
                    if let Err(_e) = file.read_exact(&mut data[..]).await {
                        break;
                    }
                }
                last_pos = pos;
                pos += header.event_size() as u64;

                last_event_is_xid = false;
                let event_type = header.event_type_raw();
                let end_log_pos = header.log_pos();

                log::trace!(
                    "event_type: 0x{:02x}, end_log_pos: {:?}, pos: {}",
                    event_type,
                    end_log_pos,
                    pos,
                );

                // 判断当前事件是否为"真实"事件
                match header.event_type()? {
                    EventType::PREVIOUS_GTIDS_EVENT | EventType::FORMAT_DESCRIPTION_EVENT => {}
                    _ => {
                        if !is_read_real_binlog_event && request_pos > pos {
                            // 如果开始真实事件，而且中途断开连接，比如认为stop或程序异常重启时，
                            // 不应该发送前奏事件，否则slave请求时会把前奏事件作为真实事件。当再次断开时，请求的位点会不正确
                            // 如请求如下：
                            // 1) LOGFILE_POS
                            // 2) 断开
                            // 3) 重连请求LOG_POS正确 g
                            // 4) 发送前奏事件，下游slave位点会加上 384 (把FDE等事件作为真实事件)
                            // 5) 再次断开
                            // 6) 重连（请求位点错误，BINLOG文件中找不到正确位点）
                            // 解决办法：就是当请求位点大于当前位点（非FDE和GLE事件），则清空前奏事件，不发送
                            log::debug!(
                                "Skip sending prelude events, request_pos: {}, current pos: {}",
                                request_pos,
                                pos
                            );
                            self.state.need_send_prelude_events = false;
                            prelude_events.clear();
                        }
                        is_read_real_binlog_event = true;
                    }
                }

                match header.event_type()? {
                    EventType::ROTATE_EVENT if self.state.rpl_start && full_file_size == pos => {
                        // 最后一个事件
                        request_pos = BinlogFileHeader::LEN as u64;
                    }
                    EventType::FORMAT_DESCRIPTION_EVENT => {
                        let mut raw = Vec::new();
                        raw.extend_from_slice(&event_header_buf);
                        raw.extend_from_slice(&data);
                        let event = Event::read(
                            &FormatDescriptionEvent::new(
                                mysql_async::binlog::BinlogVersion::Version4,
                            ),
                            &raw[..],
                        )?;

                        let ev = match event.read_data()?.unwrap() {
                            EventData::FormatDescriptionEvent(ev) => ev,
                            _ => continue,
                        };

                        // 如果是MariaDB的日志，则直接抛出错误
                        if MARIADB_VERSION_RE.is_match(&ev.server_version()) {
                            return Err(anyhow!(
                                "Parse Error: This is a MariaDB binary log, format error"
                            ));
                        }

                        if let Ok(checksum_alg) = ev.footer().get_checksum_alg() {
                            self.binlog_checksum_alg = checksum_alg;
                        }

                        // 重连请求过来，但是没有新的事件读取
                        if !binlog_dump_gtid
                            && binlog_filename == *request_filename
                            && full_file_size == request_pos as u64
                        {
                            // 已经在读取到最后
                            pos = request_pos.into();
                            log::info!("No Change Events.");
                            break 'outer;
                        }

                        // 前奏事件
                        if self.state.need_send_prelude_events {
                            prelude_events.push(MyPreludeEvent::FakeRotate(my_fake_rotate_event(
                                header.server_id(),
                                binlog_filename.as_bytes(),
                                self.binlog_checksum_alg
                                    == Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32),
                                last_pos,
                            )));
                            prelude_events.push(MyPreludeEvent::FormatDescription(raw[..].into()));
                        }
                        continue;
                    }
                    EventType::PREVIOUS_GTIDS_EVENT => {
                        // 查找GTID是否在GTID_LIST里
                        if !self.state.rpl_start && binlog_dump_gtid {
                            let previous_gtids_event =
                                PreviousGtidsEvent::deserialize((), &mut ParseBuf(&data))?;

                            s_previous_gtids_event = previous_gtids_event.to_string();

                            log::debug!("previous_gtids_event: {:?}", previous_gtids_event);
                            // 当前的previous_gtids_event为空，则在当前的文件中查找
                            match self
                                .my_check_start_file(
                                    &previous_gtids_event.sid_list()[..],
                                    request_gtid_executed,
                                    &mut filename,
                                )
                                .await
                            {
                                // 切换至上一个文件
                                Ok(is_current_file) if !is_current_file => {
                                    prev = true;
                                    break 'inner;
                                }
                                Ok(_) => {}
                                Err(e) => return Err(e.into()),
                            };
                        }

                        // 添加至前奏事件
                        if self.state.need_send_prelude_events {
                            let mut raw = Vec::new();
                            raw.extend_from_slice(&event_header_buf);
                            raw.extend_from_slice(&data);
                            prelude_events.push(MyPreludeEvent::PreviousGtids(raw[..].into()));
                        }
                        continue;
                    }

                    EventType::GTID_EVENT => {
                        // mysql 5.6.51 .... can't parse: buf doesn't have enough data
                        let gtid_event = SimpleGtidEvent::deserialize((), &mut ParseBuf(&data))?;
                        gtid = format!(
                            "{}:{}",
                            Uuid::from_bytes(gtid_event.sid()).to_string(),
                            gtid_event.gno()
                        );

                        self.init_ate_file_bytes(&mut full_file_size, &mut pos, end_log_pos);

                        // GTID查找功能
                        if binlog_dump_gtid && !self.state.rpl_start {
                            start_rpl_event_with_gtid_executed(
                                &mut self.state.rpl_start_event_with,
                                server_id,
                                request_gtid_executed,
                                gtid_event.sid(),
                                gtid_event.gno(),
                            )?;
                        }

                        // 查找GTID
                        match self
                            .check_start_pos(
                                &mut pos,
                                end_log_pos,
                                request_pos,
                                binlog_dump_gtid,
                                full_file_size,
                            )
                            .await
                        {
                            Ok(is_next) if !is_next => continue,
                            Ok(_) => {}
                            Err(e) => return Err(e.into()),
                        }
                    }
                    EventType::XID_EVENT => {
                        last_event_is_xid = true;
                    }
                    _ => { /*Nothing to do*/ }
                }
                // 未开始复制
                if !self.state.rpl_start {
                    if !binlog_dump_gtid && is_read_real_binlog_event {
                        if self.state.is_default_ate_file_bytes() {
                            self.init_ate_file_bytes(&mut full_file_size, &mut pos, end_log_pos);
                        }
                        // pos=end_log_pos
                        // 到达指定的POS，开始复制
                        if pos >= request_pos as u64 {
                            log::debug!(
                                "Set rpl_start_event_with {:?} to {:?}",
                                self.state.rpl_start_event_with,
                                RplStartEventWith::Current
                            );
                            self.state.rpl_start_event_with = RplStartEventWith::Current;
                            self.state.rpl_start = true;
                        }
                    }

                    if !self.state.rpl_start {
                        let gtid_output = if gtid.is_empty() {
                            String::new()
                        } else {
                            format!(", Gtid {}", gtid)
                        };
                        log::debug!(
                            "Event 0x{:02x} at {} {}, fast scan and ignored{}",
                            event_type,
                            binlog_filename,
                            end_log_pos,
                            gtid_output,
                        );
                        continue;
                    }
                }

                // 发送前奏事件，如果有必要
                self.write_my_prelude_events(silent, &prelude_events, Some(last_pos))
                    .await?;

                // 为了验证ack
                self.state.with_pos(pos);
                let gtid_output = if gtid.is_empty() {
                    String::new()
                } else {
                    format!(", Gtid {}", gtid)
                };

                // 发送后续的事件
                self.write_event_v2(
                    silent,
                    Some(&event_header_buf),
                    &data,
                    self.current_need_ack & last_event_is_xid,
                    event_type,
                    gtid_output,
                    end_log_pos as u64,
                )
                .await?;
            }

            // 记录当前文件的offset，后续有相同的文件可以跳过这部分内容。
            m_previous_gtids_events.insert(s_previous_gtids_event, pos);

            // 发送前奏事件，如果有必要
            self.write_my_prelude_events(silent, &prelude_events, Some(pos))
                .await?;

            log::debug!("binlog_dump_v3::pos: {}", pos);
            log::debug!(
                "binlog_dump_v3::file_size: {}, full_file_size: {}",
                file_size,
                full_file_size
            );
            log::debug!("binlog_dump_v3::binlog_dump_gtid: {}", binlog_dump_gtid);
            log::debug!("binlog_dump_v3::prev: {}", prev);
            log::debug!("binlog_dump_v3::rpl_start: {}", self.state.rpl_start);

            // 非GTID模式，不用反向查找
            if prev {
                continue;
            }

            // 切换到下一个文件（如有）
            #[cfg(not(feature = "ogr"))]
            {
                filename = match self.event_reader.next_file().await? {
                    Some(f) => {
                        self.state.need_send_prelude_events = true;
                        f.clone()
                    }
                    None => {
                        log::debug!("No more binlog files");
                        break 'outer;
                    }
                };
            }
            #[cfg(feature = "ogr")]
            {
                let Some(reader) = &mut self.event_reader else {
                    log::error!("event_reader is none, break");
                    break 'outer;
                };
                let Some(f) = reader.next_file().await? else {
                    log::debug!("No more binlog files");
                    break 'outer;
                };

                self.state.need_send_prelude_events = true;
                filename = f.clone();
            }
        }

        self.current_need_ack = last_event_is_xid;
        self.idle_binlog_dump_stream();

        self.state.with_filename(filename);
        self.state.with_filesize(file_size);
        self.state.with_pos(pos);

        log::debug!("binlog_dump_v3...end...");

        Ok(self.state.clone())
    }

    // 发送前奏事件
    // 当重连的时候, 构建的FakeRotate事件中的pos需要从 FakeRotate (1) -> FormatDescription (2) -> PreviousGtids (3) 开始
    // 也就是需要从1
    async fn write_my_prelude_events(
        &mut self,
        silent: bool,
        prelude_events: &Vec<MyPreludeEvent>,
        pos: Option<u64>,
    ) -> Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        if !self.state.need_send_prelude_events {
            return Ok(());
        }

        let mut offset: u64 = 0;

        // 计算FDE事件大小,主要用于构造Fake Rotate Event
        if pos.is_some() {
            for event in prelude_events {
                match event {
                    MyPreludeEvent::PreviousGtids(data)
                    | MyPreludeEvent::FormatDescription(data) => {
                        if let Some(n) = offset.checked_add(data.len() as u64) {
                            offset = n;
                        }
                    }
                    _ => {}
                }
            }
        }

        log::debug!(
            "write_my_prelude_events::pos: {:?}, offset: {:?}",
            pos,
            offset
        );

        for event in prelude_events {
            match event {
                MyPreludeEvent::PreviousGtids(data) | MyPreludeEvent::FormatDescription(data) => {
                    let header = BinlogEventHeader::deserialize(
                        (),
                        &mut ParseBuf(&data[..BinlogEventHeader::LEN]),
                    )?;
                    self.write_event_v2(
                        silent,
                        None,
                        data,
                        false,
                        header.event_type_raw(),
                        String::new(),
                        header.log_pos() as u64,
                    )
                    .await?;
                }
                MyPreludeEvent::FakeRotate(data) => {
                    let header = BinlogEventHeader::deserialize(
                        (),
                        &mut ParseBuf(&data[..BinlogEventHeader::LEN]),
                    )?;
                    let (pos, raw) = match pos {
                        Some(pos) => (
                            pos - offset,
                            my_fake_rotate_event(
                                header.server_id(),
                                self.state.filename_stripped().as_bytes(),
                                self.binlog_checksum_alg
                                    == Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32),
                                pos - offset,
                            ),
                        ),
                        None => (header.log_pos() as u64, data.clone()),
                    };
                    self.write_event_v2(
                        silent,
                        None,
                        &raw,
                        false,
                        header.event_type_raw(),
                        String::new(),
                        pos,
                    )
                    .await?;
                }
            }
        }

        self.state.need_send_prelude_events = false;

        Ok(())
    }

    // 指的是binlog日志缺失多少字节（增量日志文件）
    // 初始化ate_file_bytes
    fn init_ate_file_bytes(&mut self, full_file_size: &mut u64, pos: &mut u64, end_log_pos: u32) {
        if self.state.is_default_ate_file_bytes() {
            self.state
                .with_ate_file_bytes(end_log_pos as i64 - *pos as i64);
            *full_file_size += self.state.ate_file_bytes as u64;
            log::debug!(
                "ate_file_bytes: {}, full_file_size: {}",
                self.state.ate_file_bytes,
                full_file_size
            );
            // 校正POS位点信息
            log::debug!(
                "Reset pos {} to {}, ate_file_bytes: {}",
                pos,
                end_log_pos,
                self.state.ate_file_bytes
            );
            *pos = end_log_pos as u64;
        }
    }

    // 监控到binlog日志变化后,需要考虑超大文件的情况
    // 增量读取日志时,需要切到对应的偏移量读取
    async fn seek_start_pos(
        &mut self,
        pos: &mut u64,
        full_file_size: &mut u64,
        request_pos: u64,
    ) -> Result<()> {
        if request_pos == BinlogFileHeader::LEN as u64 {
            return Ok(());
        }

        let eta_size = self.state.ate_file_bytes as u64;
        *full_file_size += eta_size;
        // 正常文件，不缺失内容的情况下
        let offset = request_pos as u64 - eta_size;
        log::debug!("offset: {}", offset);

        #[cfg(not(feature = "ogr"))]
        {
            self.event_reader
                .reader_mut()
                .seek(std::io::SeekFrom::Start(offset))
                .await?;
        }
        #[cfg(feature = "ogr")]
        {
            if let Some(reader) = &mut self.event_reader {
                if let Some(file) = reader.reader_mut() {
                    file.seek(std::io::SeekFrom::Start(offset)).await?;
                } else {
                    return Err(anyhow!("OGR Reader file is none"));
                }
            } else {
                return Err(anyhow!("OGR Reader not initialized"));
            }
        }

        log::debug!("Reset pos {} to {}", pos, request_pos);
        *pos = request_pos as u64;
        self.start_rpl();

        Ok(())
    }

    fn start_rpl(&mut self) {
        self.state.rpl_start = true;
        log::debug!(
            "Set rpl_start_event_with {:?} to {:?}",
            self.state.rpl_start_event_with,
            RplStartEventWith::Current
        );
        self.state.rpl_start_event_with = RplStartEventWith::Current;
    }

    // 通过rpl_start_event_with来判断当前的事件是否符合发送到slave,
    //
    /// ret: false, 不继续，直接continue
    ///
    async fn check_start_pos(
        &mut self,
        pos: &mut u64,
        end_log_pos: u32,
        request_pos: u64,
        binlog_dump_gtid: bool,
        full_file_size: u64,
    ) -> Result<bool> {
        // 如果通过FILE_POS请求的话，需要切换到指定的POS
        // 直接切换到对应的位点
        if !binlog_dump_gtid && !self.state.rpl_start && full_file_size == request_pos {
            // 最后
            if *pos != end_log_pos as u64 {
                log::debug!("Reset pos {} to {}", pos, end_log_pos);
                *pos = end_log_pos as u64;
            }
            self.start_rpl();
            return Ok(false);
        }

        match self.state.rpl_start_event_with {
            RplStartEventWith::Current => {
                if *pos != end_log_pos as u64 {
                    log::debug!("Reset pos {} to {}", pos, end_log_pos);
                    *pos = end_log_pos as u64;
                }

                self.start_rpl();
                return Ok(true);
            }
            _ => {}
        }

        // FILE_POS模式
        if !binlog_dump_gtid && !self.state.rpl_start {
            // 切换偏移量
            if request_pos > end_log_pos as u64 {
                // 正常文件，不缺失内容的情况下
                let eta_size = self.state.ate_file_bytes as u64;
                let offset = (request_pos - eta_size) - (end_log_pos as u64 - eta_size);
                log::debug!("offset: {}", offset);

                #[cfg(not(feature = "ogr"))]
                {
                    self.event_reader
                        .reader_mut()
                        .seek(std::io::SeekFrom::Current(offset as i64))
                        .await?;
                }
                #[cfg(feature = "ogr")]
                {
                    if let Some(reader) = &mut self.event_reader {
                        if let Some(file) = reader.reader_mut() {
                            file.seek(std::io::SeekFrom::Current(offset as i64)).await?;
                        } else {
                            return Err(anyhow!("OGR Reader file is none"));
                        }
                    } else {
                        return Err(anyhow!("OGR Reader not initialized"));
                    }
                }

                // 这种方式必须要保证binlog是完整的。
                // self.event_reader
                //     .reader_mut()
                //     .seek(std::io::SeekFrom::Start(request_pos))
                //     .await?;

                log::debug!("Reset pos {} to {}", pos, request_pos);
                *pos = request_pos;
                self.start_rpl();

                return Ok(false);
            }

            if request_pos == end_log_pos as u64 {
                log::debug!("Reset pos {} to {}", pos, request_pos);
                *pos = request_pos;
            } else {
                log::debug!("Reset pos {} to {}", pos, end_log_pos);
                *pos = end_log_pos as u64;
            }
            self.start_rpl();
        }

        Ok(true)
    }

    // 通过第一个事件gtid_list_event来判断请求的GTID是否在这个文件内
    async fn ma_check_start_file(
        &mut self,
        gtid_list_event: &MaGtidListEvent,
        request_ma_gtid: &MaGtid,
        filename: &mut String,
    ) -> Result<bool> {
        let find_prev = match start_rpl_event_with_gtid_list(
            &mut self.state.rpl_start_event_with,
            &request_ma_gtid,
            gtid_list_event,
        ) {
            Ok(value) => value,
            Err(e) => {
                return Err(e.into());
            }
        };

        if !find_prev {
            // 快速扫描GTID中的序列号
            // 不匹配的话，直接跳过这个文件
            // 切换文件到index文件中上一个文件

            #[cfg(not(feature = "ogr"))]
            {
                match self.event_reader.previous_file().await? {
                    Some(f) => {
                        filename.clear();
                        filename.push_str(&f);
                    }
                    // 无其他binlog文件
                    None => {
                        return Err(anyhow!(
                            "GTID {:?} is not in {}",
                            request_ma_gtid.to_string(),
                            self.state.filename()
                        ));
                    }
                };
            }
            #[cfg(feature = "ogr")]
            {
                if let Some(reader) = &mut self.event_reader {
                    match reader.previous_file().await? {
                        Some(f) => {
                            filename.clear();
                            filename.push_str(&f);
                        }
                        // 无其他binlog文件
                        None => {
                            return Err(anyhow!(
                                "GTID {:?} is not in {}",
                                request_ma_gtid.to_string(),
                                self.state.filename()
                            ));
                        }
                    };
                } else {
                    return Err(anyhow!("OGR Reader not initialized"));
                }
            }

            log::debug!("Switch to binlog file {}", filename);
            return Ok(false);
        }
        //
        log::debug!(
            "GTID {} will start with {:?} in the binlog file {}",
            request_ma_gtid.to_string(),
            self.state.rpl_start_event_with,
            filename
        );

        Ok(true)
    }

    // 通过第一个事件previous_gtids_event来判断请求的GTID是否在这个文件内
    async fn my_check_start_file(
        &mut self,
        previous_gtids: &[Sid<'_>],
        request_gtid_executed: &[Sid<'_>],
        filename: &mut String,
    ) -> Result<bool> {
        if !previous_gtids.is_empty() {
            // 如果传入的GTID是空的话，那就需要需要在上一个文件找
            let mut find_prev = request_gtid_executed.is_empty();
            let mut is_current_file = false;
            for sid in previous_gtids {
                for gtid_executed_sid in request_gtid_executed {
                    if sid.uuid() != gtid_executed_sid.uuid() {
                        continue;
                    }
                    is_current_file |= match is_after_previous_gtid(
                        sid.intervals(),
                        gtid_executed_sid.intervals(),
                    ) {
                        Ok(flags) => flags,
                        Err(e) => {
                            return Err(e.into());
                        }
                    };
                }
            }
            find_prev |= !is_current_file;
            if find_prev {
                // 快速扫描GTID中的序列号
                // 不匹配的话，直接跳过这个文件
                // 切换文件到index文件中上一个文件

                #[cfg(not(feature = "ogr"))]
                {
                    match self.event_reader.previous_file().await? {
                        Some(f) => {
                            filename.clear();
                            filename.push_str(&f);
                        }
                        // 无其他binlog文件
                        None => {
                            return Err(anyhow!(
                                "GTID {:?} is not in {}",
                                request_gtid_executed,
                                self.state.filename()
                            ));
                        }
                    };
                }
                #[cfg(feature = "ogr")]
                {
                    if let Some(reader) = &mut self.event_reader {
                        match reader.previous_file().await? {
                            Some(f) => {
                                filename.clear();
                                filename.push_str(&f);
                            }
                            // 无其他binlog文件
                            None => {
                                return Err(anyhow!(
                                    "GTID {:?} is not in {}",
                                    request_gtid_executed,
                                    self.state.filename()
                                ));
                            }
                        };
                    } else {
                        return Err(anyhow!("OGR Reader not initialized"));
                    }
                }
                log::debug!("Switch to binlog file {}", filename);
                return Ok(false);
            }
            // GTID在本文件中
            log::debug!(
                "GTID {:?} in the binlog file {}",
                request_gtid_executed,
                filename
            );
        } else {
            // previous_gtids_event.sid_list().is_empty()
            // 从当前文件，当前事件开始，这个场景比较特殊
            // 从第一个事件开始就要发送给slave
            if request_gtid_executed.is_empty() {
                self.state.rpl_start_event_with = RplStartEventWith::Current;
                self.state.rpl_start = true;
            }
        }

        Ok(true)
    }

    // 在index文件中读取文件名
    async fn get_binlog_filename(
        &mut self,
        request_filename: &str,
        binlog_dump_gtid: bool,
    ) -> Result<String, anyhow::Error> {
        #[cfg(not(feature = "ogr"))]
        let filename = if binlog_dump_gtid {
            self.event_reader.last_file().await?
        } else {
            self.event_reader.find_file(request_filename).await?
        };

        #[cfg(feature = "ogr")]
        let filename = if let Some(reader) = &mut self.event_reader {
            if binlog_dump_gtid {
                reader.last_file().await?
            } else {
                reader.find_file(request_filename).await?
            }
        } else {
            return Err(anyhow!("OGR Reader not initialized"));
        };

        let filename = match filename {
            Some(filename) => filename,
            None => {
                return Err(anyhow!(
                    "Could not find first log file name {:?} in binary log index file",
                    request_filename
                ));
            }
        };
        Ok(filename)
    }

    pub async fn net_write_raw(&mut self, raw: &mut BytesMut) -> io::Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let src = self.encode(raw).unwrap();
        crate::mysqld::net_write_raw(self.write_half, &src[..], self.conn_id).await
    }

    // 更新线程状态
    // 线程结束后，将time更新为结束时间，后续可以通过show processlist查看Sleep时长
    pub fn com_end(&self) {
        // 更新状态
        if let Some(process) = get_process(self.conn_id) {
            update_process(
                self.conn_id,
                process
                    .with_time(unix_timestamp())
                    .with_info("")
                    .with_state("")
                    .with_command(ProcessCommand::Sleep),
            );
        }
    }

    //
    pub async fn post_error(
        &mut self,
        code: u16,
        state: Option<SqlState>,
        msg: String,
    ) -> io::Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let mut buf = BytesMut::new();
        let mut data = vec![];
        ErrPacket::Error(ServerError::new(
            code,
            state,
            msg.as_bytes(),
            self.client_capabilities,
        ))
        .serialize(&mut data);
        buf.extend_from_slice(&data);
        self.com_end();
        self.net_write_raw(&mut buf).await
    }

    pub async fn post_ok(&mut self, is_eof: bool) -> io::Result<()>
    where
        T: AsyncWrite + Unpin,
    {
        let mut buf = BytesMut::new();
        let mut data = vec![];
        OkPacket::new(
            0,
            0,
            server_status_flags(),
            0,
            String::new().as_bytes(),
            String::new().as_bytes(),
            self.client_capabilities,
            is_eof,
        )
        .serialize(&mut data);
        buf.extend_from_slice(&data);
        self.com_end();
        self.net_write_raw(&mut buf).await
    }
}

#[cfg(not(feature = "ogr"))]
async fn check_binlog_header(input: &mut Reader, pos: &mut u64) -> Result<(), anyhow::Error> {
    let mut file_header_buf = [0_u8; BinlogFileHeader::LEN];
    input.read_exact(&mut file_header_buf).await?;
    if file_header_buf != BinlogFileHeader::VALUE {
        return Err(anyhow!("invalid binlog file header"));
    }
    *pos += BinlogFileHeader::LEN as u64;
    Ok(())
}

#[cfg(feature = "ogr")]
async fn check_binlog_header(
    input: &mut HWoGRecorderAsyncFile,
    pos: &mut u64,
) -> Result<(), anyhow::Error> {
    let mut file_header_buf = [0_u8; BinlogFileHeader::LEN];
    input.read_exact(&mut file_header_buf).await?;
    if file_header_buf != BinlogFileHeader::VALUE {
        return Err(anyhow!("invalid binlog file header"));
    }
    *pos += BinlogFileHeader::LEN as u64;
    Ok(())
}

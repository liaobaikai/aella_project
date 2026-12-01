use anyhow::Result;
use bytes::BytesMut;
use mysql_async::consts::{CapabilityFlags, StatusFlags};
use mysql_common::{
    io::ParseBuf,
    misc::raw::Either,
    packets::{ComBinlogDump, SqlState},
    proto::{MyDeserialize, MySerialize},
};
use rsa::{
    RsaPrivateKey,
    pkcs8::{DecodePrivateKey, EncodePublicKey},
};
use std::{
    collections::HashMap,
    io::{self, Cursor},
    process::exit,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf},
    net::{TcpListener, TcpStream},
    select,
    sync::{mpsc, watch},
};
use tokio_rustls::TlsAcceptor;
use tokio_util::sync::CancellationToken;

#[cfg(not(feature = "ogr"))]
use crate::io::native::NativeEventReader;

use crate::{
    ABNORMAL_EXIT_CODE,
    auth::handshake::{Handshake, server_capabilities},
    codec::PacketCodec,
    com::{
        Feedback,
        query::{
            SqlCommand,
            select_func::unix_timestamp,
            sql_ext::{RplCommand, SourceInfo, StartUntil},
        },
    },
    consts::SEMI_SYNC_INDICATOR,
    dump::{DumpState, Dumper},
    global_locks::{
        CONN_BINLOG_DUMP_STREAM_ACK, SEMI_SYNC_ACK_LOCK, SHUTDOWN_FLAGS, add_process,
        add_rpl_slave_status, add_token, flush_all_rpl_slave_status, get_all_slave_info_with_map,
        get_channel_with_process_id, get_slave_info, next_connection_id, remove_token_and_process,
        stop_rpl_slave_status, update_process, update_rpl_slave_status, update_slave_info,
    },
    load_tls_config,
    packets::ComBinlogDumpGtid,
    process::{Process, ProcessCommand},
    rpl::{
        handle_rpl,
        info::SlaveInfo,
        rename_with_channel,
        status::{SlaveStatusBucket, get_rpl_slave_status_data},
    },
    variable::sysvars,
};

// 缓冲区大小
const READ_BUFFER_SIZE: usize = 0xFFFF;

// 单位：毫秒，频率500毫秒
// #[cfg(not(feature = "ogr"))]
// pub const INTERVAL: Duration = Duration::from_millis(500);

// #[cfg(not(feature = "ogr"))]
// pub const START_AFTER: Duration = Duration::from_millis(500);

// #[cfg(feature = "ogr")]
// pub const INTERVAL: Duration = Duration::from_millis(3000);

// #[cfg(feature = "ogr")]
// pub const START_AFTER: Duration = Duration::from_millis(3000);

macro_rules! my_bitflags {
    ($name:ident, $(#[$em:meta])+ $err:ident, $ty:path, $($def:tt)*) => {
        #[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, thiserror::Error)]
        $(#[$em])+
        pub struct $err(pub $ty);

        impl TryFrom<$ty> for $name {
            type Error = $err;

            fn try_from(val: $ty) -> std::result::Result<$name, $err> {
                $name::from_bits(val).ok_or_else(|| $err(val))
            }
        }

        impl From<$name> for $ty {
            fn from(val: $name) -> $ty {
                val.bits()
            }
        }

        impl Default for $name {
            fn default() -> $name {
                $name::empty()
            }
        }

        bitflags::bitflags! { $($def)* }
    };
}

my_bitflags! {
    StatusTypes,
    #[error("Unknown types in the raw value of StatusTypes (raw={0:b})")]
    UnknownStatusTypes,
    u8,

    /// 程序启动时需要根据这个类型判断是否需要启动对应的组件
    #[derive(PartialEq, Eq, Hash, Debug, Clone, Copy)]
    pub struct StatusTypes: u8 {
        // ` ` or 0x00 均表示 SLAVE_IO_STOP
        const STOP_ALL = 0x00;
        // SLAVE 在运行中，如果程序异常，启动仍需要拉起Slave IO
        const SLAVE_IO_RUNNING = 0x01;
        ////////////////////////////////////////
        // 出错后是否需要重连: Only SlaveInfo
        const SLAVE_IO_ERR_RECONNECT = 0x02;
        // 出错后是否直接退出: Only SlaveInfo
        const SLAVE_IO_ERR_EXIT = 0x04;
    }
}

//
pub fn server_status_flags() -> StatusFlags {
    StatusFlags::SERVER_STATUS_AUTOCOMMIT
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
pub enum ConnectionLifecycle {
    // 认证：首次握手，发送握手包
    // ConnectionInitialHandshake,
    // SSL
    ConnectionSSLExchange,

    // 握手响应
    ConnectionInitialHandshakeResponse,
    // 认证通过响应
    // ConnectionAuthenticationResponse,

    //
    CommandPhase,
    CommandBinlogDumpPhase,
}


pub enum MyCommand {
    // 客户端命令，比如start slave, stop slave, change master to等等
    Client(RplCommand),
    // 作为服务端提供日志给客户端的命令
    Server(WatchCommand),
    // kill 线程
    Kill(Vec<u32>, bool),
}

// 服务端监控命令
#[derive(Debug, Clone)]
pub enum WatchCommand {
    // 开始监控binlog变化
    StartBinlogFileWatch(DumpState),
    // 启动io线程
    StartSlave(Option<String>, SlaveInfo),
    // 更新slave线程信息
    UpdateSlave(Option<String>, Option<Vec<u8>>, SlaveInfo, Process),
    // Slave文件打开
    // SlaveRotate(String),
    // Slave写入事件
    // SlaveEvents(Vec<u8>),
    // 监控binlog变化
    // 变化后，获取文件名
    BinlogFileChange(DumpState),
    BinlogFilenameChange(DumpState),
    // 定时发送心跳事件给客户端
    Heartbeat,
    // 应答给客户端的消息
    _Reply(Vec<u8>),
    // code,state,msg,
    Err((u16, Option<SqlState>, String)),
    Ok(),
    // 未知
    Unready,
}

// 初始化服务端
pub async fn init_server(port: u16) -> Result<()> {
    let addr = ("0.0.0.0", port);
    let listener = TcpListener::bind(addr).await?;
    log::info!(
        "{} listen on {}:{}...",
        env!("CARGO_PKG_DESCRIPTION"),
        addr.0,
        addr.1
    );

    // 启动另一个线程，监控binlog日志是否有变化，主要是判断大小与relaylog文件大小
    // 如果有变化，通过另一个消息通道通知读取并往stream发送。
    // 如果没有变化，则继续等待。
    // 专门为复制定义的一个监听事件：Binlog dump_thread
    // 一个生产者对应多个消费者
    let (watch_tx, watch_rx) = watch::channel(WatchCommand::Unready);

    // 目前只支持一个io_thread启动
    // 专门为复制定义的一个监听事件：Binlog io_thread
    // 多个生产者对应一个消费者
    // 1、接收客户端命令
    // 2、接收服务端命令：比如开始监控binlog日志变化的事件
    let (com_tx, mut com_rx) = mpsc::channel::<MyCommand>(1024);

    tokio::spawn(async move {
        let global_var = sysvars();

        let mut watcher_intv = tokio::time::interval_at(
            tokio::time::Instant::now(),
            Duration::from_millis(global_var.coordinate_period() as u64),
        );

        let mut status_intv = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(3),
            Duration::from_secs(3),
        );

        let intv_secs = global_var.coordinate_period();
        log::debug!("Binlog watcher inited, running every {intv_secs} mills");

        #[cfg(not(feature = "ogr"))]
        let mut event_reader = {
            let log_bin_index = global_var.log_bin_index().clone();
            NativeEventReader::new(&log_bin_index, global_var.default_channel(), None, None).await
        };

        let mut dump_stat = DumpState::default();
        let mut io_thread_handles = HashMap::new();
        let mut start_binlog_file_watch = false;

        // I/O 线程的ID
        let mut slave_tid: u32 = 0;
        let coordinator_tid = next_connection_id();

        // 写入binlog事件后，通过此消息队列将状态写入文件（断点文件）
        let (async_tx, mut async_rx) = watch::channel(WatchCommand::Unready);

        // slave线程状态: channel_name, start_status=`true`
        let mut io_process_status: HashMap<String, bool> = HashMap::new();

        // 状态文件是全局唯一一个的
        if let Ok(buf) = get_rpl_slave_status_data().await {
            let bucket = SlaveStatusBucket::deserialize((), &mut ParseBuf(&buf)).unwrap();

            for (channel_name, ss) in bucket.0 {
                let new_channel_name = if channel_name.is_empty() {
                    None
                } else {
                    Some(channel_name.clone())
                };
                // 写回内存中
                let mut raw = Vec::new();
                ss.serialize(&mut raw);
                add_rpl_slave_status(&new_channel_name, raw);

                let master_info_file =
                    rename_with_channel(&sysvars().master_info_file(), &new_channel_name);
                // 只读文件
                if let Ok(file) = std::fs::OpenOptions::new()
                    .read(true)
                    .open(&master_info_file)
                {
                    let rdr = std::io::BufReader::new(file);
                    match serde_json::from_reader(rdr) {
                        Ok(value) => {
                            let mut si: SourceInfo = value;
                            {
                                // 获取锁
                                let mut all_slave_info = get_all_slave_info_with_map();
                                let slave_info = all_slave_info
                                    .entry(channel_name.clone())
                                    .or_insert(SlaveInfo::default());

                                slave_info.with_status(ss.status());
                                slave_info.with_source_server_id(ss.server_id());

                                match ss.mysql_flags() {
                                    Ok(flags) => slave_info.with_mysql_flags(flags),
                                    Err(e) => {
                                        log::error!(
                                            "Fatal Error: {} in {}",
                                            e,
                                            sysvars().slave_status_file()
                                        );
                                        exit(ABNORMAL_EXIT_CODE);
                                    }
                                }

                                si.with_source_log_file(Some(ss.log_filename().to_string()));
                                si.with_source_log_pos(Some(ss.log_pos()));
                                // si.with_source_use_gtid(source_use_gtid);

                                match ss.gtid() {
                                    Either::Left(ma_gtid) => {
                                        slave_info.with_gtid_slave_pos(ma_gtid.to_string());
                                        slave_info.with_gtid_current_pos(
                                            slave_info.gtid_slave_pos().clone(),
                                        );
                                    }
                                    Either::Right(slave_gtid_executed) => {
                                        let sids: Vec<String> = slave_gtid_executed
                                            .sid_list()
                                            .iter()
                                            .map(|sid| sid.to_string())
                                            .collect();
                                        slave_info.with_slave_gtid_executed(sids);
                                        slave_info
                                            .with_source_uuid(ss.server_uuid().unwrap_or_default());
                                    }
                                }
                                if !channel_name.is_empty() {
                                    si.with_channel_name(Some(channel_name.clone()));
                                }

                                slave_info.with_source_info(si.clone());

                                // 写入内存中
                                update_slave_info(&new_channel_name, slave_info.clone());
                                // 释放锁
                            }

                            // 启动复制线程
                            if ss.status().contains(StatusTypes::SLAVE_IO_RUNNING) {
                                let _ = handle_rpl(
                                    &mut io_thread_handles,
                                    RplCommand::StartSlave(
                                        StartUntil::NONE,
                                        None,
                                        new_channel_name,
                                    ),
                                    &mut slave_tid,
                                    false,
                                    async_tx.clone(),
                                    &mut io_process_status,
                                )
                                .await;
                            }
                        }

                        Err(e) => {
                            log::error!(
                                "master_info {} file parse failed, {:?}",
                                master_info_file.display(),
                                e
                            );
                        }
                    }
                }
            }
        }

        add_process(
            coordinator_tid,
            Process::new(
                coordinator_tid,
                "system user".to_owned(),
                Default::default(),
            )
            .with_command(ProcessCommand::Daemon)
            .with_state("Coordinator"),
        );

        // io线程是否活跃
        let mut is_io_active = false;

        'shutdown: loop {
            select! {
                Some(com) = com_rx.recv() => {
                    match com {
                        MyCommand::Kill(ids, is_shutdown) => {
                            for id in ids {
                                if let Some(handle) = io_thread_handles.remove(&id) {
                                    // 强制停止
                                    log::info!("Killed process slave I/O with conn_id: {}", id);
                                    handle.abort();
                                }
                                // 更新ss文件，避免程序重启后任务被自动启动
                                let channel_name = get_channel_with_process_id(id);
                                // 获取channel_name后清除process信息
                                remove_token_and_process(id);
                                //
                                io_process_status.remove(&channel_name.clone().unwrap_or_default());

                                // 不是shutdown命令，则不用启动了。
                                if !is_shutdown {
                                    let mut slave_info = get_slave_info(&channel_name);
                                    slave_info.with_status(StatusTypes::STOP_ALL);
                                    update_slave_info(&channel_name, slave_info);
                                    // 更新ss文件
                                    stop_rpl_slave_status(&channel_name);
                                    if let Err(e) = flush_all_rpl_slave_status().await {
                                        log::error!("flush_all_rpl_slave_status failed, {}", e);
                                    }
                                }
                            }
                            watch_tx.send(WatchCommand::Ok()).unwrap();

                            // 直接退出
                            if is_shutdown {
                                break 'shutdown;
                            }
                        }
                        MyCommand::Client(rpl_com) => {
                            // 目前只支持一个io_thread启动
                            if let Some(wc) = handle_rpl(&mut io_thread_handles, rpl_com, &mut slave_tid, true, async_tx.clone(), &mut io_process_status).await {
                                watch_tx.send(wc).unwrap();
                            }
                        }
                        MyCommand::Server(watch_com) => {
                            match watch_com {
                                WatchCommand::StartBinlogFileWatch(stat) => {
                                    dump_stat = stat;
                                    start_binlog_file_watch = true;
                                },
                                // 其他不处理
                                _ => {}
                            }
                        }
                    }
                }

                Ok(_) = async_rx.changed() => {
                    let watch_command: WatchCommand = async_rx.borrow_and_update().clone();
                    match watch_command {
                        WatchCommand::UpdateSlave(channel_name, slave_status, slave_info, process) => {
                            // 只需更新最新状态
                            if let Some(raw) = slave_status {
                                update_rpl_slave_status(&channel_name, raw);
                            }

                            let state = slave_info.state().clone();
                            update_slave_info(&channel_name, slave_info);
                            update_process(
                                process.pid(),
                                process.with_time(unix_timestamp()).with_state(&state),
                            );
                            is_io_active = true;
                        }
                        WatchCommand::StartSlave(channel_name, slave_info) => {
                            // 启动
                            update_slave_info(&channel_name, slave_info);
                            io_process_status.insert(channel_name.unwrap_or_default(), true);
                        }
                        // WatchCommand::StopSlave(channel_name, slave_info) => {
                        //     // 停止
                        //     update_slave_info(&channel_name, slave_info);
                        //     // 更新ss文件
                        //     stop_rpl_slave_status(&channel_name);
                        //     // 更新状态为已停止
                        //     io_process_status.remove(&channel_name.unwrap_or_default());
                        //     is_io_active = true;
                        // }
                        _ => {}
                    }
                }

                _ = status_intv.tick(), if is_io_active => {
                    // 3s 刷一下slave_status 到磁盘中
                    if let Err(e) = flush_all_rpl_slave_status().await {
                        log::error!("flush_all_rpl_slave_status failed, {}", e);
                    }
                    is_io_active = false;
                }

                // 定时
                _ = watcher_intv.tick(), if start_binlog_file_watch => {
                    // 一直监控relaylog文件，以及最后一个文件的大小，如果有变化，则发送通知，让子线程更新状态
                    #[cfg(feature = "ogr")]
                    let res = {
                        let Some(er) = &mut dump_stat.event_reader else {
                            log::error!("index changed watch failed, dump_stat event_reader is none");
                            start_binlog_file_watch = false;
                            continue;
                        };
                        er.changed().await
                    };
                    #[cfg(not(feature = "ogr"))]
                    let res = event_reader.changed().await;

                    let watch_file = match res {
                        Ok(f) => f,
                        Err(e) => {
                            log::error!("index changed watch failed, {}", e);
                            log::info!("start_binlog_file_watch switch to off");
                            // 文件读取失败。
                            start_binlog_file_watch = false;
                            continue;
                        }
                    };

                    // index文件无变化？
                    if let Some(new_filename) = watch_file {
                        if *dump_stat.filename() != new_filename {
                            log::debug!("Binlog filename changed...{new_filename}");
                            // 需要从上一个文件的上次开始读，否则会有事件丢失的可能
                            watch_tx.send(WatchCommand::BinlogFilenameChange(dump_stat.clone())).unwrap();
                            dump_stat.with_filename(new_filename);
                            // 文件名变更，后续的内容变更需要忽略
                            start_binlog_file_watch = false;
                            // 如果发完这个,然后再发心跳,最终心跳会把这个冲掉
                            continue;
                        }
                        // index文件无变化
                    }

                    // relaylog文件无变化
                    // 监控 binlog 是否有更新
                    if !dump_stat.filename().is_empty() {

                        #[cfg(not(feature = "ogr"))]
                        let file_size = {
                            let path = std::path::Path::new(dump_stat.filename());
                            let file = match tokio::fs::File::open(&path).await {
                                Ok(f) => f,
                                Err(e) => {
                                    // 文件有问题
                                    log::error!("Binlog file {} open failed, {}", path.display(), e);
                                    log::info!("start_binlog_file_watch switch to off");
                                    start_binlog_file_watch = false;
                                    continue;
                                }
                            };

                            match file.metadata().await {
                                Ok(meta) => meta.len(),
                                Err(e) => {
                                    log::error!("Binlog file {} metadata failed, {}", path.display(), e);
                                    continue;
                                }
                            }
                        };

                        #[cfg(feature = "ogr")]
                        let file_size = {
                            let filename = dump_stat.filename().clone();

                            let Some(er) = &mut dump_stat.event_reader else {
                                log::error!("dump_stat event_reader not init");
                                continue;
                            };

                            let ogr = er.index_manager().ogr_async_mut();
                            match ogr.exists(&filename).await {
                                Ok(exists) => {
                                    if exists {
                                        // 检查文件大小
                                        match ogr.metadata(&filename).await {
                                            Ok(meta) => {
                                                meta.filesize()
                                            }
                                            Err(e) => {
                                                log::error!("Binlog file {} metadata failed, {}", filename, e);
                                                continue;
                                            }
                                        }
                                    } else {
                                        log::error!("Binlog file {} metadata not exists!", filename);
                                        continue;
                                    }
                                }
                                Err(e) => {
                                    log::error!("Binlog file {} check exists failed, {}", filename, e);
                                    continue;
                                }
                            }
                        };

                        if file_size != dump_stat.filesize() {
                            log::debug!("Binlog file changed...{}, file_size: {}, dump_stat.filesize: {}", dump_stat.filename(), file_size, dump_stat.filesize());
                            watch_tx.send(WatchCommand::BinlogFileChange(dump_stat.clone())).unwrap();
                            dump_stat.with_filesize(file_size);
                            start_binlog_file_watch = false;
                            // 如果发完这个,然后再发心跳,最终心跳会把这个冲掉
                            continue;
                        }
                    }

                    // 心跳
                    watch_tx.send(WatchCommand::Heartbeat).unwrap();
                }

            }
        }
    });

    let tls_config = load_tls_config()?;
    let tls_acceptor = Arc::new(TlsAcceptor::from(Arc::new(tls_config)));

    // 读取配置私钥
    // 主要作用于skip_ssl时，mysql8.0需要获取公钥验证用户密码，其他场景未使用
    let priv_key = match sysvars().rsa_private_key_pem_file() {
        Some(rsa_private_key_pem_file) => {
            match RsaPrivateKey::read_pkcs8_pem_file(rsa_private_key_pem_file) {
                Ok(key) => key,
                Err(e) => {
                    log::error!(
                        "Fatal error: Private key {} is invalid, {}",
                        rsa_private_key_pem_file,
                        e
                    );
                    exit(ABNORMAL_EXIT_CODE);
                }
            }
        }
        None => {
            match RsaPrivateKey::from_pkcs8_der(include_bytes!("../key/rsa-2048-private-key.pk8")) {
                Ok(key) => key,
                Err(_) => {
                    log::error!("Fatal error: Rsa rsa_private_key_pem_file is unset");
                    exit(ABNORMAL_EXIT_CODE);
                }
            }
        }
    };

    let pub_key_pem = match sysvars().rsa_public_key_pem_file() {
        Some(rsa_public_key_pem_file) => {
            // 直接从提供文件中读取
            match tokio::fs::OpenOptions::new()
                .read(true)
                .open(rsa_public_key_pem_file)
                .await
            {
                Ok(mut file) => {
                    let mut buf = String::new();
                    file.read_to_string(&mut buf).await.unwrap();
                    buf
                }
                Err(e) => {
                    log::error!(
                        "Fatal error: Public key {} read failed, {}",
                        rsa_public_key_pem_file,
                        e
                    );
                    exit(ABNORMAL_EXIT_CODE);
                }
            }
        }
        None => {
            match priv_key
                .to_public_key()
                .to_public_key_pem(rsa::pkcs8::LineEnding::LF)
            {
                Ok(key) => key,
                Err(e) => {
                    log::error!("Fatal error: Rsa private_key to public_key failed, {}", e);
                    exit(ABNORMAL_EXIT_CODE);
                }
            }
        }
    };

    'shutdown: loop {
        let (mut socket, addr) = listener.accept().await?;

        // 从内存中获取
        {
            if *SHUTDOWN_FLAGS.read() {
                break 'shutdown;
            }
        }

        // watch事件：多个消费者
        let cloned_watch_rx = watch_rx.clone();
        // com事件：多个生产者
        let cloned_com_tx = com_tx.clone();

        // 专门传输数据的消息队列
        let (data_bucket_tx, data_bucket_rx) = mpsc::unbounded_channel::<BytesMut>();

        // 退出
        // let (exit_tx, exit_rx) = oneshot::channel::<u8>();

        let from_addr = addr.clone();

        // 发送握手包
        let mut handshake = Handshake::new(from_addr, priv_key.clone(), pub_key_pem.clone());
        let conn_id = handshake.conn_id();
        let mut packet = handshake.init_plain_packet();
        let mut dst = BytesMut::with_capacity(packet.len() + 4);
        let mut packet_codec = PacketCodec::default();
        packet_codec.encode(&mut packet, &mut dst).unwrap();
        net_write_raw(&mut socket, &mut dst, conn_id).await?;

        // 取消句柄
        let token = CancellationToken::new();
        let write_token = token.clone();
        let read_token = token.clone();
        add_token(conn_id, token);

        // TLS
        if server_capabilities().contains(CapabilityFlags::CLIENT_SSL) {
            // 读取客户端响应包
            packet = net_read_raw(&mut socket).await?;
            let cloned_packet = packet.clone();
            dst.clear();
            packet_codec.decode(&mut packet, &mut dst).unwrap();

            // 解析包，看看是否是SSLRequestPacket & HandshakeResponse
            if let Some(ssl_req) = handshake.like_ssl_request(&mut dst) {
                if ssl_req.capabilities().contains(CapabilityFlags::CLIENT_SSL) {
                    match tls_acceptor.accept(socket).await {
                        Ok(tls_stream) => {
                            // 处理加密流...
                            let (mut tls_read_half, tls_write_half) = tokio::io::split(tls_stream);

                            // 读线程
                            tokio::spawn(async move {
                                // 开始进入等待
                                net_read(
                                    conn_id,
                                    &mut tls_read_half,
                                    data_bucket_tx,
                                    // exit_tx,
                                    read_token,
                                )
                                .await;
                            });

                            // 写线程
                            tokio::spawn(async move {
                                // 只有写线程有编码解码器,收到的数据需要解码
                                handle_net_write(
                                    handshake,
                                    packet_codec,
                                    ConnectionLifecycle::ConnectionSSLExchange,
                                    cloned_watch_rx,
                                    cloned_com_tx,
                                    data_bucket_rx,
                                    // exit_rx,
                                    tls_write_half,
                                    write_token,
                                )
                                .await;
                            });
                        }
                        Err(e) => {
                            log::error!("{}: {}", addr, e);
                        }
                    }
                    continue;
                } else {
                    // 旧客户端，默认就是非SSL登录
                    // 切换为非SSL连接
                }
            } else {
                // 旧客户端，默认就是非SSL登录
                // 切换为非SSL连接
            }

            // 使用非SSL连接，不走SSL连接流程
            // 将数据发给写线程处理
            data_bucket_tx.send(cloned_packet).unwrap();
        }

        // 非SSL连接
        //
        let (mut read_half, write_half) = tokio::io::split(socket);

        // 读线程
        tokio::spawn(async move {
            // 开始进入等待
            net_read(
                conn_id,
                &mut read_half,
                data_bucket_tx,
                // exit_tx,
                read_token,
            )
            .await;
        });

        // 写线程
        tokio::spawn(async move {
            // 只有写线程有编码解码器,收到的数据需要解码
            handle_net_write(
                handshake,
                packet_codec,
                ConnectionLifecycle::ConnectionInitialHandshakeResponse,
                cloned_watch_rx,
                cloned_com_tx,
                data_bucket_rx,
                write_half,
                write_token,
            )
            .await;
        });
    }

    log::info!("Shutdown completed.");
    Ok(())
}

async fn handle_net_write<T>(
    mut handshake: Handshake,
    packet_codec: PacketCodec,
    mut phase: ConnectionLifecycle,
    mut cloned_watch_rx: watch::Receiver<WatchCommand>,
    cloned_com_tx: mpsc::Sender<MyCommand>,
    mut data_bucket_rx: mpsc::UnboundedReceiver<BytesMut>,
    mut write_half: T,
    canceller: CancellationToken,
) where
    T: AsyncWrite + Unpin,
{
    let mut session_vars = { sysvars().clone() };
    let mut user_vars: HashMap<String, String> = HashMap::new();
    let mut sql_command = SqlCommand::new(handshake.conn_id(), &mut session_vars, &mut user_vars);

    // 客户端提供的上游服务端信息
    // 当用户通过change master to / change replication source to 的时候，会将信息注入到这里

    let mut dumper = Dumper::new(&mut write_half, handshake.conn_id(), canceller.clone()).await;
    dumper.with_packet_codec(packet_codec);

    // 是否进入RPL_COM环节
    let mut rpl_com_enable = false;

    // 开始进入等待
    'outer: loop {
        #[cfg(feature = "ogr")]
        use crate::com::query::sql_ext::{QueryCommand, ServerCommand};

        select! {
            _ = canceller.cancelled() => {
                log::info!("conn_id: {} write task canceled", handshake.conn_id());
                break 'outer;
            }
            // 收到读线程发过来的数据
            Some(mut raw) = data_bucket_rx.recv() => {
                let mut buffer = dumper.decode(&mut raw).unwrap();
                // let mut buffer = decode_packet(&mut raw, &mut packet_codec).unwrap();
                log::trace!("data_bucket_rx::buffer: {:?}", buffer);
                log::trace!("data_bucket_rx::buffer>vec: {:?}", buffer.to_vec());

                // 进入每一个环节
                match phase {
                    // 第一阶段，验证密码
                    ConnectionLifecycle::ConnectionInitialHandshakeResponse | ConnectionLifecycle::ConnectionSSLExchange => {

                        // 客户端已响应,验证密码
                        let (varify_pass, mut packet) =
                            match handshake.auth_with_response(&mut buffer).await {
                                Ok((p1, p2)) => (p1, p2),
                                Err(e) => {
                                    log::info!("conn_id: {} recv error packets, {}", handshake.conn_id(), e);
                                    break 'outer;
                                }
                            };
                        // 更新客户端功能
                        sql_command.with_client_capabilities(*handshake.client_capabilities());
                        sql_command.with_db_capabilities(handshake._client_name());

                        dumper.with_client_capabilities(*handshake.client_capabilities());
                        dumper.with_db_capabilities(handshake._client_name());
                        dumper.with_user(handshake.user().clone());

                        sql_command.with_user(format!("{}@{}", handshake.user().clone(), handshake.from_ip()));

                        if varify_pass {
                            // 验证通过
                            add_process(handshake.conn_id(), Process::new(handshake.conn_id(), handshake.user().clone(), handshake.from_ipaddr()));

                            phase = ConnectionLifecycle::CommandPhase;
                        }
                        // <= 0 invalid packet
                        if packet.len() > 0 {
                            dumper.net_write_raw(&mut packet).await.unwrap();
                        }

                        continue;
                    }
                    // 命令
                    _ => {}
                }
                // 命令环节
                let res = sql_command.read(&mut buffer, handshake.conn_id()).await;
                match res {
                    Err(e) => {
                        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                            if io_err.kind() == std::io::ErrorKind::ConnectionAborted {
                                log::info!("conn_id: {} write task disconnect from client", handshake.conn_id());
                                canceller.cancel();
                                break 'outer;
                            }
                        } else if let Some(parse_err) = e.downcast_ref::<sqlparser::parser::ParserError>(){
                            match parse_err {
                                sqlparser::parser::ParserError::ParserError(msg) => {
                                    // ERROR 1064 (42000): You have an error in your SQL syntax;
                                    dumper.post_error(1064, Some(SqlState::new(*b"42000")), format!("{msg}")).await.unwrap();
                                    continue;
                                },
                                _ => {}
                            }
                        }
                        // ERROR 1064 (42000): You have an error in your SQL syntax;
                        dumper.post_error(1064, Some(SqlState::new(*b"42000")), format!("{e}")).await.unwrap();
                        continue;
                    }
                    Ok(feedback) => {
                        match feedback {
                            // 命令: 比如 start slave, stop slave, change master to ...
                            Feedback::ComBinlogRequest(rpl_com) => {
                                if rpl_com.clone() != RplCommand::Unknown {
                                    if let Err(e) = cloned_com_tx.send(MyCommand::Client(rpl_com.clone())).await {
                                        log::error!("cloned_com_tx.send: {:?}", e);
                                    }
                                    rpl_com_enable = true;
                                    continue;
                                }
                            }

                            Feedback::KillSlaveIO(kill_id) => {
                                if let Err(e) = cloned_com_tx.send(MyCommand::Kill(vec![kill_id], false)).await {
                                    log::error!("cloned_com_tx.send: {:?}", e);
                                }
                                rpl_com_enable = true;
                                continue;
                            }
                            Feedback::Table(tab) => {
                                // 查询类
                                let mut raw_packets = tab.serialize(*handshake.client_capabilities());
                                'inner: loop {
                                    if raw_packets.is_empty() {
                                        break 'inner;
                                    }
                                    let mut packet = raw_packets.remove(0);
                                    dumper.net_write_raw(&mut packet).await.unwrap();
                                }
                                dumper.com_end();
                                phase = ConnectionLifecycle::CommandPhase;
                            }

                            Feedback::ComBinlogDump(buf) => {
                                phase = ConnectionLifecycle::CommandBinlogDumpPhase;
                                let com_binlog_dump = ComBinlogDump::deserialize((), &mut ParseBuf(&buf)).unwrap();
                                match dumper.handle_dump(&mut sql_command, &com_binlog_dump).await {
                                    Ok(stat) => {
                                        // 通知监控线程开始监控日志
                                        log::debug!("StartBinlogFileWatch...");
                                        if let Err(e) = cloned_com_tx.send(MyCommand::Server(WatchCommand::StartBinlogFileWatch(stat))).await {
                                            log::error!("cloned_com_tx.send: {:?}", e);
                                        }
                                    }
                                    Err(e) => {
                                        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                                            if io_err.kind() == std::io::ErrorKind::ConnectionAborted || io_err.kind() == std::io::ErrorKind::BrokenPipe {
                                                log::info!("conn_id: {} write task disconnect from slave", handshake.conn_id());
                                                canceller.cancel();
                                                break 'outer;
                                            }
                                        }
                                        log::error!("{:?}", e);
                                        // 返回错误给客户端，避免死循环
                                        // Could not find first log file name "mysql-bin.000001" in binary log index file
                                        dumper.post_error(1236, None, format!("{e}")).await.unwrap();
                                        canceller.cancel();
                                        break 'outer;
                                    }
                                }

                            }

                            Feedback::ComBinlogDumpGtid(buf) => {
                                // MySQL 5.6+ Only
                                phase = ConnectionLifecycle::CommandBinlogDumpPhase;
                                let com_binlog_dump_gtid = ComBinlogDumpGtid::deserialize((), &mut ParseBuf(&buf)).unwrap();
                                log::debug!("com_binlog_dump_gtid: {:?}", com_binlog_dump_gtid);

                                match dumper.my_handle_dump_gtid(&mut sql_command, &com_binlog_dump_gtid).await {
                                    Ok(stat) => {
                                        // 通知监控线程开始监控日志
                                        log::debug!("StartBinlogFileWatch...");
                                        if let Err(e) = cloned_com_tx.send(MyCommand::Server(WatchCommand::StartBinlogFileWatch(stat))).await {
                                            log::error!("cloned_com_tx.send: {:?}", e);
                                        }
                                    }
                                    Err(e) => {
                                        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
                                            if io_err.kind() == std::io::ErrorKind::ConnectionAborted || io_err.kind() == std::io::ErrorKind::BrokenPipe {
                                                log::info!("conn_id: {} write task disconnect from slave", handshake.conn_id());
                                                canceller.cancel();
                                                break 'outer;
                                            }
                                        }
                                        log::error!("{:?}", e);
                                        // 返回错误给客户端，避免死循环
                                        // Could not find first log file name "mysql-bin.000001" in binary log index file
                                        dumper.post_error(1236, None, format!("{e}")).await.unwrap();
                                        canceller.cancel();
                                        break 'outer;
                                    }
                                }

                            }

                            Feedback::ComRegisterSlave(_buf) => {
                                dumper.post_ok(false).await.unwrap();
                                continue;
                            }

                            Feedback::Com(_com) => {
                                // 其他命令
                                // 未实现的命令
                            }
                            Feedback::Ok(mut raw) | Feedback::Err(mut raw) => {
                                dumper.net_write_raw(&mut raw).await.unwrap();
                                dumper.com_end();
                            }

                            Feedback::Shutdown(kill_ids, mut raw) => {
                                if let Err(e) = cloned_com_tx.send(MyCommand::Kill(kill_ids, true)).await {
                                    log::error!("cloned_com_tx.send: {:?}", e);
                                }
                                {
                                    let mut flags = SHUTDOWN_FLAGS.write();
                                    *flags = true;
                                }
                                let mut stream = TcpStream::connect(("127.0.0.1", sysvars().port())).await.unwrap();
                                stream.write_all(b"hello world!").await.unwrap();

                                dumper.net_write_raw(&mut raw).await.unwrap();
                                dumper.com_end();
                            }

                            #[cfg(feature = "ogr")]
                            Feedback::OGR(qc) =>  {

                                if dumper.event_reader_mut().is_none() {
                                    if let Err(e) = dumper.init_ogr_instance().await {
                                        log::error!("init_ogr_instance failed, {}", e);
                                        dumper.post_error(0000, None, format!("An error occurred while connecting to the oGRecorder Server")).await.unwrap();
                                        continue;
                                    }
                                }
                                let Some(reader) = dumper.event_reader_mut() else {
                                    log::error!("init_ogr_instance event_reader_mut is none, skip command");
                                    dumper.post_error(0000, None, format!("An error occurred while connecting to the oGRecorder Server")).await.unwrap();
                                    continue;
                                };

                                // 只针对OGR
                                match qc {
                                    QueryCommand::Server(c) => {
                                        match c {
                                            ServerCommand::PurgeBinaryLogs(to, before, value, chan) => {
                                                // purge binary logs to ..
                                                // purge binary logs before ..
                                                let feedback = crate::com::query::handle_purge_binary_logs(
                                                        *handshake.client_capabilities(),
                                                        reader,
                                                        to,
                                                        before,
                                                        &value,
                                                        chan
                                                    ).await;
                                                match feedback {
                                                    Feedback::Ok(mut raw) | Feedback::Err(mut raw) => {
                                                        dumper.net_write_raw(&mut raw).await.unwrap();
                                                        dumper.com_end();
                                                    }
                                                    _ => {}
                                                }
                                            }
                                            ServerCommand::ShowBinaryLogs(chan) => {
                                                // show binary logs
                                                let tab = crate::com::query::handle_show_binary_logs(
                                                        *handshake.client_capabilities(),
                                                        reader,
                                                        chan
                                                    ).await;

                                                // 查询类
                                                let mut raw_packets = tab.serialize(*handshake.client_capabilities());
                                                'inner: loop {
                                                    if raw_packets.is_empty() {
                                                        break 'inner;
                                                    }
                                                    let mut packet = raw_packets.remove(0);
                                                    dumper.net_write_raw(&mut packet).await.unwrap();
                                                }
                                                dumper.com_end();
                                                phase = ConnectionLifecycle::CommandPhase;
                                            }
                                            _ => {}
                                        }
                                    }
                                    QueryCommand::Rpl(_) => {}
                                }
                            }
                            Feedback::Unknown => {}
                        }
                        continue;
                    }
                }
            }

            // 监控事件
            //
            Ok(_) = cloned_watch_rx.changed() => {
                let watch_command: WatchCommand = cloned_watch_rx.borrow_and_update().clone();
                if let Err(e) = dumper.handle_changed(watch_command, rpl_com_enable, cloned_com_tx.clone()).await {
                    log::error!("{:?}", e);
                }

            }

        }
    }

    log::debug!("conn_id: {} write task exit", &handshake.conn_id());
    remove_token_and_process(handshake.conn_id());
}

async fn net_read<T>(
    conn_id: u32,
    read_half: &mut ReadHalf<T>,
    data_bucket_tx: mpsc::UnboundedSender<BytesMut>,
    // exit_tx: oneshot::Sender<u8>,
    canceller: CancellationToken,
) where
    T: AsyncRead,
{
    loop {
        select! {
            _ = canceller.cancelled() => {
                log::info!("conn_id: {} read task canceled", conn_id);
                break;
            },

            data = net_read_raw(read_half) => {
                match data {
                    Err(e) => {
                        if e.kind() == io::ErrorKind::ConnectionAborted || e.kind() == io::ErrorKind::UnexpectedEof {
                            log::info!("conn_id: {} read task disconnect from client", conn_id);
                            canceller.cancel();
                            break;
                        }
                        log::error!("Connection error: {}", e);
                        break;
                    }
                    Ok(raw) => {
                        log::trace!("conn_id: {}, raw[4]: {:?}, net_read: {:?}", conn_id, raw.get(4), raw);
                        // 确认是否为binlogdump状态
                        let is_conn_binlog_dump_ack = {
                            let conn_binlog_dump = CONN_BINLOG_DUMP_STREAM_ACK.read();
                            conn_binlog_dump.get(&conn_id) == Some(&true)
                        };
                        if is_conn_binlog_dump_ack && let Some(ch) = raw.get(4) {
                            if *ch == SEMI_SYNC_INDICATOR {
                                // 这个是ACK
                                SEMI_SYNC_ACK_LOCK.write().insert(conn_id, raw);
                                continue;
                            }
                        }
                        if let Err(_) = data_bucket_tx.send(raw) {
                            // 发送失败就退出
                            log::error!("data_bucket_tx send error, break");
                            break;
                        }
                    }
                }

            }
        }
    }

    log::debug!("conn_id: {} read task exit", conn_id);
    remove_token_and_process(conn_id);
}

// 从流中读取数据
pub async fn net_read_raw<T>(stream: &mut T) -> io::Result<BytesMut>
where
    T: AsyncRead + Unpin,
{
    let mut buffer = [0; READ_BUFFER_SIZE];
    let n = match stream.read(&mut buffer).await {
        Ok(0) => return Err(io::ErrorKind::ConnectionAborted.into()),
        Ok(n) => n,
        Err(e) => return Err(e),
    };
    let data = &buffer[0..n];
    log::trace!("net_read_raw: {:?}", data);
    let mut raw = BytesMut::new();
    raw.extend_from_slice(data);
    Ok(raw)
}

pub async fn net_write_raw<T>(stream: &mut T, data: &[u8], conn_id: u32) -> io::Result<()>
where
    T: AsyncWrite + Unpin,
{
    log::trace!(
        "conn_id: {}, len: {}, net_write_raw: {:?}",
        conn_id,
        data.to_vec().len(),
        data.to_vec()
    );

    // 遇到有一个奇怪的问题：当事件过大，且速度过快时，调用 stream.write ，会导致数据不完整
    // 因此需要换为 stream.write_all
    // 分析了好久 :)
    // 百度解析：
    //   write: 不保证完整性：可能部分写入（如返回Ok(n)且n < buf.len()），需手动处理剩余数据。
    //   write_all: 完整性保证：确保所有数据写入成功，否则返回错误。
    //   write_all_buf: 向量化优化：通过IoSlice分块写入，提升性能（尤其适合大缓冲区）。
    match stream.write_all_buf(&mut Cursor::new(data)).await {
        Ok(_) => stream.flush().await?,
        Err(e) => {
            log::error!("net_write_raw send failed, {}", e);
            return Err(e);
        }
    }
    Ok(())
}

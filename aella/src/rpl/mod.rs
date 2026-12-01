pub mod events;
pub mod info;
pub mod ma_dump;
pub mod my_dump;
pub mod slave;
pub mod status;

use std::{
    collections::HashMap,
    io::{self},
    path::{Path, PathBuf},
    time::Duration,
};

#[cfg(not(feature = "ogr"))]
use crate::io::native::NativeEventReader;

use crate::{
    com::query::sql_ext::{RplCommand, SourceInfo, StartUntil, UseGtidMode},
    global_locks::{
        GLOBAL_SYSVARS, flush_all_rpl_slave_status, get_process_id_with_channel, get_slave_info,
        next_connection_id, remove_process, remove_rpl_slave_status, remove_slave_info,
        remove_token_and_process, stop_rpl_slave_status, update_slave_info,
    },
    mysqld::{StatusTypes, WatchCommand},
    rpl::{slave::BinlogClient, status::MySQLFlags},
    variable::sysvars,
};
use mysql_async::IoError;
use tokio::{fs::remove_file, sync::watch::Sender};

// 修改文件名
pub fn rename_with_channel(path: &str, channel_name: &Option<String>) -> PathBuf {
    let path = Path::new(path);
    match channel_name {
        Some(chan) => {
            path.with_extension(format!("{}.{}", chan, path.extension().unwrap().display()))
        }
        None => path.to_path_buf(),
    }
}

// 是否为无效的字符串
//
fn is_invalid_str(s: Option<String>) -> bool {
    match s {
        Some(s) if !s.trim().is_empty() => false,
        _ => true,
    }
}

// 检查SourceInfo参数是否有传入
pub fn prelude_on_start_io_thread(
    rpl_com: &RplCommand,
    source_info: SourceInfo,
) -> Option<WatchCommand> {
    log::debug!("source_info: {:?}", source_info);
    let msg = match rpl_com {
        RplCommand::StartSlave(..) => {
            let s = if is_invalid_str(source_info.source_host()) {
                "MASTER_HOST"
            } else if is_invalid_str(source_info.source_user()) {
                "MASTER_USER"
            } else if is_invalid_str(source_info.source_password()) {
                "MASTER_PASSWORD"
            } else {
                return None;
            };

            format!(
                "Misconfigured slave: {} was not set; Fix in config file or with CHANGE MASTER TO",
                s
            )
        }
        RplCommand::StartReplica(..) => {
            let s = if is_invalid_str(source_info.source_host()) {
                "SOURCE_HOST"
            } else if is_invalid_str(source_info.source_user()) {
                "SOURCE_USER"
            } else if is_invalid_str(source_info.source_password()) {
                "SOURCE_PASSWORD"
            } else {
                return None;
            };

            format!(
                "Misconfigured replica: {} was not set; Fix in config file or with CHANGE REPLICATION SOURCE TO",
                s
            )
        }
        _ => return None,
    };

    Some(WatchCommand::Err((1198, None, msg.to_owned())))
}

fn rpl_com_operation_interrupted(rpl_com: &RplCommand) -> Option<WatchCommand> {
    let s = if format!("{:?}", rpl_com).contains("Replica") {
        "replica"
    } else {
        "slave"
    };
    Some(WatchCommand::Err((
        1198,
        None,
        format!(
            "This operation cannot be performed as you have a running {} ''; run STOP {} '' first",
            s,
            s.to_uppercase()
        )
        .to_owned(),
    )))
}

pub fn is_running_io_thread(
    io_process_status: &HashMap<String, bool>,
    channel_name: &String,
) -> bool {
    let status = io_process_status.get(channel_name);
    status == Some(&true)
}

// 类似原生mysql的io_thread.
// 主要用于接收主库的binlog日志
// 并写到具体的relaylog目录中.
pub async fn handle_rpl(
    io_thread_handles: &mut HashMap<u32, tokio::task::JoinHandle<()>>,
    rpl_com: RplCommand,
    slave_tid: &mut u32,
    require_checked: bool, // 是否要进行RUNNING状态检查，只针对start命令
    async_tx: Sender<WatchCommand>,
    io_process_status: &mut HashMap<String, bool>,
) -> Option<WatchCommand> {
    match rpl_com.clone() {
        // 每次传入的su都会将上次的冲掉
        RplCommand::StartReplica(su, _connection_options, channel_name)
        | RplCommand::StartSlave(su, _connection_options, channel_name) => {
            let chan = channel_name.clone().unwrap_or_default();
            if !require_checked
                || (require_checked && !is_running_io_thread(io_process_status, &chan))
            {
                let slave_info = get_slave_info(&channel_name);
                if let Some(wc) =
                    prelude_on_start_io_thread(&rpl_com, slave_info.source_info().clone())
                {
                    return Some(wc);
                }
                log::debug!("StartReplica...");
                let cloned_slave_info = slave_info.clone();

                // 线程ID
                *slave_tid = next_connection_id();

                // 取消句柄
                let cloned_slave_tid = slave_tid.clone();

                // 避免进入循环后，无法停止
                io_process_status.insert(channel_name.clone().unwrap_or_default(), true);

                let handle = tokio::spawn(async move {
                    let mut current_retry_count = 0;
                    let source_retry_count =
                        match cloned_slave_info.source_info().source_retry_count() {
                            Some(value) if value > 0 => value,
                            _ => {
                                log::info!(
                                    "The retry-count(maximum-retries) is unset, default set to {}",
                                    SourceInfo::DEFAULT_RETRY_COUNT
                                );
                                SourceInfo::DEFAULT_RETRY_COUNT
                            }
                        };
                    let source_connect_retry =
                        match cloned_slave_info.source_info().source_connect_retry() {
                            Some(value) if value > 0 => value,
                            _ => {
                                log::info!(
                                    "The connect-retry(retry-time) is unset, default set to {}",
                                    SourceInfo::DEFAULT_CONNECT_RETRY
                                );
                                SourceInfo::DEFAULT_CONNECT_RETRY
                            }
                        };

                    'outer: loop {
                        if let Err(e) = start_io_thread(
                            su.clone(),
                            cloned_slave_tid,
                            channel_name.clone(),
                            async_tx.clone(),
                        )
                        .await
                        {
                            // 运行异常退出
                            if e.kind() == std::io::ErrorKind::WouldBlock {
                                remove_token_and_process(cloned_slave_tid);
                                remove_slave_info(&channel_name);
                                remove_rpl_slave_status(&channel_name);
                                break 'outer;
                            }
                        }
                        // 针对start slave until master_gtid_pos=xxx 或 start slave until master_log_file=xxx, master_log_pos=xxx
                        // 到达指定的gtid或位点后直接退出线程
                        // 计划停止
                        let status = get_slave_info(&channel_name).status();
                        if !status.contains(StatusTypes::SLAVE_IO_ERR_RECONNECT) {
                            log::debug!("Slave exit with status = {:?}", status);
                            break 'outer;
                        }

                        if current_retry_count >= source_retry_count {
                            log::error!(
                                "Slave I/O: retry terminated and Exceeding the source_retry_count={}",
                                source_retry_count
                            );
                            break;
                        }

                        // 间隔时间
                        log::info!(
                            "Slave I/O: retry start and wait {}s...",
                            source_connect_retry
                        );

                        // 每一秒检查一下用户是否执行stop命令，如果有的话，就退出
                        for _ in 0..source_connect_retry {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            let status = get_slave_info(&channel_name).status();
                            if status == StatusTypes::STOP_ALL {
                                log::info!("The slave I/O thread exit");
                                break 'outer;
                            }
                        }

                        current_retry_count += 1;
                    }
                });

                // 监控Io_thread线程，避免网络异常时hang死
                // 每隔10秒检测一次，如果超过3次没有更新时间，则代表已经hang住
                io_thread_handles.insert(*slave_tid, handle);
            } else {
                return rpl_com_operation_interrupted(&rpl_com);
            }
        }
        RplCommand::ChangeReplicationSource(source_info, channel_name)
        | RplCommand::ChangeMaster(source_info, channel_name) => {
            if !is_running_io_thread(io_process_status, &channel_name.clone().unwrap_or_default()) {
                // 更新
                let mut slave_info = get_slave_info(&channel_name);
                let old_source_info = slave_info.source_info().clone();
                let mut new_source_info = slave_info.source_info().clone();
                if let Some(use_gtid_mode) = source_info.source_use_gtid() {
                    // mariadb
                    match use_gtid_mode {
                        UseGtidMode::CurrentPos | UseGtidMode::ReplicaPos => {
                            // 从 @@global.gtid_slave_pos 中获取
                            let gtid_slave_pos = sysvars().gtid_slave_pos().clone();
                            slave_info.with_gtid_slave_pos(gtid_slave_pos.clone());
                            slave_info.with_gtid_current_pos(gtid_slave_pos.clone());
                        }
                        UseGtidMode::No => {}
                    }
                } else {
                    // mysql
                    // 通过 @@global.gtid_executed 中获取
                    let mut slave_gtid_executed = Vec::new();
                    for gtid in sysvars().gtid_executed().split(",") {
                        slave_gtid_executed.push(gtid.trim().to_string());
                    }
                    slave_info.with_slave_gtid_executed(slave_gtid_executed);
                }

                // one by one
                // 比较笨的写法
                if source_info.channel_name().is_some() {
                    new_source_info.with_channel_name(source_info.channel_name());
                }
                if source_info.get_source_public_key().is_some() {
                    new_source_info.with_get_source_public_key(source_info.get_source_public_key());
                }
                if source_info.source_auto_position().is_some() {
                    new_source_info.with_source_auto_position(source_info.source_auto_position());
                }
                if source_info.source_connect_retry().is_some() {
                    new_source_info.with_source_connect_retry(source_info.source_connect_retry());
                }
                if source_info.source_delay().is_some() {
                    new_source_info.with_source_delay(source_info.source_delay());
                }
                if source_info.source_demote_to_slave().is_some() {
                    new_source_info
                        .with_source_demote_to_slave(source_info.source_demote_to_slave());
                }
                if source_info.source_heartbeat_period().is_some() {
                    new_source_info
                        .with_source_heartbeat_period(source_info.source_heartbeat_period());
                }
                if source_info.source_host().is_some() {
                    new_source_info.with_source_host(source_info.source_host());
                }
                if source_info.source_log_file().is_some() {
                    new_source_info.with_source_log_file(source_info.source_log_file());
                }
                if source_info.source_log_pos().is_some() {
                    new_source_info.with_source_log_pos(source_info.source_log_pos());
                }
                if source_info.source_password().is_some() {
                    new_source_info.with_source_password(source_info.source_password());
                }
                if source_info.source_port().is_some() {
                    new_source_info.with_source_port(source_info.source_port());
                }
                if source_info.source_public_key_path().is_some() {
                    new_source_info
                        .with_source_public_key_path(source_info.source_public_key_path());
                }
                if source_info.source_retry_count().is_some() {
                    new_source_info.with_source_retry_count(source_info.source_retry_count());
                }
                if source_info.source_ssl().is_some() {
                    new_source_info.with_source_ssl(source_info.source_ssl());
                }
                if source_info.source_ssl_ca().is_some() {
                    new_source_info.with_source_ssl_ca(source_info.source_ssl_ca());
                }
                if source_info.source_ssl_cert().is_some() {
                    new_source_info.with_source_ssl_cert(source_info.source_ssl_cert());
                }
                if source_info.source_ssl_key().is_some() {
                    new_source_info.with_source_ssl_key(source_info.source_ssl_key());
                }
                if source_info.source_ssl_verify_server_cert().is_some() {
                    new_source_info.with_source_ssl_verify_server_cert(
                        source_info.source_ssl_verify_server_cert(),
                    );
                }
                if source_info.source_use_gtid().is_some() {
                    new_source_info.with_source_use_gtid(source_info.source_use_gtid());
                }
                if source_info.source_user().is_some() {
                    new_source_info.with_source_user(source_info.source_user());
                }

                slave_info.with_source_info(new_source_info.clone());
                update_slave_info(&channel_name, slave_info);

                let previous_state = format!(
                    "Previous state source_host='{}', source_port={}, source_log_file='{}', source_log_pos={}.",
                    old_source_info.source_host().unwrap_or_default(),
                    old_source_info
                        .source_port()
                        .unwrap_or(SourceInfo::DEFAULT_PORT),
                    old_source_info.source_log_file().unwrap_or_default(),
                    old_source_info
                        .source_log_pos()
                        .unwrap_or(SourceInfo::DEFAULT_LOG_POS),
                );

                let new_state = format!(
                    "New state source_host='{}', source_port={}, source_log_file='{}', source_log_pos={}.",
                    new_source_info.source_host().unwrap_or_default(),
                    new_source_info
                        .source_port()
                        .unwrap_or(SourceInfo::DEFAULT_PORT),
                    new_source_info.source_log_file().unwrap_or_default(),
                    new_source_info
                        .source_log_pos()
                        .unwrap_or(SourceInfo::DEFAULT_LOG_POS),
                );

                // 判断是mysql还是mariadb
                // :( 无法判断...
                match rpl_com {
                    RplCommand::ChangeReplicationSource(..) => {
                        log::info!(
                            "The channel '{}': 'CHANGE REPLICATION SOURCE TO executed'. {} {}",
                            channel_name.clone().unwrap_or_default(),
                            previous_state,
                            new_state
                        )
                    }
                    RplCommand::ChangeMaster(..) => {
                        log::info!(
                            "The channel '{}': 'CHANGE MASTER TO executed'. {} {}",
                            channel_name.clone().unwrap_or_default(),
                            previous_state.replace("source_", "master_"),
                            new_state.replace("source_", "master_"),
                        )
                    }
                    _ => {}
                }

                // 每一个master.info文件独立写
                // 如果之前已经写过一个，然后现在是改名呢？要怎么解决？
                // 暂时不考虑
                write_master_info(new_source_info, channel_name).await;
            } else {
                return rpl_com_operation_interrupted(&rpl_com);
            }
        }
        RplCommand::ResetReplica(all, channel_name) | RplCommand::ResetSlave(all, channel_name) => {
            if !is_running_io_thread(io_process_status, &channel_name.clone().unwrap_or_default()) {
                let mut slave_info = get_slave_info(&channel_name);
                log::info!(
                    "The channel '{}': 'RESET {}SLAVE executed'.",
                    if all { "ALL " } else { "" },
                    channel_name.clone().unwrap_or_default()
                );
                // 清除文件
                reset_slave(&channel_name, all).await;
                // 清除内存
                // 清除位点信息
                slave_info.source_info_mut().with_source_log_pos(None);
                slave_info.source_info_mut().with_source_log_file(None);
                slave_info.with_rpl_semi_sync_slave_yes_tx(0);
                slave_info.with_seconds_behind_master(0);
                slave_info.with_last_io_error(String::new());
                slave_info.with_last_io_errno(0);
                slave_info.with_gtid_current_pos(String::new());
                slave_info.with_gtid_slave_pos(String::new());
                slave_info.with_slave_gtid_executed(Vec::new());

                update_slave_info(&channel_name, slave_info);
            } else {
                return rpl_com_operation_interrupted(&rpl_com);
            }
        }
        RplCommand::ResetSource | RplCommand::ResetMaster => {
            reset_master().await;
        }
        RplCommand::StopReplica(channel_name) | RplCommand::StopSlave(channel_name) => {
            let chan = channel_name.clone().unwrap_or_default();

            if is_running_io_thread(io_process_status, &chan) {
                let slave_info = get_slave_info(&channel_name);
                // 通过channel_name查找对应的tid
                match get_process_id_with_channel(&channel_name) {
                    Some(id) => {
                        log::info!(
                            "The channel '{}': 'STOP SLAVE executed', process id is {}",
                            &chan,
                            id
                        );

                        if let Some(handle) = io_thread_handles.remove(&id) {
                            remove_process(id);
                            handle.abort();
                        }
                    }
                    None => {
                        log::error!(
                            "The process is not exists of channel '{}'",
                            channel_name.clone().unwrap_or_default()
                        );
                    }
                };

                // 将ss状态写入文件
                let mut cloned_slave_info = slave_info.clone();
                cloned_slave_info.with_status(StatusTypes::STOP_ALL);
                // 停止
                update_slave_info(&channel_name, cloned_slave_info);
                // 更新ss文件
                stop_rpl_slave_status(&channel_name);
                if let Err(e) = flush_all_rpl_slave_status().await {
                    log::error!("flush_all_rpl_slave_status failed, {}", e);
                }
                //
                io_process_status.remove(&chan);

                let log_file = slave_info
                    .source_info()
                    .source_log_file()
                    .unwrap_or_default();
                let log_pos = slave_info
                    .source_info()
                    .source_log_pos()
                    .unwrap_or_default();
                log::info!(
                    "Slave I/O thread exited, read up to log '{}', position {}, channel '{}'",
                    log_file,
                    log_pos,
                    chan
                );
            }
        }
        _ => {}
    }

    Some(WatchCommand::Ok())
}

// 刷新文件
pub async fn write_master_info(source_info: SourceInfo, channel_name: Option<String>) {
    let path = rename_with_channel(&sysvars().master_info_file(), &channel_name);
    if let Err(e) =
        tokio::fs::write(path, serde_json::to_string_pretty(&source_info).unwrap()).await
    {
        log::error!(
            "Master file {} write failed, {}",
            sysvars().master_info_file(),
            e
        );
    }
}

// 启动IO线程
pub async fn start_io_thread(
    su: StartUntil,
    slave_tid: u32,
    channel_name: Option<String>,
    async_tx: Sender<WatchCommand>,
) -> io::Result<()> {
    let slave_info = get_slave_info(&channel_name);
    let is_semi_sync = slave_info.semi_sync();
    let source_info = slave_info.source_info().clone();

    log::info!("Start I/O thread, loop...");
    // 自动创建目录
    #[cfg(not(feature = "ogr"))]
    {
        let sysvars = sysvars();
        loop {
            if let Err(e) = tokio::fs::create_dir_all(&sysvars.log_bin_basename()).await {
                log::error!(
                    "Log_bin_basename={} create failed, {}",
                    sysvars.log_bin_basename(),
                    e
                );
            } else {
                break;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
        let index_path = sysvars.log_bin_index();
        loop {
            if let Err(e) = tokio::fs::OpenOptions::new()
                .create(true)
                .write(true)
                .open(index_path)
                .await
            {
                log::error!("Log_bin_index={} create failed, {}", index_path, e);
                tokio::time::sleep(Duration::from_secs(3)).await;
                continue;
            }
            break;
        }
    }

    let mut client = BinlogClient::new(
        is_semi_sync,
        &source_info,
        su,
        channel_name.clone(),
        slave_tid,
        async_tx,
    );
    // 如果是致命的错误,则不用重试,直接退出线程
    match client.start().await {
        Ok(_) => {}
        Err(mysql_async::Error::Server(s)) => {
            log::error!("{}", s);
            stop_with_message(s.code, s.message, &channel_name);
            match s.code {
                1045 | 1593 | 1236 | 0000 | 1941 => {
                    let mut slave_info = get_slave_info(&channel_name);
                    slave_info.with_status(StatusTypes::STOP_ALL);
                    update_slave_info(&channel_name, slave_info);
                    log::info!("The slave I/O thread exit");
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                _ => {}
            }
        }
        Err(mysql_async::Error::Driver(e)) => {
            log::error!("{}", e);
            stop_with_message(0, format!("{}", e), &channel_name);
        }
        Err(mysql_async::Error::Io(e)) => {
            let err = format!(
                "Slave I/O: error connecting to master '{}@{}:{}' - retry-time: {}  maximum-retries: {}  message: ",
                source_info.source_user().unwrap_or_default(),
                source_info.source_host().unwrap_or_default(),
                source_info
                    .source_port()
                    .unwrap_or(SourceInfo::DEFAULT_PORT),
                match source_info.source_connect_retry() {
                    Some(value) if value > 0 => value,
                    _ => SourceInfo::DEFAULT_CONNECT_RETRY,
                },
                match source_info.source_retry_count() {
                    Some(value) if value > 0 => value,
                    _ => SourceInfo::DEFAULT_RETRY_COUNT,
                },
            );

            let si = get_slave_info(&channel_name);
            let message = if si.mysql_flags() == Some(MySQLFlags::MySQL) {
                format!(
                    "Can't connect to MySQL server on '{}'",
                    source_info.source_host().unwrap_or_default()
                )
            } else if si.mysql_flags() == Some(MySQLFlags::MariaDB) {
                format!(
                    "Can't connect to MariaDB server on '{}'",
                    source_info.source_host().unwrap_or_default()
                )
            } else {
                format!(
                    "Can't connect to Database server on '{}'",
                    source_info.source_host().unwrap_or_default()
                )
            };

            match e {
                IoError::Io(e1) => {
                    log::error!("{} {} ({})", err, message, e1);
                    stop_with_message(0, format!("{} {}: {}", err, message, e1), &channel_name)
                }
                IoError::Tls(e1) => {
                    log::error!("{} {} ({})", err, message, e1);
                    stop_with_message(0, format!("{} {}: {}", err, message, e1), &channel_name)
                }
            }
        }
        Err(mysql_async::Error::Url(e)) => {
            let err = format!(
                "Slave I/O: error connecting to master '{}@{}:{}' - retry-time: {}  maximum-retries: {}  message: {}",
                source_info.source_user().unwrap_or_default(),
                source_info.source_host().unwrap_or_default(),
                source_info
                    .source_port()
                    .unwrap_or(SourceInfo::DEFAULT_PORT),
                match source_info.source_connect_retry() {
                    Some(value) if value > 0 => value,
                    _ => SourceInfo::DEFAULT_CONNECT_RETRY,
                },
                match source_info.source_retry_count() {
                    Some(value) if value > 0 => value,
                    _ => SourceInfo::DEFAULT_RETRY_COUNT,
                },
                e,
            );
            log::error!("{}", err);
            stop_with_message(0, format!("{}", err), &channel_name);
        }
        Err(mysql_async::Error::Other(e)) => {
            let err = format!(
                "Slave I/O: error connecting to master '{}@{}:{}' - retry-time: {}  maximum-retries: {}  message: {}",
                source_info.source_user().unwrap_or_default(),
                source_info.source_host().unwrap_or_default(),
                source_info
                    .source_port()
                    .unwrap_or(SourceInfo::DEFAULT_PORT),
                match source_info.source_connect_retry() {
                    Some(value) if value > 0 => value,
                    _ => SourceInfo::DEFAULT_CONNECT_RETRY,
                },
                match source_info.source_retry_count() {
                    Some(value) if value > 0 => value,
                    _ => SourceInfo::DEFAULT_RETRY_COUNT,
                },
                e,
            );
            log::error!("{}", err);
            stop_with_message(0, format!("{}", err), &channel_name);
        }
    }

    // log::info!("The slave I/O thread exit");

    Ok(())
}

fn stop_with_message(code: u16, message: String, channel_name: &Option<String>) {
    let mut message = message.clone();
    match code {
        1236 => {
            message = format!(
                "Got fatal error {} from master when reading data from binary log: '{message}'",
                code
            );
        }
        _ => {}
    }

    let mut slave_info = get_slave_info(channel_name);
    slave_info.with_last_io_errno(code);
    slave_info.with_last_io_error(message);
    slave_info.add_status(StatusTypes::SLAVE_IO_ERR_RECONNECT);
    update_slave_info(&channel_name, slave_info);

    // 没有更新ss
}

// 重置slave
// 删除 log_bin_basename 目录
// master.info: 记录读取到源端的那个日志位点
pub async fn reset_slave(channel_name: &Option<String>, all: bool) {
    // 按文件删除
    // 删除 master_info_file
    let global_var = sysvars();
    if all {
        let master_info_file = rename_with_channel(&global_var.master_info_file(), &channel_name);
        if let Err(e) = remove_file(&master_info_file).await {
            if e.kind() != io::ErrorKind::NotFound {
                log::error!(
                    "master_info_file={} remove failed: {:?}",
                    &master_info_file.display(),
                    e
                );
            }
        } else {
            log::info!("Removed master_info file '{}'", master_info_file.display());
        }
    }

    // 删除文件，通过读取index文件，一个一个删除
    #[cfg(not(feature = "ogr"))]
    {
        let index_filename = global_var.log_bin_index().clone();
        let reader = NativeEventReader::new(
            &index_filename,
            channel_name.clone(),
            None,
            Some(global_var.binlog_file_cache_size()),
        )
        .await;

        match reader.list_files().await {
            Ok(files) => {
                for binlog_filename in files {
                    if let Err(e) = remove_file(&binlog_filename).await {
                        if e.kind() != io::ErrorKind::NotFound {
                            log::error!(
                                "binlog_filename={} remove failed: {:?}",
                                binlog_filename,
                                e
                            );
                        }
                    } else {
                        log::info!("Removed binary log file '{}'", binlog_filename);
                    }
                }
            }
            Err(e) => {
                log::error!("reader list_files failed, {}", e);
            }
        }

        // log_bin_index

        if let Err(e) = remove_file(&index_filename).await {
            if e.kind() != io::ErrorKind::NotFound {
                log::error!("log_bin_index={} remove failed: {:?}", &index_filename, e);
            }
        } else {
            log::info!("Removed binary log index file '{}'", &index_filename);
        }
    }

    // 重置
    remove_slave_info(channel_name);

    // 清除 rpl_slave_status
    remove_rpl_slave_status(channel_name);

    // 保存所有的channel
    if let Err(e) = flush_all_rpl_slave_status().await {
        log::error!("flush_all_rpl_slave_status failed, {}", e);
    }

    let mut var = GLOBAL_SYSVARS.write();
    var.aella_mut().with_gtid_current_pos(String::new());
    var.aella_mut().with_gtid_slave_pos(String::new());
}

async fn reset_master() {
    // 重置
    let mut var = GLOBAL_SYSVARS.write();
    var.aella_mut().with_gtid_executed(String::new());
}

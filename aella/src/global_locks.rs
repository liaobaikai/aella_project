use std::{
    collections::HashMap,
    io::{self},
    sync::Arc,
};

use bytes::BytesMut;
use lazy_static::lazy_static;
use mysql_common::{
    io::ParseBuf,
    proto::{MyDeserialize, MySerialize},
};
use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{
    com::query::sql_ext::SourceInfo, dump::RplSemiSyncMaster, mysqld::StatusTypes, process::{Process, ProcessCommand}, rpl::{
        info::SlaveInfo, rename_with_channel, status::SlaveStatus
    }, variable::{AellaConfig, sysvars}
};

const MIN_SLAVE_COUNT: usize = 4;

lazy_static! {

    // User: Plain-Password
    pub static ref USER_CACHING_SHA2_PASSWORD:
        Arc<RwLock<HashMap<String, String>>> = Arc::new(RwLock::new(HashMap::new()));

    // 参数信息
    pub static ref GLOBAL_SYSVARS:
        Arc<RwLock<AellaConfig>> = Arc::new(RwLock::new(AellaConfig::default()));

    // 连接ID
    pub static ref USER_CONN_ID:
        Arc<RwLock<u32>> = Arc::new(RwLock::new(0));

    // 当日志发送给slave后，需要获取到锁后才能继续发送binlog，否则等待
    // HashMap: <CONN_ID, ACK_DATA_FROM_SLAVE>
    pub static ref SEMI_SYNC_ACK_LOCK:
        Arc<RwLock<HashMap<u32, BytesMut>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));

    // 只有当当前线程为BINLOG_DUMP且需要ACK时，才会有数据
    pub static ref CONN_BINLOG_DUMP_STREAM_ACK:
        Arc<RwLock<HashMap<u32, bool>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));

    // 半同步复制的master信息
    pub static ref RPL_SEMI_SYNC_MASTER:
        Arc<RwLock<RplSemiSyncMaster>> = Arc::new(RwLock::new(RplSemiSyncMaster::new()));

    // 连接信息
    pub static ref GLOBAL_PROCESSES:
        Arc<RwLock<HashMap<u32, Process>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));

    // 任务取消句柄
    pub static ref GLOBAL_TOKENS:
        Arc<RwLock<HashMap<u32, CancellationToken>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));
    pub static ref GLOBAL_SLAVE_IO_TOKENS:
        Arc<RwLock<HashMap<u32, CancellationToken>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));

    // 停止标识
    pub static ref SHUTDOWN_FLAGS:
        Arc<RwLock<bool>> = Arc::new(RwLock::new(false));

    // Slave复制状态
    pub static ref CHANNEL_RPL_SlAVE_INFO:
        Arc<RwLock<HashMap<String, SlaveInfo>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));
    pub static ref CHANNEL_RPL_SLAVE_STATUS:
        Arc<RwLock<HashMap<String, Vec<u8>>>> = Arc::new(RwLock::new(HashMap::with_capacity(MIN_SLAVE_COUNT)));

}

// 下一个connection_id
pub fn next_connection_id() -> u32 {
    let mut conn_id = USER_CONN_ID.write();
    if *conn_id == u32::MAX {
        *conn_id = 0;
    }
    *conn_id += 1;
    log::debug!("New conn_id: {}", conn_id);
    *conn_id
}

// 添加Token
pub fn add_token(id: u32, token: CancellationToken) {
    GLOBAL_TOKENS.write().insert(id, token);
}

// 是否已执行Cancel
pub fn cancel_token(id: u32) -> bool {
    // Acquired Lock: ReadOnly
    let lock = GLOBAL_TOKENS.read();
    let resp = match lock.get(&id) {
        Some(token) => {
            token.cancel();
            true
        }
        None => false,
    };
    resp
}

// 删除Token
pub fn remove_token(id: u32) {
    if let Some(mut lock) = GLOBAL_TOKENS.try_write() {
        // Acquired Lock: ReadWrite
        lock.remove(&id);
    }
}

// 添加Process信息
pub fn add_process(id: u32, process: Process) {
    GLOBAL_PROCESSES.write().insert(id, process);
}

// 更新process信息
pub fn update_process(id: u32, process: Process) {
    if GLOBAL_PROCESSES.read().contains_key(&id) {
        GLOBAL_PROCESSES.write().insert(id, process);
    }
}

// 获取process信息
pub fn get_process(id: u32) -> Option<Process> {
    /*LOCK*/
    let lock = GLOBAL_PROCESSES.read();
    // Acquired Lock: ReadOnly
    let value = lock.get(&id).clone();
    // Released Lock
    match value {
        Some(p) => Some(p.clone()),
        _ => None,
    }
}

// 删除Process
pub fn remove_process(id: u32) {
    GLOBAL_PROCESSES.write().remove(&id);
}

// 通过channel_name获取线程ID
pub fn get_process_id_with_channel(channel_name: &Option<String>) -> Option<u32> {
    for (id, process) in get_all_processes() {
        match process.command() {
            ProcessCommand::SlaveIO(chan) if channel_name == chan => {
                return Some(id);
            }
            _ => {}
        }
    }
    None
}

// 通过线程ID获取channel_name
pub fn get_channel_with_process_id(id: u32) -> Option<String> {
    match get_all_processes().get(&id) {
        Some(process) => match process.command() {
            ProcessCommand::SlaveIO(chan) => {
                return chan.clone();
            }
            _ => {}
        },
        _ => {}
    }
    None
}

pub fn get_all_processes() -> HashMap<u32, Process> {
    // Acquired Lock: ReadOnly
    GLOBAL_PROCESSES.read().clone()
}

//
pub fn remove_token_and_process(id: u32) {
    remove_token(id);
    remove_process(id);
}

pub fn update_slave_info(channel_name: &Option<String>, slave_info: SlaveInfo) {
    // Acquired Lock: ReadWrite
    CHANNEL_RPL_SlAVE_INFO
        .write()
        .insert(channel_name.clone().unwrap_or_default(), slave_info);
}

pub fn remove_slave_info(channel_name: &Option<String>) {
    CHANNEL_RPL_SlAVE_INFO
        .write()
        .remove(&channel_name.clone().unwrap_or_default());
}

pub fn get_source_info_from_file(channel_name: &Option<String>) -> Option<SourceInfo> {
    let master_info_file = rename_with_channel(&sysvars().master_info_file(), channel_name);
    // 只读文件
    if let Ok(file) = std::fs::OpenOptions::new()
        .read(true)
        .open(&master_info_file)
    {
        let rdr = std::io::BufReader::new(file);
        match serde_json::from_reader(rdr) {
            Ok(value) => {
                let si: SourceInfo = value;
                return Some(si);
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
    None
}

pub fn get_slave_info(channel_name: &Option<String>) -> SlaveInfo {
    let lock = CHANNEL_RPL_SlAVE_INFO.read();
    let slave_info = lock.get(&channel_name.clone().unwrap_or_default());
    let si = match slave_info {
        Some(slave_info) => slave_info.clone(),
        None => {
            let mut slave_info = SlaveInfo::default();
            match get_source_info_from_file(channel_name) {
                Some(si) => slave_info.with_source_info(si),
                None => {}
            }
            slave_info
        }
    };
    si
}

pub fn get_all_slave_info() -> Vec<SlaveInfo> {
    CHANNEL_RPL_SlAVE_INFO
        .read()
        .values()
        .map(|v| v.clone())
        .collect()
}

pub fn get_all_slave_info_with_map() -> HashMap<String, SlaveInfo> {
    CHANNEL_RPL_SlAVE_INFO.read().clone()
}

pub fn get_all_rpl_slave_status() -> HashMap<String, Vec<u8>> {
    CHANNEL_RPL_SLAVE_STATUS.read().clone()
}

pub fn update_rpl_slave_status(channel_name: &Option<String>, raw: Vec<u8>) {
    let key = channel_name.clone().unwrap_or_default();
    // if CHANNEL_RPL_SLAVE_STATUS.read().contains_key(&key) {
    CHANNEL_RPL_SLAVE_STATUS.write().insert(key, raw);
    // }
}

pub fn add_rpl_slave_status(channel_name: &Option<String>, raw: Vec<u8>) {
    CHANNEL_RPL_SLAVE_STATUS
        .write()
        .insert(channel_name.clone().unwrap_or_default(), raw);
}

pub fn remove_rpl_slave_status(channel_name: &Option<String>) {
    CHANNEL_RPL_SLAVE_STATUS
        .write()
        .remove(&channel_name.clone().unwrap_or_default());
}

pub fn get_rpl_slave_status(channel_name: &Option<String>) -> Option<Vec<u8>> {
    let channel_name = channel_name.clone().unwrap_or_default();
    match CHANNEL_RPL_SLAVE_STATUS.read().get(&channel_name) {
        Some(raw) => Some(raw.clone()),
        None => None,
    }
}

pub fn start_rpl_slave_status(channel_name: &Option<String>) {
    if let Some(raw) = get_rpl_slave_status(channel_name) {
        match SlaveStatus::deserialize((), &mut ParseBuf(&raw)) {
            Ok(mut ss) => {
                ss.with_status(StatusTypes::SLAVE_IO_RUNNING);

                let mut buf = Vec::new();
                ss.serialize(&mut buf);
                add_rpl_slave_status(channel_name, buf);
            }
            Err(e) => {
                log::error!(
                    "start_rpl_slave_status: SlaveStatus deserialize failed, {}",
                    e
                );
            }
        }
    }
}

// 将状态设置为STOP_ALL
pub fn stop_rpl_slave_status(channel_name: &Option<String>) {
    if let Some(raw) = get_rpl_slave_status(channel_name) {
        match SlaveStatus::deserialize((), &mut ParseBuf(&raw)) {
            Ok(mut ss) => {
                ss.with_status(StatusTypes::STOP_ALL);

                let mut buf = Vec::new();
                ss.serialize(&mut buf);
                update_rpl_slave_status(channel_name, buf);
            }
            Err(e) => {
                log::error!(
                    "stop_rpl_slave_status: SlaveStatus deserialize failed, {}",
                    e
                );
            }
        }
    }
}

pub async fn flush_all_rpl_slave_status() -> Result<(), io::Error> {
    // 保存所有的channel
    let mut raw = Vec::new();
    for values in get_all_rpl_slave_status().values() {
        raw.extend_from_slice(&values);
    }
    log::debug!(
        "flush_all_rpl_slave_status::channel_rpl_slave_status: {:?}",
        raw
    );
    let slave_status_file = sysvars().slave_status_file().clone();
    tokio::fs::write(&slave_status_file, raw).await
}

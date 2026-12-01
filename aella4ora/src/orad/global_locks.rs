use std::{collections::HashMap, sync::Arc};

use lazy_static::lazy_static;
use parking_lot::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{
    error::Error,
    orad::{inst::InstanceStatus, param::AellaConfig},
};

lazy_static! {

    // 参数信息
    pub static ref GLOBAL_SYSVARS:
        Arc<RwLock<AellaConfig>> = Arc::new(RwLock::new(AellaConfig::default()));

    // 连接ID
    pub static ref USER_SID:
        Arc<RwLock<u32>> = Arc::new(RwLock::new(0));

    // 是否正在关闭程序，那个sid在执行关闭
    // user_id
    pub static ref PENDING_SHUTDOWN_USER_SID:
        Arc<RwLock<u32>> = Arc::new(RwLock::new(0));

    // 活跃连接ID: SID: (true=User-Connections, false=Build-in)
    pub static ref ACTIVE_SID:
        Arc<RwLock<HashMap<u32, bool>>> = Arc::new(RwLock::new(HashMap::with_capacity(151)));

    // RFSDBI: 实例信息
    // pub static ref INSTANCE_INFO: Arc<RwLock<HashMap<u32, DbStandby>>> = Arc::new(RwLock::new(HashMap::new()));

    /// 包含全部的实例<br>
    /// AELLA_INSTANCE=<dgid: InstanceStatus>
    pub static ref AELLA_STATUS: Arc<RwLock<HashMap<u32, InstanceStatus>>> = Arc::new(RwLock::new(HashMap::with_capacity(10)));

    // 用于关闭会话
    pub static ref AELLA_CONNECTION_TOKEN: Arc<RwLock<HashMap<u32, CancellationToken>>> = Arc::new(RwLock::new(HashMap::with_capacity(151)));

}

// 下一个connection_id
// 在用的不能再次分配
pub fn next_connection_id() -> anyhow::Result<u32> {
    // if { *PENDING_SHUTDOWN_USER_SID.read() } != 0 {
    //     // ORA-01033
    //     return Err(Error::ShutdownInProgress.into());
    // }

    let mut sid = USER_SID.write();
    if *sid == u32::MAX {
        *sid = 0;
    }

    let sids = ACTIVE_SID.read();
    let mut i = *sid;
    loop {
        i += 1;
        if sids.get(&i).is_none() {
            *sid = i;
            break;
        }
        if i == u32::MAX {
            return Err(Error::NoIdleSIDError.into());
        }
    }

    log::debug!("New SID:{}", sid);
    Ok(*sid)
}

// #[derive(Debug, Clone)]
// pub struct DbStandby {
//     /// Database Charset
//     // charset: Charset,
//     /// Database Identifier (主备保持一致)
//     // pub _dbi: u32,
//     // applied SCN
//     // ascnb: u32,
//     // ascnw: u32,
//     /// THREAD#_SEQUENCE#: FIRST_CHANGE#
//     pub _thrd_lscn: HashMap<String, u64>,
//     /// THREAD#: SEQUENCE#(STATUS=CURRENT)
//     pub thrd_cseq: HashMap<u16, u32>,
//     /// THREAD#: SEQUENCE#(ARC=true)
//     /// lsa: Log Sequence Archive
//     pub thrd_lsa: HashMap<u16, Vec<u32>>,

//     /// 发送ParamRFX需要一个inc
//     // rfx_inc: u16,
//     /// THREAD#: SEQUENCE# Log Sequence Transport
//     pub thrd_lsq: HashMap<u16, u32>,
//     pub thrd_hsq: HashMap<u16, u32>,
//     ///
//     pub gap_flag: bool,
//     // connections: HashMap
// }

// impl DbStandby {
//     // pub const DEFAULT_STANDBY_DBI: u32 = 2988062489;
//     pub fn new() -> Self {
//         let mut thrd_lsq = HashMap::new();
//         if let Some(map) = sysvars().lsq() {
//             for (k, v) in map {
//                 let key = k.to_lowercase();
//                 let key = key.trim_start_matches("thrd");
//                 match key.parse::<u16>() {
//                     Ok(thrd) => {
//                         thrd_lsq.insert(thrd, *v);
//                     }
//                     Err(_) => {
//                         log::error!("Thread# parse error: format thrdN=N");
//                         exit(1);
//                     }
//                 }
//             }
//         }
//         let mut thrd_hsq = HashMap::new();
//         if let Some(map) = sysvars().hsq() {
//             for (k, v) in map {
//                 let key = k.to_lowercase();
//                 let key = key.trim_start_matches("thrd");
//                 match key.parse::<u16>() {
//                     Ok(thrd) => {
//                         thrd_hsq.insert(thrd, *v);
//                     }
//                     Err(_) => {
//                         log::error!("Thread# parse error: format thrdN=N");
//                         exit(1);
//                     }
//                 }
//             }
//         }

//         // AELLA_ORA_THREAD_LSQ1=300
//         // AELLA_ORA_THREAD_HSQ1=320
//         // AELLA_ORA_THREAD_LSQ2=500
//         // AELLA_ORA_THREAD_HSQ2=500
//         for (key, value) in env::vars() {
//             if key.starts_with("AELLA_ORA_THREAD_LSQ") {
//                 let thrd = match key
//                     .trim_start_matches("AELLA_ORA_THREAD_LSQ")
//                     .parse::<u16>()
//                 {
//                     Ok(v) => v,
//                     Err(_) => {
//                         log::error!(
//                             "Thread# parse error: format AELLA_ORA_THREAD_LSQn=N, n>0 and N>0"
//                         );
//                         exit(1);
//                     }
//                 };
//                 let seq = match value.parse::<u32>() {
//                     Ok(v) => v,
//                     Err(_) => {
//                         log::error!(
//                             "Thread# parse error: format AELLA_ORA_THREAD_LSQn=N, n>0 and N>0"
//                         );
//                         exit(1);
//                     }
//                 };
//                 thrd_lsq.insert(thrd, seq);
//             }

//             if key.starts_with("AELLA_ORA_THREAD_HSQ") {
//                 let thrd = match key
//                     .trim_start_matches("AELLA_ORA_THREAD_HSQ")
//                     .parse::<u16>()
//                 {
//                     Ok(v) => v,
//                     Err(_) => {
//                         log::error!(
//                             "Thread# parse error: format AELLA_ORA_THREAD_HSQn=N, n>0 and N>0"
//                         );
//                         exit(1);
//                     }
//                 };
//                 let seq = match value.parse::<u32>() {
//                     Ok(v) => v,
//                     Err(_) => {
//                         log::error!(
//                             "Thread# parse error: format AELLA_ORA_THREAD_HSQn=N, n>0 and N>0"
//                         );
//                         exit(1);
//                     }
//                 };
//                 thrd_hsq.insert(thrd, seq);
//             }
//         }

//         Self {
//             // charset: Charset::AL32UTF8,
//             // _dbi: Self::DEFAULT_STANDBY_DBI,
//             _thrd_lscn: HashMap::new(),
//             thrd_cseq: HashMap::new(),
//             thrd_lsa: HashMap::new(),
//             // rfx_inc: 1,
//             thrd_lsq,
//             thrd_hsq,
//             gap_flag: true,
//         }
//     }
// }

// pub fn update_db_standby(rfsdbi: u32, db_standby: DbStandby) -> Option<DbStandby> {
//     if log::log_enabled!(log::Level::Trace) {
//         log::trace!("db_standby: {:?}", db_standby);
//     }
//     INSTANCE_INFO.write().insert(rfsdbi, db_standby)
// }

// pub fn get_db_standby(rfsdbi: u32) -> Option<DbStandby> {
//     INSTANCE_INFO.read().get(&rfsdbi).cloned()
// }

#[cfg(test)]
#[allow(unused)]
mod tests {
    use std::collections::HashMap;

    use oracle_common::io::{MyDeserialize, MySerialize, ParseBuf};

    use crate::orad::inst::{AellaStatus, InstanceStatus};

    #[test]
    fn test() {
        let lsq = 1000;
        let seq = 0;
        let hsq = 0;

        let inst = InstanceStatus::new("", "", 1, 1, 0);
        let mut buf = Vec::new();
        inst.serialize(&mut buf);
        println!("buf: {:?}", buf);

        let new_inst = InstanceStatus::deserialize((), &mut ParseBuf(&buf)).unwrap();
        println!("new_inst: {:#?}", new_inst);

        let mut map = HashMap::new();
        map.insert(0, inst);

        let ai = AellaStatus::new(map);
        let mut data = Vec::new();
        ai.serialize(&mut data);

        println!("ai_data: {:?}", data);
        println!("ai_data: {:?}", data.len());

        let de_ai = AellaStatus::deserialize((), &mut ParseBuf(&data)).unwrap();
        println!("de_ai_data: {:?}", de_ai);
    }
}

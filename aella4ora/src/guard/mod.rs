use std::net::SocketAddr;

use crate::orad::global_locks::ACTIVE_SID;

pub mod ip;
// pub mod user;

pub struct ActiveSidGuard {
    sid: u32,
}

impl ActiveSidGuard {
    pub fn try_acquire(sid: u32, max_connections: usize) -> Option<Self> {
        let mut active = ACTIVE_SID.write();
        if active.len() >= max_connections {
            return None;
        }
        active.insert(sid, true);
        Some(Self { sid })
    }
}

impl Drop for ActiveSidGuard {
    fn drop(&mut self) {
        ACTIVE_SID.write().remove(&self.sid);
    }
}

#[allow(unused)]
pub fn unknown_data_packets(client: &SocketAddr, client_name: &str) {
    log::warn!("{} - port {} - Unknown packets: {:?}", client.ip(), client.port(), client_name);
}

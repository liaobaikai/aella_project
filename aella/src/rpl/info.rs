use crate::{com::query::sql_ext::SourceInfo, mysqld::StatusTypes, rpl::status::MySQLFlags, variable::sysvars};

// IO线程状态
#[derive(Debug, Clone, Default)]
pub struct SlaveInfo {
    // 是否为Mariadb
    mysql_flags: Option<MySQLFlags>,
    // 状态，可视化状态文本
    state: String,
    // 当前复制状态: 停止和运行
    status: StatusTypes,
    // 输出的消息,考虑后续通过 show slave status\G查看消息
    last_io_errno: u16,
    last_io_error: String,
    // 记录用户执行的change master to信息,后续为了更新当前的filename和pos
    source_info: SourceInfo,
    // 是否启用半同步复制
    // semi_sync: bool,
    // 回复ack的次数
    rpl_semi_sync_slave_yes_tx: usize,
    // 上次的心跳时间跟本地时间的间隔，单位秒
    seconds_behind_master: i32,
    // 用于持久化，即重启的时候会读取这个配置
    // Mariadb
    gtid_slave_pos: String,
    // Mariadb
    gtid_current_pos: String,
    // MySQL
    slave_gtid_executed: Vec<String>,
    // 源库的server_id，主要是 show slave status\G查看
    source_server_id: u32,
    // 可视化UUID
    source_uuid: String,
    // 是否用断点信息读取
}

impl SlaveInfo {
    pub fn with_status(&mut self, status: StatusTypes) {
        self.status = status;
    }

    pub fn add_status(&mut self, status: StatusTypes) {
        log::trace!("enter add_status: {}, add: {}", self.status.bits(), status.bits());
        self.status |= status;
        log::trace!("leave add_status: {}", self.status.bits());
    }

    pub fn status(&self) -> StatusTypes {
        self.status
    }

    pub fn semi_sync(&self) -> bool {
        sysvars().rpl_semi_sync_slave_enabled()
    }

    pub fn with_last_io_error(&mut self, last_io_error: String) {
        self.last_io_error = last_io_error;
    }

    pub fn last_io_error(&self) -> &String {
        &self.last_io_error
    }

    pub fn with_last_io_errno(&mut self, last_io_errno: u16) {
        self.last_io_errno = last_io_errno;
    }

    pub fn last_io_errno(&self) -> u16 {
        self.last_io_errno
    }

    pub fn with_source_info(&mut self, source_info: SourceInfo) {
        self.source_info = source_info;
    }

    pub fn source_info(&self) -> &SourceInfo {
        &self.source_info
    }

    pub fn source_info_mut(&mut self) -> &mut SourceInfo {
        &mut self.source_info
    }

    pub fn with_rpl_semi_sync_slave_yes_tx(&mut self, rpl_semi_sync_slave_yes_tx: usize) {
        self.rpl_semi_sync_slave_yes_tx = rpl_semi_sync_slave_yes_tx;
    }

    pub fn add_rpl_semi_sync_slave_yes_tx(&mut self) {
        self.rpl_semi_sync_slave_yes_tx += 1;
    }

    pub fn with_seconds_behind_master(&mut self, seconds_behind_master: i32) {
        self.seconds_behind_master = seconds_behind_master;
    }

    pub fn seconds_behind_master(&self) -> i32 {
        self.seconds_behind_master
    }

    pub fn with_gtid_slave_pos(&mut self, gtid_slave_pos: String) {
        self.gtid_slave_pos = gtid_slave_pos;
    }

    pub fn gtid_slave_pos(&self) -> &String {
        &self.gtid_slave_pos
    }

    pub fn with_gtid_current_pos(&mut self, gtid_current_pos: String) {
        self.gtid_current_pos = gtid_current_pos;
    }

    #[allow(unused)]
    pub fn gtid_current_pos(&self) -> &String {
        &self.gtid_current_pos
    }

    pub fn with_source_server_id(&mut self, source_server_id: u32) {
        self.source_server_id = source_server_id;
    }

    pub fn source_server_id(&self) -> u32 {
        self.source_server_id
    }

    pub fn with_slave_gtid_executed(&mut self, slave_gtid_executed: Vec<String>) {
        self.slave_gtid_executed = slave_gtid_executed;
    }

    pub fn slave_gtid_executed(&self) -> Vec<String> {
        self.slave_gtid_executed.clone()
    }

    pub fn with_source_uuid(&mut self, source_uuid: String) {
        self.source_uuid = source_uuid
    }

    pub fn source_uuid(&self) -> &String {
        &self.source_uuid
    }

    pub fn with_mysql_flags(&mut self, mysql_flags: MySQLFlags) {
        self.mysql_flags = Some(mysql_flags)
    }

    pub fn mysql_flags(&self) -> Option<MySQLFlags> {
        self.mysql_flags
    }

    pub fn state(&self) -> &String {
        &self.state
    }

    pub fn with_state(&mut self, state: String) {
        self.state = state
    }
}


// #[cfg(test)]
// mod tests {
//     use crate::{mysqld::StatusTypes, rpl::info::SlaveInfo};


//     #[test]
//     fn test(){

//         let mut si = SlaveInfo::default();
//         si.with_status(StatusTypes::SLAVE_IO_RUNNING);

//         println!("si: {:?}", si.status().bits());

//         si.add_status(StatusTypes::SLAVE_IO_ERR_RECONNECT);

//         println!("si: {:?}", si.status().bits());
//     }
// }
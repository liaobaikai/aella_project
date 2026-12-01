use std::{any::Any, collections::HashMap, env, fmt::Display, path::Path};

use anyhow::{Result, anyhow};
use bytes::BytesMut;

use mysql_async::consts::{CapabilityFlags, ColumnType};
use mysql_common::{
    io::ParseBuf,
    misc::raw::{RawBytes, RawInt, bytes::EofBytes},
};
use sqlparser::{
    ast::{
        BinaryOperator, ContextModifier, Expr, Function, Select, SelectItem, Set, SetExpr,
        ShowStatementFilter, Statement, UnaryOperator, Value,
    },
    dialect::MySqlDialect,
    parser::Parser,
    tokenizer::Location,
};

use crate::{
    com::{
        Feedback, FeedbackTable, err_packet, ok_packet_raw,
        query::{
            select_func::{
                binlog_gtid_pos, current_timestamp, query_fn_name, unix_timestamp, user, version,
            },
            set::{get_var_setting_key, get_var_setting_value},
            sql_ext::{QueryCommand, ServerCommand, UseGtidMode, parse_sql_ext},
        },
        unsupported_syntax_err,
    },
    consts::Command,
    global_locks::{
        GLOBAL_SYSVARS, cancel_token, get_all_processes, get_all_slave_info, get_process,
        get_slave_info, update_process,
    },
    mysqld::StatusTypes,
    process::ProcessCommand,
    rpl::status::MySQLFlags,
    variable::{
        Variable, get_global_var, get_global_vars, get_session_var, get_session_vars, sysvars,
    },
};

pub mod select_func;
pub mod set;
pub mod sql_ext;

pub const MARIADB_SHOW_SLAVE_STATUS_HEADERS: [&str; 54] = [
    "Slave_IO_State",
    "Master_Host",
    "Master_User",
    "Master_Port",
    "Connect_Retry",
    "Master_Log_File",
    "Read_Master_Log_Pos",
    "Relay_Log_File",
    "Relay_Log_Pos",
    "Relay_Master_Log_File",
    "Slave_IO_Running",
    "Slave_SQL_Running",
    "Replicate_Do_DB",
    "Replicate_Ignore_DB",
    "Replicate_Do_Table",
    "Replicate_Ignore_Table",
    "Replicate_Wild_Do_Table",
    "Replicate_Wild_Ignore_Table",
    "Last_Errno",
    "Last_Error",
    "Skip_Counter",
    "Exec_Master_Log_Pos",
    "Relay_Log_Space",
    "Until_Condition",
    "Until_Log_File",
    "Until_Log_Pos",
    "Master_SSL_Allowed",
    "Master_SSL_CA_File",
    "Master_SSL_CA_Path",
    "Master_SSL_Cert",
    "Master_SSL_Cipher",
    "Master_SSL_Key",
    "Seconds_Behind_Master",
    "Master_SSL_Verify_Server_Cert",
    "Last_IO_Errno",
    "Last_IO_Error",
    "Last_SQL_Errno",
    "Last_SQL_Error",
    "Replicate_Ignore_Server_Ids",
    "Master_Server_Id",
    "Master_SSL_Crl",
    "Master_SSL_Crlpath",
    "Using_Gtid",
    "Gtid_IO_Pos",
    "Replicate_Do_Domain_Ids",
    "Replicate_Ignore_Domain_Ids",
    "Parallel_Mode",
    "SQL_Delay",
    "SQL_Remaining_Delay",
    "Slave_SQL_Running_State",
    "Slave_DDL_Groups",
    "Slave_Non_Transactional_Groups",
    "Slave_Transactional_Groups",
    "Replicate_Rewrite_DB",
];

pub const MYSQL_SHOW_SLAVE_STATUS_HEADERS: [&str; 57] = [
    "Slave_IO_State",
    "Master_Host",
    "Master_User",
    "Master_Port",
    "Connect_Retry",
    "Master_Log_File",
    "Read_Master_Log_Pos",
    "Relay_Log_File",
    "Relay_Log_Pos",
    "Relay_Master_Log_File",
    "Slave_IO_Running",
    "Slave_SQL_Running",
    "Replicate_Do_DB",
    "Replicate_Ignore_DB",
    "Replicate_Do_Table",
    "Replicate_Ignore_Table",
    "Replicate_Wild_Do_Table",
    "Replicate_Wild_Ignore_Table",
    "Last_Errno",
    "Last_Error",
    "Skip_Counter",
    "Exec_Master_Log_Pos",
    "Relay_Log_Space",
    "Until_Condition",
    "Until_Log_File",
    "Until_Log_Pos",
    "Master_SSL_Allowed",
    "Master_SSL_CA_File",
    "Master_SSL_CA_Path",
    "Master_SSL_Cert",
    "Master_SSL_Cipher",
    "Master_SSL_Key",
    "Seconds_Behind_Master",
    "Master_SSL_Verify_Server_Cert",
    "Last_IO_Errno",
    "Last_IO_Error",
    "Last_SQL_Errno",
    "Last_SQL_Error",
    "Replicate_Ignore_Server_Ids",
    "Master_Server_Id",
    "Master_UUID",
    "Master_Info_File",
    "SQL_Delay",
    "SQL_Remaining_Delay",
    "Slave_SQL_Running_State",
    "Master_Retry_Count",
    "Master_Bind",
    "Last_IO_Error_Timestamp",
    "Last_SQL_Error_Timestamp",
    "Master_SSL_Crl",
    "Master_SSL_Crlpath",
    "Retrieved_Gtid_Set",
    "Executed_Gtid_Set",
    "Auto_Position",
    "Replicate_Rewrite_DB",
    "Channel_Name",
    "Master_TLS_Version",
];

pub fn map_sort<T: Display + Clone + Ord, F: Any + Clone>(values: HashMap<T, F>) -> Vec<(T, F)> {
    let mut tmp = values
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect::<Vec<(T, F)>>();
    tmp.sort_by_key(|x| x.0.clone());
    tmp
}

pub fn get_var(
    session_vars: &mut Variable,
    _user_vars: &mut HashMap<String, String>,
    cid: Vec<sqlparser::ast::Ident>,
) -> Result<(String, String)> {
    let mut var = String::new();
    let mut col_name = String::new();
    let mut is_global_variable = false;
    let mut is_session_variable = false;
    for id in cid {
        if !col_name.is_empty() {
            col_name.push_str(".");
        }
        col_name.push_str(&id.value);
        // 变量

        if is_global_variable {
            var = get_global_var(&id.value.to_lowercase())?;
            break;
        } else if is_session_variable {
            var = get_session_var(session_vars, &id.value.to_lowercase())?;
            break;
        } else {
            // Unsupport.
        }

        if id.value.to_lowercase().starts_with("@@global") {
            is_global_variable = true;
        } else if id.value.to_lowercase().starts_with("@@session") {
            is_session_variable = true;
        } else {
            // 列
        }
    }
    Ok((var, col_name))
}

// 获取sql片段
// Location记录的是行和列,需要索引+1
fn get_sql_substr(sql: &str, start: Location, end: Location) -> String {
    let mut s = String::new();
    for (index, sql_line) in sql.lines().enumerate() {
        let line = index + 1;
        let mut start_index = 0;
        let mut end_index = sql_line.len();
        if start.line as usize == line {
            // 这行开始
            start_index = start.column as usize - 1;
        }
        if line == end.line as usize {
            end_index = end.column as usize - 1;
        }
        s.push_str(&sql_line[start_index..end_index]);

        if line == end.line as usize {
            break;
        }

        s.push('\n');
    }
    s
}

//
// 文件名列表
// 只显示未删除的文件
//
// +---------------+-----------+-----------+
// | Log_name      Source_log_name | File_size |    Locked |  Expired |
// +---------------+-----------+-----------+
// | binlog.000015 |    724935 |       Yes |
// | binlog.000016 |    733481 |       Yes |
// +---------------+-----------+-----------+
#[cfg(feature = "ogr")]
pub async fn handle_show_binary_logs(
    _client_capabilities: CapabilityFlags,
    reader: &mut ogrcc::io::reader::HWoGREventReader,
    channel_name: Option<String>,
) -> FeedbackTable {
    let mut tab = FeedbackTable::new();
    tab.full_header(vec![
        "Log_name",
        "Source_log_name",
        "File_size",
        "Locked",
        "Expired",
    ]);
    // Header
    let index_manager = reader.index_manager();
    match index_manager.show_binary_logs(channel_name).await {
        Ok(list) => {
            for row in list.iter() {
                tab.rotate_row();
                for value in row.iter() {
                    tab.add_row_cell_value(Some(value.to_owned()));
                }
            }
        }
        Err(e) => {
            log::error!("show binary logs error: {}", e);
        }
    }

    log::trace!("handle_show_binary_logs::tab: {:?}", tab);
    tab
}

// purge binary logs to `mysql-bin.000001`
// purge binary logs before `yyyy-mm-dd hh24:mi:ss`
#[cfg(feature = "ogr")]
pub async fn handle_purge_binary_logs(
    _client_capabilities: CapabilityFlags,
    reader: &mut ogrcc::io::reader::HWoGREventReader,
    to: bool,
    before: bool,
    value: &str,
    channel_name: Option<String>,
) -> Feedback {
    match reader
        .index_manager()
        .purge_binary_logs(to, before, value, channel_name)
        .await
    {
        Ok((is_match_value, removed_count)) => {
            if is_match_value || removed_count > 0 {
                Feedback::Ok(ok_packet_raw(_client_capabilities, false))
            } else {
                Feedback::Err(err_packet(
                    _client_capabilities,
                    1373,
                    None,
                    format!("Target log `{}` not found in binlog index", value),
                ))
            }
        }
        Err(e) => Feedback::Err(err_packet(
            _client_capabilities,
            0000,
            None,
            format!("Unknown error when purge, {}", e),
        )),
    }
}

pub struct SqlCommand<'a> {
    //
    client_capabilities: CapabilityFlags,
    // 会话级变量
    session_vars: &'a mut Variable,
    user_vars: &'a mut HashMap<String, String>,
    // 默认为mysql
    is_mariadb_client: bool,
    // 查询的server是否为mariadb
    // is_mariadb_server: Option<bool>,
    conn_id: u32,
    // format: USER@IPADDR
    // user: String,
}

impl<'a> SqlCommand<'a> {
    pub fn new(
        conn_id: u32,
        session_vars: &'a mut Variable,
        user_vars: &'a mut HashMap<String, String>,
    ) -> Self {
        Self {
            client_capabilities: CapabilityFlags::empty(),
            session_vars,
            user_vars,
            is_mariadb_client: false,
            // is_mariadb_server: None,
            conn_id,
            // user: Default::default(),
        }
    }

    #[allow(unused)]
    pub fn get_session_vars(&self) -> &Variable {
        &self.session_vars
    }

    pub fn get_user_vars(&self, name: &str) -> Option<&String> {
        self.user_vars.get(name)
    }

    // pub fn user_vars_mut(&mut self) -> &mut HashMap<String, String> {
    //     &mut self.user_vars
    // }

    pub fn with_client_capabilities(&mut self, client_capabilities: CapabilityFlags) {
        self.client_capabilities.insert(client_capabilities);
    }

    pub fn with_db_capabilities(&mut self, _client_name: &str) {
        self.is_mariadb_client = match _client_name {
            "libmariadb" => true,
            "libmysql" | _ => false,
        };
    }

    pub fn with_user(&mut self, user: String) {
        self.user_vars.insert("user".to_owned(), user);
    }

    pub fn user(&self) -> Option<&String> {
        self.user_vars.get("user")
    }

    // 读取并解析命令,如果sqlparse不支持,则抛出错误信息
    //
    pub async fn read(&mut self, input: &mut BytesMut, conn_id: u32) -> Result<Feedback> {
        let mut buf = ParseBuf(&input);
        let com_val: RawInt<u8> = buf.parse(())?;
        let com: Command = match Command::try_from(*com_val) {
            Ok(c) => c,
            Err(e) => {
                log::error!("Unknown command: {:?}", e);
                return Ok(Feedback::Err(err_packet(
                    self.client_capabilities,
                    1111,
                    None,
                    format!("{:?}", e),
                )));
            }
        };

        let query: RawBytes<EofBytes> = buf.parse(())?;
        let sql = query.as_str().to_string();

        match com {
            Command::COM_QUERY => {
                // 更新状态
                if let Some(process) = get_process(conn_id) {
                    update_process(
                        conn_id,
                        process
                            .with_time(unix_timestamp())
                            .with_info(&sql)
                            .with_command(ProcessCommand::Query)
                            .with_state("Init"),
                    );
                }

                match self.query(&sql).await {
                    Ok(data) => return Ok(data),
                    Err(e) => {
                        if let Some(_) = e.downcast_ref::<sqlparser::parser::ParserError>() {
                            if sql.to_lowercase() == "shutdown" {
                                log::warn!("Do {}...", sql);
                                // 停止所有会话
                                // 获取所有的process
                                let mut slave_ids = vec![];
                                for id in get_all_processes().keys() {
                                    let id = id.clone();
                                    match get_process(id).unwrap().command() {
                                        ProcessCommand::SlaveIO(_chan) => {
                                            // 需要通过消息队列发送强停流程
                                            slave_ids.push(id);
                                            continue;
                                        }
                                        _ => {}
                                    }
                                    let _ = cancel_token(id);
                                    log::info!("Kill {}...", id);
                                }
                                return Ok(Feedback::Shutdown(
                                    slave_ids,
                                    ok_packet_raw(self.client_capabilities, false),
                                ));
                            }

                            // 单独处理 show slave 和 show replica
                            let fb = match parse_sql_ext(&sql)? {
                                QueryCommand::Rpl(x) => Feedback::ComBinlogRequest(x),
                                QueryCommand::Server(sc) => {
                                    match sc {
                                        ServerCommand::ShowReplicaStatus(channel_name)
                                        | ServerCommand::ShowSlaveStatus(channel_name) => {
                                            self.handle_show_slave_status(channel_name).await
                                        }
                                        ServerCommand::ShowBinaryLogs(channel_name) => {
                                            #[cfg(not(feature = "ogr"))]
                                            {
                                                self.handle_show_binary_logs(channel_name).await
                                            }

                                            #[cfg(feature = "ogr")]
                                            {
                                                Feedback::OGR(QueryCommand::Server(
                                                    ServerCommand::ShowBinaryLogs(channel_name),
                                                ))
                                            }
                                        }
                                        ServerCommand::PurgeBinaryLogs(
                                            to,
                                            before,
                                            value,
                                            channel,
                                        ) => {
                                            // purge binary logs to
                                            // purge binary logs before
                                            #[cfg(not(feature = "ogr"))]
                                            {
                                                self.handle_purge_binary_logs(
                                                    to, before, &value, channel,
                                                )
                                                .await
                                            }

                                            #[cfg(feature = "ogr")]
                                            {
                                                Feedback::OGR(QueryCommand::Server(
                                                    ServerCommand::PurgeBinaryLogs(to, before, value, channel),
                                                ))
                                            }
                                        }
                                    }
                                } // x => Feedback::ComBinlogRequest(x),
                            };
                            return Ok(fb);
                        }
                        return Err(e);
                    }
                }
            }
            Command::COM_QUIT => {
                log::debug!("Recv COM_QUIT conn_id: {}", self.conn_id);
                cancel_token(self.conn_id);
                return Ok(Feedback::Com(Command::COM_QUIT));
            }
            Command::COM_BINLOG_DUMP => {
                return Ok(Feedback::ComBinlogDump(input.clone()));
            }
            Command::COM_BINLOG_DUMP_GTID => {
                return Ok(Feedback::ComBinlogDumpGtid(input.clone()));
            }
            Command::COM_REGISTER_SLAVE => {
                return Ok(Feedback::ComRegisterSlave(input.clone()));
            }
            _ => {
                // 其他类型
                return Err(sqlparser::parser::ParserError::ParserError(format!("You have an error in your SQL syntax; check the manual that corresponds to your {} version for the right syntax to use near '{}' at line 1", env!("CARGO_PKG_DESCRIPTION"), sql)).into());
            }
        }
    }

    //
    // Not found:
    // ERROR 1373 (HY000): Target log not found in binlog index
    #[cfg(not(feature = "ogr"))]
    pub async fn handle_purge_binary_logs(
        &mut self,
        to: bool,
        before: bool,
        value: &str,
        channel_name: Option<String>,
    ) -> Feedback {
        use crate::io::native::NativeEventReader;
        use crate::io::to_real_filename;
        use std::time::SystemTime;
        use chrono::{DateTime, Local, NaiveDateTime};

        let s_channel_name = channel_name.clone().unwrap_or_default();

        let reader =
            NativeEventReader::new(sysvars().log_bin_index(), channel_name, None, None).await;

        // 删除的文件数
        let mut remove_count = 0;
        let mut is_match_value = false;
        match reader.list_files().await {
            Ok(lines) => {
                for line in lines.iter() {
                    // 删除文件
                    if to {
                        // 删除指定文件前的文件
                        let real_name = to_real_filename(&s_channel_name, line);
                        is_match_value = real_name == value;
                        if is_match_value {
                            break;
                        }
                    } else if before {
                        // 删除指定日期之前的文件
                        //
                        let ctime = match Path::new(line).metadata().and_then(|me| me.created()) {
                            Ok(ctime) => ctime,
                            Err(e) => {
                                log::error!(
                                    "File {} metadata created time get failed, {}",
                                    line,
                                    e
                                );
                                SystemTime::now()
                            }
                        };

                        if log::log_enabled!(log::Level::Trace) {
                            log::trace!(
                                "File {} metadata created `{}`, hit purge before `{}`",
                                line,
                                DateTime::<Local>::from(ctime).format("%Y-%m-%d %H:%M:%S"),
                                value
                            );
                        }

                        let from_datetime =
                            match NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S") {
                                Ok(dt) => {
                                    let dt: DateTime<Local> = DateTime::from_naive_utc_and_offset(
                                        dt,
                                        Local::now().offset().clone(),
                                    );
                                    dt.into()
                                }
                                Err(e) => {
                                    

                                    log::error!("Value `{}` parse failed, {}", value, e);
                                    SystemTime::now()
                                }
                            };

                        is_match_value = from_datetime >= ctime;
                        if is_match_value {
                            break;
                        }
                    }

                    remove_count += match tokio::fs::remove_file(Path::new(line)).await {
                        Ok(()) => {
                            if log::log_enabled!(log::Level::Trace) {
                                log::trace!("Removed binary log file {}", line);
                            }
                            1
                        }
                        Err(e) => {
                            log::error!("Remove file {} failed, {}", line, e);
                            0
                        }
                    };
                }
            }
            Err(e) => {
                return Feedback::Err(err_packet(
                    self.client_capabilities,
                    0,
                    None,
                    format!("Got file error: {}", e),
                ));
            }
        }

        if is_match_value || remove_count > 0 {
            Feedback::Ok(ok_packet_raw(self.client_capabilities, false))
        } else {
            Feedback::Err(err_packet(
                self.client_capabilities,
                1373,
                None,
                format!("Target log `{}` not found in binlog index", value),
            ))
        }
    }

    #[cfg(not(feature = "ogr"))]
    pub async fn handle_show_binary_logs(&mut self, channel_name: Option<String>) -> Feedback {
        let mut tab = FeedbackTable::new();
        // Header
        tab.full_header(vec!["Log_name", "Source_log_name", "File_size"]);

        use crate::io::native::NativeEventReader;
        use crate::io::to_real_filename;

        let s_channel_name = channel_name.clone().unwrap_or_default();

        // 读取文件列表
        let reader =
            NativeEventReader::new(sysvars().log_bin_index(), channel_name, None, None).await;
        match reader.list_files().await {
            Ok(lines) => {
                for line in lines.iter() {
                    // 查询文件大小

                    let file_size = match Path::new(line).metadata() {
                        Ok(meta) => meta.len().to_string(),
                        Err(e) => {
                            log::error!("Got file metadata error: {}", e);
                            "NaN".to_string()
                        }
                    };
                    tab.rotate_row();
                    tab.add_row_cell_value(Some(line.to_owned()));
                    tab.add_row_cell_value(Some(to_real_filename(&s_channel_name, line)));
                    tab.add_row_cell_value(Some(file_size));
                }
            }
            Err(e) => {
                return Feedback::Err(err_packet(
                    self.client_capabilities,
                    0,
                    None,
                    format!("Got file error: {}", e),
                ));
            }
        }

        Feedback::Table(tab)
    }

    pub async fn handle_show_slave_status(&mut self, channel_name: Option<String>) -> Feedback {
        // 4 show slave status\G
        let mut tab = FeedbackTable::new();

        let slave_info = get_slave_info(&channel_name);

        let headers = match slave_info.mysql_flags() {
            Some(MySQLFlags::MariaDB) => MARIADB_SHOW_SLAVE_STATUS_HEADERS.to_vec(),
            Some(MySQLFlags::MySQL) => MYSQL_SHOW_SLAVE_STATUS_HEADERS.to_vec(),
            _ => {
                // Empty set
                tab.full_header(MARIADB_SHOW_SLAVE_STATUS_HEADERS.to_vec());
                return Feedback::Table(tab);
            }
        };

        tab.rotate_row();
        let source_info = slave_info.source_info();
        for header in headers.clone() {
            // let mut value = None;
            //
            let value = match header {
                "Slave_IO_State" => Some(slave_info.state().clone()),
                "Master_Host" => source_info.source_host(),
                "Master_User" => source_info.source_user(),
                "Master_Port" => {
                    tab.add_row_cell(header, source_info.source_port());
                    continue;
                }
                "Connect_Retry" => {
                    tab.add_row_cell(header, source_info.source_connect_retry());
                    continue;
                }
                "Master_Log_File" => source_info.source_log_file(),
                "Read_Master_Log_Pos" => {
                    tab.add_row_cell(header, source_info.source_log_pos());
                    continue;
                }
                "Slave_IO_Running" => Some(
                    if slave_info.status().bits() == StatusTypes::SLAVE_IO_RUNNING.bits() {
                        "YES".to_owned()
                    } else {
                        "NO".to_owned()
                    },
                ),
                "Slave_SQL_Running" => Some("NO".to_owned()),
                "Last_IO_Errno" | "Last_Errno" => {
                    tab.add_row_cell(header, Some(slave_info.last_io_errno()));
                    continue;
                }
                "Last_IO_Error" => Some(slave_info.last_io_error().clone()),
                "Last_SQL_Errno" | "Until_Log_Pos" | "Exec_Master_Log_Pos" => {
                    // 假数据
                    tab.add_row_cell(header, Some(0));
                    continue;
                }
                "Relay_Log_Pos" => {
                    // 假数据
                    tab.add_row_cell(header, Some(4));
                    continue;
                }
                "Seconds_Behind_Master" => {
                    tab.add_row_cell(header, Some(slave_info.seconds_behind_master()));
                    continue;
                }
                "Using_Gtid" => Some(format!(
                    "{}",
                    if let Some(source_use_gtid) = source_info.source_use_gtid() {
                        match source_use_gtid {
                            UseGtidMode::CurrentPos => "Current_Pos",
                            UseGtidMode::ReplicaPos => "Slave_Pos",
                            UseGtidMode::No => "No",
                        }
                    } else {
                        "Unknown"
                    }
                )),
                "Gtid_IO_Pos" => Some(slave_info.gtid_slave_pos().clone()),
                "Master_Server_Id" => {
                    tab.add_row_cell(header, Some(slave_info.source_server_id()));
                    continue;
                }
                "Retrieved_Gtid_Set" => Some(slave_info.slave_gtid_executed().join(",")),
                "Auto_Position" => {
                    tab.add_row_cell(header, source_info.source_auto_position());
                    continue;
                }
                "Master_UUID" => Some(slave_info.source_uuid().clone()),
                "Channel_Name" => source_info.channel_name().clone(),
                _ => None,
            };
            tab.add_row_cell(header, value);
        }

        Feedback::Table(tab)
    }

    // 显示所有的连接情况
    fn handle_show_processlist(&mut self) -> Feedback {
        let mut tab = FeedbackTable::new();

        let all_status_info = get_all_slave_info();

        let processes = get_all_processes();
        for (_id, process) in map_sort(processes) {
            tab.rotate_row();
            tab.add_row_cell("Id", Some(process.pid()));
            tab.add_row_cell("User", Some(process.user().clone()));
            tab.add_row_cell("Host", Some(process.host().clone()));
            tab.add_row_cell::<u8>("db", None);
            tab.add_row_cell("Command", Some(process.command().to_string()));
            tab.add_row_cell(
                "Time",
                if process.time() == 0 {
                    None
                } else {
                    Some(unix_timestamp() - process.time())
                },
            );

            let mut state = String::new();
            match process.command() {
                ProcessCommand::SlaveIO(chan) => {
                    'inner: for si in all_status_info.iter() {
                        if si.source_info().channel_name() == *chan {
                            state.push_str(&si.state());
                            break 'inner;
                        }
                    }
                }
                _ => state.push_str(&process.state()),
            }

            tab.add_row_cell("State", Some(state));
            tab.add_row_cell(
                "Info",
                if process.info().is_empty() {
                    None
                } else {
                    Some(process.info().clone())
                },
            );
        }
        Feedback::Table(tab)
    }

    // 查询
    pub async fn query(&mut self, sql: &str) -> Result<Feedback> {
        for stmt in Parser::parse_sql(&MySqlDialect {}, &sql)? {
            match stmt {
                Statement::Query(q) => match *q.body {
                    SetExpr::Select(s) => {
                        return self.select(*s, &sql);
                    }
                    _ => {}
                },

                Statement::Set(s) => {
                    return self.set(s);
                }

                Statement::ShowVariables {
                    filter,
                    global,
                    session,
                } => {
                    return self.show(filter, global, session);
                }

                Statement::ShowDatabases {
                    terse: _,
                    history: _,
                    show_options: _,
                } => {
                    // 查找 datadir 目录下的所有目录，每一个目录标识一个数据库
                    let mut database_names = Vec::new();
                    for entry in std::fs::read_dir(sysvars().datadir())? {
                        match entry {
                            Ok(en) => {
                                if en.path().is_dir() {
                                    if en.path() == Path::new(&sysvars().log_bin_basename()) {
                                        continue;
                                    }
                                    let database_name = en
                                        .path()
                                        .file_name()
                                        .unwrap()
                                        .to_str()
                                        .unwrap()
                                        .to_string();
                                    database_names.push(database_name.clone());
                                    log::debug!("database: {:?}", database_name);
                                }
                            }
                            Err(_) => {}
                        }
                    }

                    let mut tab = FeedbackTable::new();
                    tab.header_mut()
                        .add_cell("Database", ColumnType::MYSQL_TYPE_STRING);
                    for database in database_names {
                        tab.rotate_row();
                        tab.add_row_cell_value(Some(database));
                    }

                    return Ok(Feedback::Table(tab));
                }

                Statement::ShowStatus {
                    filter: _,
                    global: _,
                    session: _,
                } => {
                    // 半同步的情况
                    // Rpl_semi_sync_master_clients
                    // Rpl_semi_sync_master_get_ack
                    // Rpl_semi_sync_master_request_ack
                    // Rpl_semi_sync_master_status
                    //
                }
                Statement::ShowVariable { variable } => {
                    let mut name = String::new();
                    for id in variable {
                        log::debug!("id: {:?}", id);
                        name.push_str(&id.value);
                    }

                    match name.to_lowercase().as_str() {
                        "processlist" => {
                            // 查看所有的连接
                            return Ok(self.handle_show_processlist());
                        }
                        _ => {}
                    }
                }

                Statement::Kill { modifier: _, id } => {
                    // 不处理，只返回处理成功的结果
                    // 需要区分 slave io_thread，因为源端无事件过来的时候，需要等心跳事件才能停止，这个不符合预期，应该要马上退出线程的。
                    let id = id as u32;
                    log::debug!("process: {:?}", get_process(id));
                    match get_process(id).unwrap().command() {
                        ProcessCommand::SlaveIO(_chan) => {
                            // 需要通过消息队列发送强停流程
                            return Ok(Feedback::KillSlaveIO(id));
                        }
                        _ => {}
                    }
                    if !cancel_token(id) {
                        return Ok(Feedback::Err(err_packet(
                            self.client_capabilities,
                            1094,
                            None,
                            format!("Unknown thread id: {:?}", id),
                        )));
                    }

                    log::info!("Killed process with conn_id: {}", id);
                    return Ok(Feedback::Ok(ok_packet_raw(self.client_capabilities, false)));
                }

                _ => {}
            }
        }
        Err(unsupported_syntax_err())
    }

    pub fn select_func(&mut self, sql: &str, f: Function, tab: &mut FeedbackTable) -> Result<()> {
        let fn_name = query_fn_name(&f);
        match fn_name.as_str() {
            "unix_timestamp" => {
                tab.add_row_cell(&fn_name, Some(unix_timestamp()));
            }
            "current_timestamp" | "now" => {
                tab.add_row_cell(&fn_name, Some(current_timestamp()));
            }
            "binlog_gtid_pos" => {
                let (arg_values, value) = binlog_gtid_pos(sql, &f);
                tab.add_row_cell(&format!("{}{}", fn_name, arg_values), Some(value));
            }
            "version" => {
                let (col_name, value) = version(&f);
                tab.add_row_cell(&col_name, Some(value));
            }
            "user" => {
                let col_name = user(&f);
                tab.add_row_cell(&col_name, Some(self.user().unwrap().clone()));
            }
            _ => {
                return Err(sqlparser::parser::ParserError::ParserError(
                    "Unsupported syntax".to_owned(),
                )
                .into());
            }
        };
        Ok(())
    }

    pub fn select(&mut self, s: Select, sql: &str) -> Result<Feedback> {
        let mut tab = FeedbackTable::new();
        tab.rotate_row();

        for item in s.projection {
            log::debug!("item: {:?}", item);
            match item {
                SelectItem::UnnamedExpr(exp) => match exp.clone() {
                    // 函数
                    Expr::Function(func) => {
                        self.select_func(sql, func, &mut tab)?;
                    }
                    Expr::Identifier(id) => {
                        let name = id.value;
                        if name.starts_with("@@") {
                            match get_session_var(
                                &mut self.session_vars,
                                &name.trim_start_matches("@@"),
                            ) {
                                Ok(value) => {
                                    tab.add_row_cell(&name, Some(value));
                                }
                                Err(e) => {
                                    if name.starts_with("@@") {
                                        // 系统全局参数
                                        return Err(anyhow!("{e}"));
                                    } else {
                                        return Err(anyhow!("{e}"));
                                    }
                                }
                            }
                        } else if name.starts_with("@") {
                            let value = match self.user_vars.get(&name) {
                                Some(value) => value.clone(),
                                None => String::new(),
                            };
                            tab.add_row_cell(&name, Some(value));
                            // Feedback::Table)
                        } else {
                            return Err(unsupported_syntax_err());
                        }
                    }
                    Expr::CompoundIdentifier(cid) => {
                        // a.b
                        let (value, name) = get_var(self.session_vars, self.user_vars, cid)?;
                        tab.add_row_cell(&name, Some(value));
                    }
                    Expr::BinaryOp { left, op, right } => {
                        log::debug!("exp: {:?}", exp.clone());
                        let loc = Location::new(0, 0);

                        // 计算
                        let left_value = match *left {
                            Expr::Value(v) => match v.value {
                                Value::Number(val, _flag) => (v.span.start, val.parse::<f64>()?),
                                _ => return Err(unsupported_syntax_err()),
                            },
                            Expr::UnaryOp { op, expr } => match *expr {
                                Expr::Value(v) => match v.value {
                                    Value::Number(val, _flag) => {
                                        let nval = val.parse::<f64>()?;
                                        match op {
                                            UnaryOperator::Minus => (
                                                Location::new(
                                                    v.span.start.line,
                                                    v.span.start.column,
                                                ),
                                                -nval,
                                            ),
                                            _ => (loc, nval),
                                        }
                                    }
                                    _ => return Err(unsupported_syntax_err()),
                                },
                                _ => return Err(unsupported_syntax_err()),
                            },
                            _ => return Err(unsupported_syntax_err()),
                        };

                        let right_value = match *right {
                            Expr::Value(v) => match v.value {
                                Value::Number(val, _flag) => (v.span.end, val.parse::<f64>()?),
                                _ => return Err(unsupported_syntax_err()),
                            },
                            Expr::UnaryOp { op, expr } => match *expr {
                                Expr::Value(v) => match v.value {
                                    Value::Number(val, _flag) => {
                                        let nval = val.parse::<f64>()?;
                                        match op {
                                            UnaryOperator::Minus => (v.span.end, -nval),
                                            _ => (loc, nval),
                                        }
                                    }
                                    _ => return Err(unsupported_syntax_err()),
                                },
                                _ => return Err(unsupported_syntax_err()),
                            },
                            _ => return Err(unsupported_syntax_err()),
                        };

                        let value = match op {
                            BinaryOperator::Plus => format!("{}", left_value.1 + right_value.1),
                            BinaryOperator::Minus => format!("{}", left_value.1 - right_value.1),
                            BinaryOperator::Multiply => {
                                format!("{:.2}", left_value.1 * right_value.1)
                            }
                            BinaryOperator::Divide => {
                                if right_value.1 == 0.0 {
                                    tab.add_row_cell::<u8>(
                                        &get_sql_substr(sql, left_value.0, right_value.0),
                                        None,
                                    );
                                    continue;
                                } else {
                                    format!("{:.5}", left_value.1 / right_value.1)
                                }
                            }
                            _ => String::new(),
                        };
                        tab.add_row_cell(
                            &get_sql_substr(sql, left_value.0, right_value.0),
                            Some(value),
                        );
                        continue;
                    }
                    _ => {
                        log::debug!("exp: {:?}", exp.clone());
                        return Err(unsupported_syntax_err());
                    }
                },
                _ => return Err(unsupported_syntax_err()),
            };
        }

        Ok(Feedback::Table(tab))
    }

    pub fn set(&mut self, s: Set) -> Result<Feedback> {
        match s {
            sqlparser::ast::Set::SingleAssignment {
                scope,
                hivevar: _,
                variable,
                values,
            } => {
                let (name, mut global, mut session, user) = get_var_setting_key(variable);
                global = global | (scope == Some(ContextModifier::Global));
                // 1, set server_id=123
                // 2, set session server_id=123
                // 3, set @@session.server_id=123
                session = session | (scope == Some(ContextModifier::Session)) | (!global & !user);

                // let cloned_name = name.clone();
                for exp in values {
                    let value = get_var_setting_value(self.session_vars, self.user_vars, exp)?;
                    if session {
                        self.session_vars.set(&name, &value)?;
                    } else if user {
                        self.user_vars.insert(name.clone(), value);
                    } else if global {
                        let mut var = GLOBAL_SYSVARS.write();
                        var.aella_mut().set(&name, &value)?;
                    }
                }
            }
            sqlparser::ast::Set::MultipleAssignments { assignments } => {
                for variable in assignments {
                    let (name, mut global, mut session, user) = get_var_setting_key(variable.name);
                    global = global | (variable.scope == Some(ContextModifier::Global));
                    session = session | (variable.scope == Some(ContextModifier::Session));

                    let value =
                        get_var_setting_value(self.session_vars, self.user_vars, variable.value)?;
                    log::debug!("value: {:?}", value);
                    if session {
                        self.session_vars.set(&name, &value)?;
                    } else if user {
                        self.user_vars.insert(name.clone(), value);
                    } else if global {
                        let mut var = GLOBAL_SYSVARS.write();
                        var.aella_mut().set(&name, &value)?;
                    }
                }
            }
            sqlparser::ast::Set::SetNames {
                charset_name,
                collation_name: _,
            } => {
                self.session_vars.set("charset", &charset_name.value)?;
            }
            _ => return Err(unsupported_syntax_err()),
        }

        Ok(Feedback::Ok(ok_packet_raw(self.client_capabilities, false)))
    }

    pub fn show(
        &mut self,
        filter: Option<ShowStatementFilter>,
        global: bool,
        session: bool,
    ) -> Result<Feedback> {
        match filter {
            Some(f) => match f {
                sqlparser::ast::ShowStatementFilter::Like(k) => {
                    log::debug!("show::v: {}", k);
                    let mut tab = FeedbackTable::new();

                    let value = if session || (!global && !session) {
                        get_session_var(&mut self.session_vars, &k)?
                    } else if global {
                        get_global_var(&k)?
                    } else {
                        return Err(unsupported_syntax_err());
                    };

                    tab.rotate_row();
                    tab.add_row_cell("Variable_name", Some(k));
                    tab.add_row_cell("Value", Some(value));

                    Ok(Feedback::Table(tab))
                }
                _ => Err(unsupported_syntax_err()),
            },
            _ => {
                // 返回所有参数
                let vars = if session || (!global && !session) {
                    get_session_vars(self.session_vars)?
                } else if global {
                    get_global_vars()?
                } else {
                    return Err(unsupported_syntax_err());
                };

                // 排序
                let mut tab = FeedbackTable::new();
                for (k, v) in map_sort(vars) {
                    tab.rotate_row();
                    tab.add_row_cell("Variable_name", Some(k));
                    tab.add_row_cell("Value", Some(v));
                }

                Ok(Feedback::Table(tab))
            }
        }
    }
}

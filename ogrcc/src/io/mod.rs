use std::env;

use chrono::{Local, NaiveDateTime, TimeZone, Utc};
use chrono_tz::Tz;

pub mod index;

pub mod reader;
pub mod writer;

// OGR接口返回时间格式
pub const DATE_TIME_FORMAT: &str = "%a %b %d %H:%M:%S %Y";

// binlog文件头
pub const BINLOG_HEADER_VALUE: [u8; 4] = [0xfe, b'b', b'i', b'n'];

// 时间转换为时间戳
pub(crate) fn str_to_timestamp(s: &str) -> i64 {
    let tz_str = env::var("TZ").unwrap_or_else(|_| "UTC".to_string());

    let tz: Tz = tz_str.parse().unwrap_or_else(|_| {
        log::error!("WARN: TZ env `{}` parse failed, fallback to UTC", tz_str);
        chrono_tz::UTC
    });

    match NaiveDateTime::parse_from_str(s, DATE_TIME_FORMAT) {
        Ok(ndt) => ndt.and_local_timezone(tz).unwrap().timestamp(),
        Err(e) => {
            log::error!("datetime `{}` parse failed: {}, force set to zero", s, e);
            0
        }
    }
}

// 时间转换为时间戳
pub(crate) fn timestamp_to_date_str(ts: i64) -> String {
    match Utc.timestamp_opt(ts, 0).single() {
        Some(dt_utc) => dt_utc.format("%Y-%m-%d %H:%M:%S").to_string(),
        None => String::from("0000-00-00 00:00:00")
    }
}

pub(crate) fn u8_slice_to_i8_array(slice: &[u8]) -> [::std::os::raw::c_char; 4096] {
    let mut arr = [0; 4096];
    let copy_len = slice.len().min(4096);
    for (i, &byte) in slice.iter().take(copy_len).enumerate() {
        arr[i] = byte as ::std::os::raw::c_char;
    }
    arr
}

//
// 转真实的文件名
pub fn to_real_filename(channel_name: &str, file: &str) -> String {
    let file = if !channel_name.is_empty() {
        // 去channel_name
        match file.split_once("_") {
            Some((_chan, filename)) => filename,
            _ => file,
        }
    } else {
        file
    };

    // 去server_id
    let filename = match file.split_once("_") {
        Some((_server_id, filename)) => filename,
        _ => file,
    };
    // 去后缀，时间
    filename
        .trim_end_matches(char::is_numeric)
        .trim_end_matches("_")
        .to_string()
}
// Rename filename to a new name
// Format: {server_id}_{filename}
pub fn to_new_filename(
    channel_name: &String,
    server_id: usize,
    filename: &str,
    rand_filename: bool,
) -> String {
    let name = if !channel_name.is_empty() {
        format!("{}_{}_{}", channel_name, server_id, filename)
    } else {
        format!("{}_{}", server_id, filename)
    };

    if rand_filename {
        format!("{}_{}", name, Local::now().format("%H%M%S%6f").to_string())
    } else {
        name
    }
}

pub fn to_new_index_filename(channel_name: &String, filename: &str) -> String {
    if !channel_name.is_empty() {
        format!("{}_{}", channel_name, filename,)
    } else {
        format!("{}", filename,)
    }
}

// The Recorder
pub trait EventWriter {
    // Rotate binlog file
    // 1, New binlog file and write file header
    // 2, Add binlog file name to index file
    fn rotate(
        &mut self,
        source_server_id: usize,
        filename: &str,
    ) -> impl std::future::Future<Output = std::io::Result<()>> + Send;

    // Write all data
    fn write_all(
        &mut self,
        src: &[u8],
    ) -> impl std::future::Future<Output = std::io::Result<()>> + Send;

    fn flush(&mut self) -> impl std::future::Future<Output = std::io::Result<()>> + Send;
}

// Read the binlog file
pub trait EventReader {
    // Scan the GTID which binlog file
    // Only previous binlog file
    fn previous_file(
        &mut self,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<String>, anyhow::Error>> + Send;

    fn next_file(
        &mut self,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<String>, anyhow::Error>> + Send;

    fn find_file(
        &mut self,
        find_filename: &str,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<String>, anyhow::Error>> + Send;

    fn last_file(
        &mut self,
    ) -> impl std::future::Future<Output = anyhow::Result<Option<String>, anyhow::Error>> + Send;
}

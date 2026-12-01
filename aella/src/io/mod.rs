use std::{io::{Result}, path::Path};

pub mod native;

pub const BINLOG_HEADER_VALUE: [u8; 4] = [0xfe, b'b', b'i', b'n'];


// Rename filename to a new name
// Format: {server_id}_{filename}
pub fn to_new_filename(channel_name: &String, server_id: usize, filename: &str) -> String {
    if !channel_name.is_empty()  {
        format!("{}_{}_{}", channel_name, server_id, filename)
    } else {
        format!("{}_{}", server_id, filename)
    }
}

// 获取实际的filename
// 格式是：{server_id}_{filename} => {filename}
pub fn to_real_filename(_channel: &str, file: &str) -> String {
    let file_name = Path::new(file)
        .file_name()
        .unwrap()
        .to_string_lossy()
        .to_string();

    match file_name.split_once("_") {
        Some((_server_id, new_filename)) => new_filename.to_owned(),
        None => file_name.to_owned(),
    }
}

// The Recorder
pub trait EventWriter {
    // Rotate binlog file
    // 1, New binlog file and write file header
    // 2, Add binlog file name to index file
    async fn rotate(&mut self, source_server_id: usize, filename: &str) -> Result<()>;

    // Write all data
    async fn write_all(&mut self, src: &[u8]) -> Result<()>;

    async fn flush(&mut self) -> Result<()>;
}

// Read the binlog file
pub trait EventReader {
    // Scan the GTID which binlog file
    // Only previous binlog file
    async fn previous_file(&mut self) -> Result<Option<String>>;

    async fn next_file(&mut self) -> Result<Option<String>>;

    async fn find_file(&mut self, find_filename: &str) -> anyhow::Result<Option<String>, anyhow::Error>;

    async fn last_file(&mut self) -> Result<Option<String>>;
}
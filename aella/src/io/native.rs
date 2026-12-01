use std::{
    collections::HashMap,
    io::{self, Result},
    path::Path,
    time::{Duration, SystemTime},
};

use anyhow::Context;
use sysinfo::Disks;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader, BufWriter},
};

use crate::io::{BINLOG_HEADER_VALUE, EventReader, EventWriter, to_new_filename, to_real_filename};

// Feed back disk mount point available space
pub fn disk_available_space(path: &Path) -> u64 {
    let disks = Disks::new_with_refreshed_list();
    let mut available_space = 0;
    let mut mount_point = None;
    for disk in disks.list() {
        // Comparing mount point length when mount point prefix is same.
        if path.starts_with(disk.mount_point()) {
            // Long abs path => short abs path
            match mount_point {
                Some(mp) => {
                    if disk.mount_point().starts_with(mp) {
                        mount_point = Some(disk.mount_point());
                        available_space = disk.available_space();
                    }
                }
                None => {
                    mount_point = Some(disk.mount_point());
                    available_space = disk.available_space();
                }
            }
        }
    }

    available_space
}

#[allow(unused)]
// The Special Variables
pub fn extend_variables() -> HashMap<String, String> {
    let mut vars = HashMap::new();
    // Default No Cover file
    vars.insert("log_recovery".to_owned(), "0".to_owned());
    // Default `true`
    vars.insert("binlog_expire_logs_auto_purge".to_owned(), "1".to_owned());
    // Default `2592000`
    vars.insert(
        "binlog_expire_logs_seconds".to_owned(),
        "2592000".to_owned(),
    );
    // Default `512K`
    vars.insert("binlog_file_cache_size".to_owned(), "524288".to_owned());
    //
    vars.insert(
        "available_space_threshold".to_owned(),
        "with_binlog_size".to_owned(),
    );
    vars
}

#[derive(Debug)]
pub struct Writer {
    inner: BufWriter<File>,
}

impl Writer {
    pub fn new(file: tokio::fs::File, binlog_file_cache_size: usize) -> Self {
        Self {
            inner: BufWriter::with_capacity(
                if binlog_file_cache_size < 8192 {
                    8192
                } else {
                    binlog_file_cache_size
                },
                file,
            ),
        }
    }

    // Write all data
    pub async fn write_all(&mut self, src: &[u8]) -> Result<()> {
        self.inner.write_all(src).await
    }

    pub async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }
}

// Binary log index
// 1, Write index file `mysql-bin.index`
// 2, Rotate binlog file and get Binlog File Descriptor
// 3, Flush `mysql-bin.index` in memory cache.
#[derive(Debug)]
pub struct NativeEventWriter {
    index_file: String,
    channel_name: String,

    // ---- Variables ----
    log_recovery: bool,
    binlog_expire_logs_auto_purge: bool,
    binlog_expire_logs_seconds: u64,
    binlog_file_cache_size: usize,
    // ---- Variables ----

    // Free space threshold
    free_space_threshold: u64,

    // Binlog File
    writer: Option<Writer>,
    file_size: u64,
}

impl NativeEventWriter {
    //
    pub async fn new(
        index_file: &str,
        channel_name: String,
        log_recovery: bool,
        binlog_expire_logs_auto_purge: bool,
        binlog_expire_logs_seconds: u64,
        binlog_file_cache_size: usize,
        free_space_threshold: u64,
    ) -> Self {

        Self {
            index_file: index_file.to_owned(),
            channel_name,
            log_recovery,
            binlog_expire_logs_auto_purge,
            binlog_expire_logs_seconds,
            binlog_file_cache_size,
            free_space_threshold,
            writer: None, // New writer with fake file path.
            file_size: 0,
            /*plugin,*/
        }
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    // pub fn writer_mut(&mut self) -> &mut Writer {
    //     match &mut self.writer {
    //         Some(writer) => writer,
    //         None => panic!("Binary log file writer is None"),
    //     }
    // }

    pub fn writer_mut(&mut self) -> &mut Option<Writer> {
        &mut self.writer
    }

}

impl EventWriter for NativeEventWriter {
    // Rotate binlog file
    // 1, New binlog file and write file header
    // 2, Add binlog file name to index file
    async fn rotate(&mut self, source_server_id: usize, filename: &str) -> Result<()> {
        
        //
        let new_filename = to_new_filename(&self.channel_name, source_server_id, filename);
        //
        // The new binlog file is same parent with binary log index file
        //
        let binglog_file_path = Path::new(&self.index_file).with_file_name(new_filename);

        if self.free_space_threshold > 0 {
            loop {
                let available_space = disk_available_space(&binglog_file_path);
                if available_space >= self.free_space_threshold {
                    break;
                }
                log::warn!(
                    "The available space of the mount point is less than {}, current available space {}. Rotate file is blocking...",
                    self.free_space_threshold,
                    available_space
                );
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        }

        let is_exists_binlog_file = binglog_file_path.exists();
        let mut binlog_file = tokio::fs::OpenOptions::new()
            .create(!is_exists_binlog_file)
            .truncate(is_exists_binlog_file && self.log_recovery)
            .append(!self.log_recovery)
            // .read(true)
            .write(true)
            .open(&binglog_file_path)
            .await?;

        // New file
        if !is_exists_binlog_file || self.log_recovery {
            binlog_file.write_all(&BINLOG_HEADER_VALUE).await?;
            binlog_file.flush().await?;

            let index_file_path = Path::new(&self.index_file);

            let mut index_file = tokio::fs::OpenOptions::new()
                .create(!index_file_path.exists())
                .write(!index_file_path.exists())
                .read(true)
                .append(!is_exists_binlog_file)
                .open(&self.index_file)
                .await?;

            if !is_exists_binlog_file {
                // Binlog file is expired?
                if self.binlog_expire_logs_auto_purge {
                    // let mut reader = BufReader::new(index_file);

                    let mut dst = String::new();
                    index_file.read_to_string(&mut dst).await?;

                    // Not expired files.
                    // Values or flush new index file.
                    let mut reserved_filenames = Vec::new();
                    let mut removed = false;

                    for filename in dst.lines() {
                        let path = Path::new(filename);
                        if !path.exists() {
                            continue;
                        }

                        // created time
                        let meta = path.metadata()?;
                        let file_time = meta.modified().or_else(|_| meta.created())?;
                        let current_time = SystemTime::now();
                        let duration = match current_time.duration_since(file_time) {
                            Ok(d) => d,
                            Err(e) => {
                                //
                                log::error!(
                                    "System time duration since binary log file time error, {}",
                                    e
                                );
                                continue;
                            }
                        };
                        if duration.as_secs() <= self.binlog_expire_logs_seconds {
                            reserved_filenames.push(filename.to_owned());
                            continue;
                        }

                        // remove file
                        match tokio::fs::remove_file(path).await {
                            Ok(_) => {
                                removed = true;
                                log::info!(
                                    "Removed binlog file {}, binlog_expire_logs_seconds={} exceed",
                                    filename,
                                    self.binlog_expire_logs_seconds
                                );
                            }
                            Err(e) => {
                                log::error!("Binary log file {} remove failed, {}", filename, e);
                            }
                        }
                    }

                    // println!(
                    //     "removed: {}, reserved_filenames: {:?}",
                    //     removed, reserved_filenames
                    // );
                    if removed {
                        index_file.set_len(0).await?;
                        index_file
                            .write_all(reserved_filenames.join("\n").as_bytes())
                            .await?;
                        if !reserved_filenames.is_empty() {
                            index_file.write(b"\n").await?;
                        }
                    }
                }

                // Write filename into index file
                index_file
                    .write_all(format!("{}\n", binglog_file_path.display()).as_bytes())
                    .await?;
                index_file.flush().await?;
            }
        }
        self.file_size = binlog_file.metadata().await?.len();
        self.writer = Some(Writer::new(binlog_file, self.binlog_file_cache_size));

        Ok(())
    }

    // Write all data
    async fn write_all(&mut self, src: &[u8]) -> Result<()> {

        if let Some(writer) = &mut self.writer {
            writer.write_all(src).await
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }

    async fn flush(&mut self) -> Result<()> {
        
        if let Some(writer) = &mut self.writer {
            writer.flush().await
        } else {
            Err(io::ErrorKind::NotFound.into())
        }
    }
}

#[derive(Debug)]
pub struct Reader {
    inner: BufReader<File>,
}

impl Reader {
    pub fn new(file: tokio::fs::File, binlog_file_cache_size: Option<usize>) -> Self {
        Self {
            inner: BufReader::with_capacity(binlog_file_cache_size.unwrap_or(8192), file),
        }
    }

    // Exact data to buffer
    pub async fn read_exact<'a>(&'a mut self, buf: &'a mut [u8]) -> Result<usize> {
        self.inner.read_exact(buf).await
    }

    pub async fn seek(&mut self, pos: std::io::SeekFrom) -> Result<u64> {
        self.inner.seek(pos).await
    }
}

#[derive(Debug)]
pub struct NativeEventReader {
    index_file: String,
    _channel_name: Option<String>,

    binlog_file_cache_size: Option<usize>,

    // Default last filename
    current_filename: Option<String>,

    // Binlog File
    reader: Option<Reader>,
    file_size: u64,

    // If index file add filename and remove old filename, then file count less than old.
    // If index file add filename and remove old filename, then file count equals old.
    // Check last filename and newest last filename, if file names is same, NoChange, otherwise Changed
    last_binlog_filename: Option<String>,
}

impl NativeEventReader {
    // New
    pub async fn new(
        index_file: &str,
        _channel_name: Option<String>,
        current_filename: Option<String>,
        binlog_file_cache_size: Option<usize>,
    ) -> Self {
        Self {
            index_file: index_file.to_owned(),
            _channel_name,
            current_filename,
            binlog_file_cache_size,
            file_size: 0,
            last_binlog_filename: None,
            reader: None,
        }
    }

    // Read binary log index file to memory
    async fn read_index(&self) -> Result<String> {
        let index_file_path = Path::new(&self.index_file);
        if !index_file_path.exists() {
            return Ok(String::new());
        }
        let mut index_file = tokio::fs::OpenOptions::new()
            .read(true)
            .open(index_file_path)
            .await?;
        let mut dst = String::new();
        index_file.read_to_string(&mut dst).await?;
        Ok(dst)
    }

    pub async fn list_files(&self) -> Result<Vec<String>> {
        let contents = self.read_index().await?;
        Ok(contents.lines().map(|line| line.to_string()).collect())
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn reader_mut(&mut self) -> &mut Reader {
        match &mut self.reader {
            Some(reader) => reader,
            None => panic!("Binary log file reader is None"),
        }
    }

    pub async fn changed(&mut self) -> Result<Option<String>> {
        let contents = self.read_index().await?;
        let new_last_filename = contents.lines().last().map(|s| s.to_string());

        if new_last_filename != self.last_binlog_filename {
            return Ok(new_last_filename);
        }
        self.last_binlog_filename = new_last_filename;

        Ok(None)
    }
}

impl EventReader for NativeEventReader {
    //
    // Previous binary log filename and relative current binlog filename
    // eg:
    // current_filename=<PATH>/mysql-bin.000010
    // index:
    //   <PATH>/mysql-bin.000009
    //   <PATH>/mysql-bin.000010
    //   <PATH>/mysql-bin.000011
    //   <PATH>/mysql-bin.000012
    // Expect previous => <PATH>/mysql-bin.000009
    //
    async fn previous_file(&mut self) -> Result<Option<String>> {
        let dst = self.read_index().await?;

        let lines = dst.lines();

        let current_filename = self
            .current_filename
            .clone()
            .unwrap_or(lines.clone().last().unwrap_or_default().to_string());
        let mut previous_line = String::new();
        for line in lines {
            let filename = line.trim_end_matches("\n");
            if !previous_line.is_empty() && filename == current_filename {
                let file = match File::open(&previous_line).await {
                    Ok(file) => file,
                    Err(e) => return Err(e),
                };
                self.file_size = file.metadata().await?.len();
                self.reader = Some(Reader::new(file, self.binlog_file_cache_size));
                self.current_filename = Some(previous_line);
            }
            previous_line = line.to_owned();
        }

        Ok(if previous_line.is_empty() {
            None
        } else {
            Some(previous_line)
        })
    }

    //
    // Next binary log filename and relative current binlog filename
    // eg:
    // current_filename=<PATH>/mysql-bin.000010
    // index:
    //   <PATH>/mysql-bin.000009
    //   <PATH>/mysql-bin.000010
    //   <PATH>/mysql-bin.000011
    //   <PATH>/mysql-bin.000012
    // Expect next => <PATH>/mysql-bin.000011
    //
    async fn next_file(&mut self) -> Result<Option<String>> {
        let mut next = None;
        match self.current_filename.clone() {
            Some(current_filename) => {
                let dst = self.read_index().await?;
                let mut exists = false;
                for line in dst.lines() {
                    let filename = line.trim_end_matches("\n");
                    if exists {
                        let file = match File::open(&filename).await {
                            Ok(file) => file,
                            Err(e) => return Err(e),
                        };
                        self.file_size = file.metadata().await?.len();
                        self.reader = Some(Reader::new(file, self.binlog_file_cache_size));
                        self.current_filename = Some(filename.to_string());
                        next = Some(filename.to_string());
                        break;
                    }
                    if filename == current_filename {
                        exists = true;
                    }
                }
            }
            None => {}
        }
        Ok(next)
    }

    async fn last_file(&mut self) -> Result<Option<String>> {
        let contents = self.read_index().await?;
        self.current_filename = contents.lines().last().map(|s| s.to_string());
        Ok(self.current_filename.clone())
    }

    //
    // Find current binary log filename in index file
    // 1.eg:
    // current_filename=<PATH>/mysql-bin.000010
    // index:
    //   <PATH>/mysql-bin.000009
    //   <PATH>/mysql-bin.000010
    //   <PATH>/mysql-bin.000011
    //   <PATH>/mysql-bin.000012
    // ret: Some(<PATH>/mysql-bin.000010)
    //
    // 2.eg:
    // current_filename=<PATH>/mysql-bin.000001
    // index:
    //   <PATH>/mysql-bin.000009
    //   <PATH>/mysql-bin.000010
    //   <PATH>/mysql-bin.000011
    //   <PATH>/mysql-bin.000012
    // ret: None
    //
    async fn find_file(
        &mut self,
        find_filename: &str,
    ) -> anyhow::Result<Option<String>, anyhow::Error> {
        let dst = self.read_index().await?;
        for line in dst.lines() {
            let filename = line.trim_end_matches("\n");
            if to_real_filename("", filename) == find_filename
                && filename != self.current_filename.clone().unwrap_or_default()
            {
                let file = match File::open(&filename).await.context("io::native::find_file") {
                    Ok(file) => file,
                    Err(e) => return Err(e),
                };
                self.file_size = file.metadata().await?.len();
                self.reader = Some(Reader::new(file, self.binlog_file_cache_size));
                self.current_filename = Some(filename.to_string());
                break;
            }
        }

        Ok(self.current_filename.clone())
    }
}


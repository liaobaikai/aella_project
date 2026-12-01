use std::io;

use chrono::{Datelike, Local};

use crate::{
    grapi::{core::HWoGRecorderFileMode, handle::HWoGRecorderAsync},
    io::{timestamp_to_date_str, to_real_filename},
};

/*
Index文件管理，按月拆分文件
aella.index
-- aella.index_25
 -- aella.index_2512
  -- mysql-bin.000001_145622983
  -- mysql-bin.000001_145623666
-- aella.index_26
 -- aella.index_2601
  -- mysql-bin.000002_145622983
  -- mysql-bin.000002_145623666
  -- mysql-bin.000003_145623666
  -- mysql-bin.000004_145623666
*/
#[derive(Debug, Clone)]
pub struct IndexManager {
    // No suffix
    root_index_file: String,
    // `Year` suffix
    part_index_file: String,
    // `YearMonth` suffix
    subpart_index_file: String,

    channel_name: String,
    ogr: HWoGRecorderAsync,

    //
    pub(crate) buf: Vec<String>,
}

impl IndexManager {
    pub fn new(index_file: &str, channel_name: &str, ogr: HWoGRecorderAsync) -> Self {
        let now = Local::now();
        Self {
            root_index_file: index_file.to_owned(),
            part_index_file: format!("{}_{}", index_file, now.year()),
            subpart_index_file: format!("{}_{}{}", index_file, now.year(), now.month()),
            ogr,
            channel_name: channel_name.to_owned(),
            buf: Vec::with_capacity(128),
        }
    }

    pub fn ogr_async_mut(&mut self) -> &mut HWoGRecorderAsync {
        &mut self.ogr
    }

    pub fn buf_mut(&mut self) -> &mut Vec<String> {
        &mut self.buf
    }

    // 最顶层的index文件
    async fn write_root_index(&self) -> Result<(u64, u64), anyhow::Error> {
        let new_filename = format!("{}\n", self.part_index_file);
        let mut file = self.ogr.open(&self.root_index_file, false).await?;
        file.write(new_filename.as_bytes(), false).await
    }

    // 中层的index文件
    async fn write_part_index(&self) -> Result<(), anyhow::Error> {
        //
        let new_filename = format!("{}\n", self.subpart_index_file);
        let mut file = self.ogr.open(&self.part_index_file, false).await?;
        match file.write(new_filename.as_bytes(), false).await {
            Ok((bytes, filesize)) => {
                if bytes == new_filename.len() as u64 {
                    // 写入成功
                    if filesize == 0 {
                        // 打开文件的时候，文件的大小
                        self.write_root_index().await?;
                    }
                } else {
                    // 写入失败
                    log::error!(
                        "ogr write write_part_index error: expected {} bytes, actual: {} bytes",
                        new_filename.len(),
                        bytes
                    );
                }
            }
            Err(e) => {
                log::error!("ogr write write_part_index write failed: {}", e);
                return Err(e);
            }
        }
        Ok(())
    }

    // 直接写入数据
    pub async fn write(&self, filename: &str) -> Result<(), anyhow::Error> {
        log::debug!("enter index write");

        let data = format!("{}\n", filename);
        let mut file = self.ogr.open(&self.subpart_index_file, false).await?;
        match file.write(data.as_bytes(), false).await {
            Ok((bytes, filesize)) => {
                if bytes == data.len() as u64 {
                    // 写入成功
                    if filesize == 0 {
                        // 打开文件的时候，文件的大小
                        self.write_part_index().await?;
                    }
                } else {
                    // 写入失败
                    log::error!(
                        "ogr write subpart_index_file error: expected {} bytes, actual: {} bytes",
                        data.len(),
                        bytes
                    );
                }
            }
            Err(e) => {
                log::error!("ogr write subpart_index_file write failed: {}", e);
                return Err(e);
            }
        }

        log::debug!("leave index write");
        Ok(())
    }

    // 读取index文件
    // 记录内容如下：
    // aella.index
    //   `aella.index_25`
    //   `aella.index_26`
    async fn read_root_index(&self) -> Result<Vec<String>, anyhow::Error> {
        let mut file = self.ogr.open(&self.root_index_file, true).await?;
        let root_index_contents = file.read_to_string().await?;
        let list = root_index_contents
            .lines()
            .map(|s| s.to_string())
            .collect::<Vec<String>>();
        log::trace!("index::read_root_index::list:: {:?}", list);
        Ok(list)
    }

    // 读取index分区文件
    // 记录内容如下：
    // aella.index_2026
    //   `aella.index_2511`
    //   `aella.index_2512`
    //   `aella.index_2601`
    //   `aella.index_2602`
    async fn read_part_index(&self) -> Result<Vec<String>, anyhow::Error> {
        let mut list = Vec::new();
        for line in self.read_root_index().await?.iter() {
            let mut file = self.ogr.open(line, true).await?;
            let contents = file.read_to_string().await?;
            list.append(
                &mut contents
                    .lines()
                    .map(|s| s.to_string())
                    .collect::<Vec<String>>(),
            );
        }
        log::trace!("index::read_part_index::list:: {:?}", list);
        Ok(list)
    }

    // 读取index子分区文件
    // 记录内容如下：
    // `mysql-bin.000001_145622983`
    // `mysql-bin.000001_145622984`
    // `mysql-bin.000001_145622985`
    // `mysql-bin.000001_145622986`
    // `mysql-bin.000001_145622987`
    // 只返回存在的文件名
    pub async fn read(&mut self) -> Result<Vec<String>, anyhow::Error> {
        // 记录的所有文件名
        let mut contents = String::new();
        let mut list = self.read_part_index().await?;
        // 从后往前读
        list.reverse();
        log::trace!("index::read::list:: {:?}", list);

        for line in list.iter() {
            log::trace!("line:: {:?}", line);
            let mut file = self.ogr.open(line, true).await?;
            let subpart_index_contents = file.read_to_string().await?;
            log::trace!(
                "line: {}, subpart_index_contents:: {:?}",
                line,
                subpart_index_contents
            );
            contents.insert_str(0, &subpart_index_contents);
            match subpart_index_contents.split_once("\n") {
                Some((first_filename, _)) => {
                    // 检查第一个文件是否存在，如果存在的话，继续往前查找
                    if !self.ogr.exists(first_filename).await? {
                        // 文件不存在就退出。
                        log::trace!("first_filename: {:?} is not exists, break", first_filename);
                        break;
                    }
                    // 继续查找上一个文件
                }
                _ => {}
            }
        }

        log::trace!("index::read::contents:: {:?}", contents);

        let mut filenames = Vec::with_capacity(64);
        let mut file_name = None;
        for line in contents.lines() {
            // 真实名称相同时，后面的文件名会冲掉前面的文件名
            // 不考虑跨文件名的情况：即：00001->00002->00001
            let real_filename = to_real_filename(&self.channel_name, line);
            let value = Some(real_filename);
            if file_name != value {
                filenames.push(line.to_owned());
                file_name = value;
            } else {
                // 相同的话，就替换最后一个
                let last_index = filenames.len() - 1;
                if let Some(item) = filenames.get_mut(last_index) {
                    item.clear();
                    item.push_str(line);
                }
            }
        }

        log::trace!("index::read::filenames:: {:?}", filenames);

        self.buf.clear();
        self.buf.extend_from_slice(&filenames);

        Ok(filenames)
    }

    // 不过滤重复的文件
    pub async fn read_all(&self) -> Result<String, anyhow::Error> {
        // 记录的所有文件名
        let mut contents = String::new();
        let mut list = self.read_part_index().await?;
        // 从后往前读
        list.reverse();
        log::trace!("index::read_all::list:: {:?}", list);

        for line in list.iter() {
            let mut file = self.ogr.open(line, true).await?;
            let subpart_index_contents = file.read_to_string().await?;
            contents.push_str(&subpart_index_contents);
            // let (first_filename, _) = ;
            match subpart_index_contents.split_once("\n") {
                Some((first_filename, _)) => {
                    // 检查第一个文件是否存在，如果存在的话，继续往前查找
                    if !self.ogr.exists(first_filename).await? {
                        // 文件不存在就退出。
                        break;
                    }
                    // 继续查找上一个文件
                }
                _ => {}
            }
        }

        log::trace!("index::read_all::contents:: {:?}", contents);

        Ok(contents)
    }

    //
    // 文件名列表
    // 只显示未删除的文件
    //
    // +---------------+-----------+-----------+
    // | Log_name      Source_log_name| File_size |    Locked |  Expired |
    // +---------------+-----------+-----------+
    // | binlog.000015 |    724935 |       Yes |
    // | binlog.000016 |    733481 |       Yes |
    // +---------------+-----------+-----------+
    pub async fn show_binary_logs(
        &self,
        channel_name: Option<String>,
    ) -> Result<Vec<Vec<String>>, anyhow::Error> {
        let mut rows = Vec::new();
        let channel_name = channel_name.unwrap_or_default();
        for line in self.read_all().await?.lines() {
            let metadata = match self.ogr.metadata(line).await {
                Ok(meta) => meta,
                Err(e) => match e.downcast_ref::<io::Error>() {
                    Some(v) if v.kind() == io::ErrorKind::NotFound => {
                        // 文件不存在，则直接过滤文件
                        continue;
                    }
                    _ => {
                        log::error!("File metadata failed: {}", e);
                        continue;
                    }
                },
            };

            rows.push(vec![
                line.to_owned(),
                to_real_filename(&channel_name, line),
                metadata.filesize.to_string(),
                if metadata.mode == HWoGRecorderFileMode::Locked {
                    String::from("Yes")
                } else {
                    String::from("No")
                },
                timestamp_to_date_str(metadata.expired_time),
            ]);
        }

        Ok(rows)
    }

    //
    // 文件名列表
    // 删除文件
    // 支持两种格式：
    //   purge binary logs to `mysql-bin.000001`
    //   purge binary logs before `yyyy-mm-dd hh24:mi:ss`
    // Ret: [ file1, file2, file... ]
    pub async fn purge_binary_logs(
        &self,
        to: bool,
        before: bool,
        value: &str,
        channel_name: Option<String>,
    ) -> Result<(bool, usize), anyhow::Error> {
        let mut remove_count = 0;
        let channel_name = channel_name.unwrap_or_default();
        let now = Local::now().timestamp();
        let mut is_match_value = false;
        for line in self.read_all().await?.lines() {
            let metadata = match self.ogr.metadata(line).await {
                Ok(meta) => meta,
                Err(e) => match e.downcast_ref::<io::Error>() {
                    Some(v) if v.kind() == io::ErrorKind::NotFound => {
                        // 文件不存在，则直接过滤文件
                        continue;
                    }
                    _ => {
                        log::error!("File metadata failed: {}", e);
                        continue;
                    }
                },
            };

            if to {
                //
                let real_name = to_real_filename(&channel_name, line);
                if log::log_enabled!(log::Level::Trace) {
                    log::trace!("line: {:?}, real_name: {:?}", line, real_name);
                }

                is_match_value = real_name == value;
                if is_match_value {
                    break;
                }
            } else if before {
                // 过期文件才能删，
                if log::log_enabled!(log::Level::Trace) {
                    log::trace!("line: {:?}, metadata.expired_time: {:?}, now: {}", line, metadata.expired_time, now);
                }

                is_match_value = metadata.expired_time >= now;
                if is_match_value {
                    break;
                }
            }

            remove_count += match self.ogr.remove(line).await {
                Ok(removed) => {
                    if log::log_enabled!(log::Level::Trace) {
                        log::trace!("Removed binary log file {}, removed: {}", line, removed);
                    }
                    if removed { 1 } else { 0 }
                }
                Err(e) => {
                    log::error!("Remove file {} failed, {}", line, e);
                    0
                }
            };
        }
        if log::log_enabled!(log::Level::Trace) {
            log::trace!("level purge_binary_logs, remove_count: {}", remove_count);
        }
        
        Ok((is_match_value, remove_count))
    }
}

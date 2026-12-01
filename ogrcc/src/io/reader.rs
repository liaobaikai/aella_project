use anyhow::Context;

use crate::{
    grapi::handle::{HWoGRecorderAsync, HWoGRecorderAsyncFile},
    io::{EventReader, index::IndexManager, to_real_filename},
};

#[derive(Debug, Clone)]
pub struct HWoGREventReader {
    channel_name: String,

    _connect_retry: usize,
    _error_retry: usize,
    _retry_count: usize,

    // 旧文件不会继续写，新建一个文件写
    // 也就是整个文件会重新从源端读取并覆盖文件。
    // 默认为false，即会在原有的文件上继续写。
    _log_recovery: bool,

    file_size: u64,

    // 严格模式：
    // 启用后，只有上锁的文件，才会记录到aella.index文件中
    // 另外会将所有文件名写入到`aella_history.index_年月日`中
    // 一般来说，aella.index和`aella_history.index_年月日`相差最新的一个文件
    _strict_mode: bool,

    // 主要用于读index文件
    index_manager: IndexManager,

    // Default last filename
    pub(crate) current_filename: Option<String>,

    // If index file add filename and remove old filename, then file count less than old.
    // If index file add filename and remove old filename, then file count equals old.
    // Check last filename and newest last filename, if file names is same, NoChange, otherwise Changed
    last_binlog_filename: Option<String>,

    inner_async_file: Option<HWoGRecorderAsyncFile>,
}

impl HWoGREventReader {
    pub async fn new(
        ogr_log_path: &str,
        ogr_addr: &str,
        dir: &str,
        index_file: &str,
        channel_name: &str,
        flags: &str,
        _log_recovery: bool,
        _strict_mode: bool,
        _connect_retry: usize,
        _error_retry: usize,
        _retry_count: usize,
    ) -> Result<Self, anyhow::Error> {
        let ogr =
            HWoGRecorderAsync::start(ogr_log_path.to_owned(), ogr_addr.to_owned(), dir.to_owned(), flags.to_owned())
                .await?;

        Ok(Self {
            channel_name: channel_name.to_owned(),
            _log_recovery,
            file_size: 0,
            _strict_mode,
            index_manager: IndexManager::new(index_file, channel_name, ogr),
            current_filename: None,
            last_binlog_filename: None,
            inner_async_file: None,
            _connect_retry,
            _error_retry,
            _retry_count,
        })
    }

    // pub fn vfs_mut(&mut self) -> &mut HWoGRecorderVFS {
    //     &mut self.vfs
    // }

    // pub fn vfs(&self) -> &HWoGRecorderVFS {
    //     &self.vfs
    // }

    pub fn channel_name(&self) -> &String {
        &self.channel_name
    }

    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    pub fn reader_mut(&mut self) -> &mut Option<HWoGRecorderAsyncFile> {
        &mut self.inner_async_file
    }

    pub fn index_manager(&mut self) -> &mut IndexManager {
        &mut self.index_manager
    }

    // 因跨角色，所以无法读取缓存的文件名，需要每次都从文件中查
    // 500毫秒读取一次，会很频繁，是否会有问题
    // 正式环境应该考虑3秒调用一次
    pub async fn changed(&mut self) -> anyhow::Result<Option<String>, anyhow::Error> {
        let binlog_file_list = self
            .index_manager
            .read()
            .await
            .context("index_manager::read")?;
        let new_last_filename = binlog_file_list.last().map(|s| s.to_string());

        // 转成真实名称再对比
        let new_last_real_filename = to_real_filename(
            &self.channel_name,
            &new_last_filename.clone().unwrap_or_default(),
        );
        let last_binlog_real_filename = to_real_filename(
            &self.channel_name,
            &self.last_binlog_filename.clone().unwrap_or_default(),
        );
        if new_last_real_filename != last_binlog_real_filename {
            return Ok(new_last_filename);
        }
        self.last_binlog_filename = new_last_filename;

        Ok(None)
    }
}

impl EventReader for HWoGREventReader {
    // find_filename=> mysql-bin.000001
    // 1，取最开始的哪个：如果文件是不完整的，那读到下一个文件的时候，就需要跳过一部分
    // |------- 000001(1) -------|----------- 000001(2) -----------|-------------- 000001(3) --------------|
    // 2，取最后一个：如果源库切换了，文件名还是原文件名的话，就可能会跳过部分数据
    // 源库高可用切换前日志目录
    // |------- 000001 -------|------- 000002 -------|
    // 源库高可用切换后日志目录
    // |------- 000001 -------|------- 000002 -------|------- 000001 -------|------- 000002 -------|
    //
    async fn find_file(
        &mut self,
        find_filename: &str,
    ) -> anyhow::Result<Option<String>, anyhow::Error> {
        // 读取index的文件列表
        let binlog_file_list = self
            .index_manager
            .read()
            .await
            .context("index_manager::read")?;
        // binlog_file_list:
        //  123456_mysql-bin.000001_164439540712
        //  123456_mysql-bin.000001_164440316339
        //  123457_mysql-bin.000001_164440316339 (new-master)
        // 查找文件
        let mut current_filename = None;
        for filename in binlog_file_list.iter() {
            let real_filename = to_real_filename(&self.channel_name, filename);
            if real_filename == *find_filename {
                current_filename = Some(filename.to_string());
                break;
            }
        }

        // 获取文件大小
        if let Some(binlog_filename) = &current_filename {
            let file = self
                .index_manager
                .ogr_async_mut()
                .open(binlog_filename, true)
                .await?;
            self.file_size = file.len();
            self.inner_async_file = Some(file);
        }

        self.current_filename = current_filename.clone();
        Ok(current_filename)
    }

    async fn last_file(&mut self) -> anyhow::Result<Option<String>, anyhow::Error> {
        let binlog_file_list = self
            .index_manager
            .read()
            .await
            .context("index_manager::read")?;
        self.current_filename = binlog_file_list.last().map(|s| s.to_string());

        if let Some(binlog_filename) = &self.current_filename {
            let file = self
                .index_manager
                .ogr_async_mut()
                .open(binlog_filename, true)
                .await?;
            self.file_size = file.len();
            self.inner_async_file = Some(file);
        }
        Ok(self.current_filename.clone())
    }

    // 先从内存中找，如果找不到，再打开文件，从文件中找
    async fn next_file(&mut self) -> anyhow::Result<Option<String>, anyhow::Error> {
        let mut next = None;
        if let Some(current_filename) = &self.current_filename {
            log::trace!("next_file::current_filename: {}", current_filename);
            // 查找应符合两个场景
            let mut is_match = false;
            let mut next_filename = None;
            // 从内存中找
            for filename in self.index_manager.buf_mut() {
                if is_match {
                    next_filename = Some(filename.to_string());
                    break;
                }
                // 匹配
                is_match = filename == current_filename;
            }

            // 从文件中找
            if next_filename.is_none() {
                is_match = false;
                log::debug!("read file...");
                let binlog_file_list = self
                    .index_manager
                    .read()
                    .await
                    .context("index_manager::read")?;

                for filename in binlog_file_list.iter() {
                    if is_match {
                        next_filename = Some(filename.to_string());
                        break;
                    }
                    // 匹配
                    is_match = filename == current_filename;
                }
            }

            if let Some(next_filename) = &next_filename {
                let file = self
                    .index_manager
                    .ogr_async_mut()
                    .open(next_filename, true)
                    .await?;
                self.file_size = file.len();
                self.inner_async_file = Some(file);
                self.current_filename = Some(next_filename.to_string());
                next = self.current_filename.clone();
            }
        }

        Ok(next)
    }

    async fn previous_file(&mut self) -> anyhow::Result<Option<String>, anyhow::Error> {
        let mut prev_filename = None;
        if let Some(current_filename) = &self.current_filename {
            for filename in self.index_manager.buf_mut() {
                // 匹配
                if filename == current_filename {
                    break;
                }
                prev_filename = Some(filename.to_string());
            }
        }
        if prev_filename.is_some() {
            self.current_filename = prev_filename.clone();
        }

        Ok(prev_filename)
    }
}

use std::{io, sync::Arc, time::Duration};

use tokio::sync::Mutex;

use crate::{
    grapi::handle::{HWoGRecorderAsync, HWoGRecorderAsyncFile},
    io::{BINLOG_HEADER_VALUE, EventWriter, index::IndexManager, to_new_filename},
};

#[derive(Debug)]
pub struct HWoGREventWriter {
    channel_name: String,

    // 旧文件不会继续写，新建一个文件写
    // 也就是整个文件会重新从源端读取并覆盖文件。
    // 默认为false，即会在原有的文件上继续写。
    log_recovery: bool,

    file_size: u64,

    // 严格模式：
    // 启用后，只有上锁的文件，才会记录到aella.index文件中
    // 另外会将所有文件名写入到`aella_history.index_年月日`中
    // 一般来说，aella.index和`aella_history.index_年月日`相差最新的一个文件
    strict_mode: bool,

    // 主要用于写index文件
    index_manager: IndexManager,

    // 当前打开的文件名
    current_filename: Option<String>,

    _connect_retry: usize,
    error_retry: usize,
    retry_count: usize,

    // 双缓冲区
    // ------------------------
    // 缓冲区
    inner_buf: Mutex<Vec<u8>>,
    // 备用缓冲区，供flush使用
    inner_alt_buf: Mutex<Option<Arc<Vec<u8>>>>,

    inner_async_file: Option<HWoGRecorderAsyncFile>,
}

unsafe impl Send for HWoGREventWriter {}
unsafe impl Sync for HWoGREventWriter {}

impl HWoGREventWriter {
    // 缓冲区大小，128KB
    const BUFFER_SIZE: usize = 128 * 1024;

    //
    pub async fn new(
        ogr_log_path: &str,
        ogr_addr: &str,
        dir: &str,
        index_file: &str,
        channel_name: &str,
        log_recovery: bool,
        strict_mode: bool,
        flags: &str,
        _connect_retry: usize,
        error_retry: usize,
        retry_count: usize,
    ) -> Result<Self, anyhow::Error> {
        let ogr =
            HWoGRecorderAsync::start(ogr_log_path.to_owned(), ogr_addr.to_owned(), dir.to_owned(), flags.to_owned())
                .await?;

        Ok(Self {
            channel_name: channel_name.to_owned(),
            log_recovery,
            file_size: 0,
            strict_mode,
            index_manager: IndexManager::new(index_file, channel_name, ogr),
            current_filename: None,
            inner_buf: Mutex::new(Vec::with_capacity(Self::BUFFER_SIZE)),
            inner_alt_buf: Mutex::new(None),
            inner_async_file: None,
            _connect_retry,
            error_retry,
            retry_count,
        })
    }

    // 重置OGR连接
    pub async fn reset_ogr(&mut self) -> Result<(), anyhow::Error> {
        // 释放资源，否则会导致句柄泄漏
        // {
        //     let _ = self.vfs_file.take();
        //     std::mem::drop(std::mem::replace(&mut self.vfs, HWoGRecorderVFS::new()));
        // }
        // self.vfs_file = None;
        // self.ogr = HWoGRecorder::new(&self.ogr_log_path, &self.ogr_addr).await?;
        // self.vfs = self.ogr.init_vfs(&self.dir).await?;

        // match self.vfs.open(true, true, &self.current_filename).await {
        //     Ok(vfs_file) => {
        //         self.vfs_file = Some(vfs_file);
        //     }
        //     Err(e) => {
        //         log::error!("vfs open failed: {}", e);
        //     }
        // }
        self.index_manager.ogr_async_mut().reset().await
    }

    // 心跳，报错与OGR连接
    pub async fn heartbeat(&mut self) -> Result<(), anyhow::Error> {
        self.index_manager.ogr_async_mut().heartbeat().await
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

    pub fn writer_mut(&mut self) -> &mut Option<HWoGRecorderAsyncFile> {
        &mut self.inner_async_file
    }

    // pub fn close(&mut self){
    //     if let Some(vfs_file) = &mut self.vfs_file {
    //         let _ = std::mem::drop(vfs_file);
    //     }
    // }
}

impl EventWriter for HWoGREventWriter {
    // 切换文件
    // 打开文件
    // 如符合条件，将文件名写入index文件中
    async fn rotate(&mut self, source_server_id: usize, filename: &str) -> io::Result<()> {
        log::debug!("enter writer rotate");

        // 前一个文件先上锁
        {
            if let Some(file) = &mut self.inner_async_file {
                if let Err(e) = file.close(true).await {
                    match e.downcast_ref::<io::Error>() {
                        // 在上锁前检查文件大小不一致，会抛出错误 WriteZero
                        Some(v) if v.kind() == io::ErrorKind::WriteZero => {
                            log::error!("file close failed: {}", e);
                            return Err(io::ErrorKind::WriteZero.into());
                        }
                        _ => {}
                    }
                    log::error!("file close failed: {}", e);
                    return Err(io::Error::new(io::ErrorKind::Other, e));
                }
                // 销毁
                let _ = self.inner_async_file.take();
            }
        }

        let new_filename = to_new_filename(
            &self.channel_name,
            source_server_id,
            filename,
            self.log_recovery,
        );
        log::debug!("rotate to file {}", new_filename);

        let mut file = match self
            .index_manager
            .ogr_async_mut()
            .open(&new_filename, false)
            .await
        {
            Ok(file) => file,
            Err(e) => {
                log::error!("ogr_wrapper open file failed: {}", e);
                return Err(io::Error::new(io::ErrorKind::Other, e));
            }
        };
        if let Err(e) = file.write(&BINLOG_HEADER_VALUE, true).await {
            log::error!("file_wrapper write failed: {}", e);
            match e.downcast_ref::<io::Error>() {
                Some(v) if v.kind() == io::ErrorKind::ConnectionAborted => {
                    log::error!("vfs_file write aborted: {}", e);
                    return Err(io::ErrorKind::ConnectionAborted.into());
                }
                _ => {}
            }
            return Err(io::Error::new(io::ErrorKind::Other, e));
        }

        // 只有非严格模式，才会先记录文件名
        // 严格模式：这个文件正常写完，上锁后才能写入index中。
        if !self.strict_mode {
            if let Err(e) = self.index_manager.write(&new_filename).await {
                log::error!("index write failed: {}", e);
                return Err(io::Error::new(io::ErrorKind::Other, e));
            }
        }

        //         // Pin文件（文件延期）
        //         // TODO
        //     }
        //     _ => {}
        // }

        log::debug!("leave writer rotate, {}", new_filename);
        self.current_filename = Some(new_filename);
        self.inner_async_file = Some(file);

        Ok(())
    }

    // 当超过缓冲区大小的时候，就往文件写，否则先缓存在缓冲区中。
    async fn write_all(&mut self, src: &[u8]) -> io::Result<()> {
        log::trace!("enter write_all");
        let buf_len = {
            let mut inner_buf_guard = self.inner_buf.lock().await;
            inner_buf_guard.extend_from_slice(src);
            inner_buf_guard.len()
        };

        if buf_len + src.len() >= Self::BUFFER_SIZE {
            // 预估大小，超过缓冲区就刷新:
            // 数据长度：Self::BUFFER_SIZE <= 缓冲区的大小 < Self::BUFFER_SIZE * 2
            self.flush().await
        } else {
            log::trace!("leave write_all");
            Ok(())
        }
    }

    // 刷新缓冲区的数据
    async fn flush(&mut self) -> io::Result<()> {
        log::trace!("enter flush");

        // 新文件需要写入
        let Some(file) = &mut self.inner_async_file else {
            return Ok(());
        };

        let mut inner_buf_guard = self.inner_buf.lock().await;
        let len = inner_buf_guard.len();
        if len == 0 {
            // 无数据，直接返回
            return Ok(());
        }

        let mut inner_alt_buf_guard = self.inner_alt_buf.lock().await;
        // 如果后台缓冲区已有数据，说明上一次 flush 未完成，直接返回错误
        if inner_alt_buf_guard.is_some() {
            log::warn!("previous flush not completed, skip current flush");
            return Err(io::ErrorKind::WouldBlock.into());
        }

        // 交换：前台缓冲区转移到后台，前台新建空缓冲区
        let buf = Arc::new(std::mem::take(&mut *inner_buf_guard));
        *inner_alt_buf_guard = Some(buf.clone());
        drop(inner_buf_guard); // 释放前台锁，写入任务可继续写新缓冲区
        drop(inner_alt_buf_guard);

        let src = &buf[..];

        let intv = Duration::from_secs(self.error_retry as u64);
        for _ in 0..=self.retry_count {
            match file.write(src, false).await {
                Ok((bytes, _filesize)) => {
                    if bytes == len as u64 {
                        break;
                    }
                    // 写入正确
                    log::error!(
                        "ogr_wrapper flush failed: expected {} bytes, actual: {} bytes",
                        len,
                        bytes
                    );
                }
                Err(e) => {
                    match e.downcast_ref::<io::Error>() {
                        Some(v) if v.kind() == io::ErrorKind::ConnectionAborted => {
                            log::error!("vfs_file write aborted: {}", e);
                            return Err(io::ErrorKind::ConnectionAborted.into());
                        }
                        _ => {}
                    }
                    log::error!("ogr_wrapper flush failed: {}", e);
                }
            }
            tokio::time::sleep(intv).await;
        }

        // 刷盘完成，清空后台标记
        let mut back_guard = self.inner_alt_buf.lock().await;
        *back_guard = None;

        log::trace!("leave flush");
        Ok(())
    }
}

impl Drop for HWoGREventWriter {
    fn drop(&mut self) {
        // 释放资源
        // let _ = self.vfs_file.take();
        // std::mem::drop(std::mem::replace(&mut self.vfs, HWoGRecorderVFS::new()));
        // std::mem::drop(std::mem::replace(&mut self.ogr, HWoGRecorder::new_dummy()));

        // log::debug!("leave writer drop");
    }
}

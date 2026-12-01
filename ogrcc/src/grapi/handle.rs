use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use anyhow::anyhow;
use tokio::sync::{
    mpsc::{self, Sender},
    oneshot::{self},
};

use crate::grapi::{
    DEFAULT_BUF_SIZE, HWoGRecorderBufReader, core::{HWoGRecorder, HWoGRecorderFile, HWoGRecorderMetadata}
};

pub enum Command {
    ////////////////////// ogr ////////////////////////////
    // 初始化
    Init {
        resp_tx: oneshot::Sender<Result<(), anyhow::Error>>,
    },

    // 心跳
    Heartbeat {
        resp_tx: oneshot::Sender<Result<(), anyhow::Error>>,
    },

    ////////////////////// file ////////////////////////////
    // 打开文件
    FileOpen {
        // 文件名
        name: Arc<str>,
        // 只读打开
        readonly: bool,
        resp_tx: oneshot::Sender<Result<HWoGRecorderMetadata, anyhow::Error>>,
    },
    FileMetadata {
        // 文件名
        name: Arc<str>,
        resp_tx: oneshot::Sender<Result<HWoGRecorderMetadata, anyhow::Error>>,
    },

    // 获取文件大小
    FileExists {
        // 文件名
        name: Arc<str>,
        resp_tx: oneshot::Sender<Result<bool, anyhow::Error>>,
    },

     // 删除文件
    FileRemove {
        // 文件名
        name: Arc<str>,
        resp_tx: oneshot::Sender<Result<bool, anyhow::Error>>,
    },

    // 返回write-io-wait
    FileClose {
        // 是否锁住文件
        locked: bool,
        // 文件名
        name: Arc<str>,
        resp_tx: oneshot::Sender<Result<u64, anyhow::Error>>,
    },

    // 获取IO_wait
    FileIoWait {
        // 文件名，通过文件名查找文件句柄，如果文件句柄为空，则通过open接口获取
        name: Arc<str>,
        read: bool,  // true 为 read， false 为write
        resp_tx: oneshot::Sender<u64>,
    },

    ////////////////////// file write ////////////////////////////
    // 如果文件没有打开，则需要打开文件
    // 写数据
    Write {
        // 文件名，通过文件名查找文件句柄，如果文件句柄为空，则通过open接口获取
        name: Arc<str>,
        // 待写入的数据
        data: Arc<[u8]>,
        // 是否truncate文件
        truncate: bool,
        resp_tx: oneshot::Sender<Result<(u64, u64), anyhow::Error>>,
    },

    ////////////////////// file read ////////////////////////////
    Read {
        // 文件名
        name: Arc<str>,
        // 缓冲区
        buf: Arc<Mutex<Vec<u8>>>,
        resp_tx: oneshot::Sender<Result<u64, anyhow::Error>>,
    },

    ReadExact {
        // 文件名
        name: Arc<str>,
        // 缓冲区
        buf: Arc<Mutex<Vec<u8>>>,
        resp_tx: oneshot::Sender<Result<u64, anyhow::Error>>,
    },

    ReadAll {
        // 文件名
        name: Arc<str>,
        // 缓冲区
        buf: Arc<Mutex<Vec<u8>>>,
        resp_tx: oneshot::Sender<Result<u64, anyhow::Error>>,
    },

    // 读取文件切换偏移量
    Seek {
        // 文件名
        name: Arc<str>,
        from: std::io::SeekFrom,
        resp_tx: oneshot::Sender<Result<i64, anyhow::Error>>,
    },
}

async fn ogrcli(log_home: String, addr: String, dir: String, flags: String) -> Sender<Command> {
    let (tx, mut rx) = mpsc::channel::<Command>(16);

    let handle = tokio::task::spawn_blocking(move || {
        // 初始化
        let mut ogr = None;
        let mut vfs = None;

        // 打开的文件列表
        let mut buf_readers: HashMap<String, HWoGRecorderBufReader> = HashMap::new();
        let mut buf_writers: HashMap<String, HWoGRecorderFile> = HashMap::new();

        loop {
            log::trace!("ogr_thread loop...");
            if let Some(cmd) = rx.blocking_recv() {
                match cmd {
                    Command::Init { resp_tx } => match HWoGRecorder::new(&log_home, &addr, &flags) {
                        Ok(mut new_ogr) => match new_ogr.init_vfs(&dir) {
                            Ok(new_vfs) => {
                                vfs = Some(new_vfs);
                                ogr = Some(new_ogr);
                                if let Err(e) = resp_tx.send(Ok(())) {
                                    log::error!("Command::Init resp_tx send `{:?}` failed", e);
                                }
                            }
                            Err(e) => {
                                log::error!("Command::Init init_vfs failed, {}", e);
                                if let Err(e) = resp_tx.send(Err(e)) {
                                    log::error!("Command::Init resp_tx send `{:?}` failed", e);
                                }
                            }
                        },
                        Err(e) => {
                            log::error!("Command::Init HWoGRecorder::new failed, {}", e);
                            if let Err(e) = resp_tx.send(Err(e)) {
                                log::error!("Command::Init resp_tx send `{:?}` failed", e);
                            }
                        }
                    },
                    Command::Heartbeat { resp_tx } => {
                        let res = if let Some(ogr) = &ogr {
                            ogr.heartbeat()
                        } else {
                            Err(anyhow!("HWoGRecorder not initialized"))
                        };
                        if let Err(e) = resp_tx.send(res) {
                            log::error!("Command::Heartbeat resp_tx send `{:?}` failed", e);
                        }
                    }
                    Command::FileOpen {
                        name,
                        readonly,
                        resp_tx,
                    } => {
                        // 获取文件大小
                        let file = if let Some(vfs) = &vfs {
                            match vfs.open(!readonly, true, &*name) {
                                Ok(file) => {
                                    let meta = file.metadata.clone();
                                    if readonly {
                                        buf_readers.insert(
                                            name.to_string(),
                                            HWoGRecorderBufReader::new(file),
                                        );
                                    } else {
                                        buf_writers.insert(name.to_string(), file);
                                    }
                                    Ok(meta)
                                }
                                Err(e) => Err(e),
                            }
                        } else {
                            Err(anyhow!("VFS not initialized"))
                        };
                        if let Err(e) = resp_tx.send(file) {
                            log::error!("Command::FileOpen resp_tx send `{:?}` failed", e);
                        }
                    }
                    Command::FileIoWait { name, read, resp_tx } => {
                        let secs = if read {
                            let buf_reader = buf_readers.get_mut(&*name).unwrap();
                            buf_reader.io_wait().as_secs()
                        } else {
                            let buf_writer = buf_writers.get_mut(&*name).unwrap();
                            buf_writer.w_io_wait.as_secs()
                        };
                        
                        if let Err(e) = resp_tx.send(secs) {
                            log::error!("Command::FileIoWait resp_tx send `{:?}` failed", e);
                        }
                    }
                    Command::Write {
                        name,
                        data,
                        truncate,
                        resp_tx,
                    } => {
                        let buf_writer = buf_writers.get_mut(&*name).unwrap();
                        let res = if truncate && buf_writer.metadata.filesize != 0 {
                            // 文件大小必须为0，否则抛出错误
                            Err(anyhow!(
                                "file {} truncate failed, and file size is {}",
                                buf_writer.filename,
                                buf_writer.metadata.filesize
                            ))
                        } else {
                            buf_writer.write_buf(&data)
                        };

                        if let Err(e) = resp_tx.send(res) {
                            log::error!("Command::Write resp_tx send `{:?}` failed", e);
                        }
                    }
                    Command::FileClose {
                        locked,
                        name,
                        resp_tx,
                    } => {
                        // 只针对写，读不用管
                        #[cfg(not(feature = "dev"))]
                        let res = {
                            let file = buf_writers.remove(&*name);
                            let mut file = file.unwrap();
                            if locked { file.lock().and_then(|_| Ok(file.w_io_wait.as_secs())) } else { Ok(file.w_io_wait.as_secs()) }
                        };

                        #[cfg(feature = "dev")]
                        let res = Ok(());

                        if let Err(e) = resp_tx.send(res) {
                            log::error!("Command::FileClose resp_tx send `{:?}` failed", e);
                        }
                    }
                    Command::FileExists { name, resp_tx } => {
                        let res = if let Some(vfs) = &vfs {
                            vfs.exists(&name)
                        } else {
                            Ok(false)
                        };
                        if let Err(e) = resp_tx.send(res) {
                            log::error!("Command::FileExists resp_tx send `{:?}` failed", e);
                        }
                    }

                    Command::FileRemove { name, resp_tx } => {
                        let res = if let Some(vfs) = &vfs {
                            vfs.remove(&name)
                        } else {
                            Ok(false)
                        };
                        if let Err(e) = resp_tx.send(res) {
                            log::error!("Command::FileExists resp_tx send `{:?}` failed", e);
                        }
                    }

                    Command::FileMetadata { name, resp_tx } => {
                        // 获取文件大小
                        let res = if let Some(vfs) = &vfs {
                            vfs.metadata_only(&name)
                        } else {
                            Err(anyhow!("Command::FileMetadata vfs not init"))
                        };

                        if let Err(e) = resp_tx.send(res) {
                            log::error!("Command::FileMetadata resp_tx send `{:?}` failed", e);
                        }
                    }

                    Command::ReadExact { name, buf, resp_tx } => {
                        let buf_reader = buf_readers.get_mut(&*name).unwrap();
                        let mut locked_buf = buf.lock().unwrap();
                        let data = match buf_reader.read_exact(&mut locked_buf) {
                            Ok(read_bytes) => Ok(read_bytes),
                            Err(e) => Err(e.into()),
                        };

                        if let Err(e) = resp_tx.send(data) {
                            log::error!("Command::ReadExact resp_tx send `{:?}` failed", e);
                        }
                    }

                    Command::Read { name, buf, resp_tx } => {
                        let buf_reader = buf_readers.get_mut(&*name).unwrap();
                        let mut locked_buf = buf.lock().unwrap();
                        let data = match buf_reader.read(&mut locked_buf) {
                            Ok(read_bytes) => Ok(read_bytes),
                            Err(e) => Err(e.into()),
                        };

                        if let Err(e) = resp_tx.send(data) {
                            log::error!("Command::Read resp_tx send `{:?}` failed", e);
                        }
                    }

                    Command::Seek {
                        name,
                        from,
                        resp_tx,
                    } => {
                        let buf_reader = buf_readers.get_mut(&*name).unwrap();
                        if let Err(e) = resp_tx.send(buf_reader.seek(from)) {
                            log::error!("Command::Seek resp_tx send `{:?}` failed", e);
                        }
                    }

                    Command::ReadAll { name, buf, resp_tx } => {
                        let buf_reader = buf_readers.get_mut(&*name).unwrap();
                        let mut locked_buf = buf.lock().unwrap();
                        let data = match buf_reader.read_to_end(&mut locked_buf) {
                            Ok(read_bytes) => Ok(read_bytes),
                            Err(e) => Err(e.into()),
                        };

                        if let Err(e) = resp_tx.send(data) {
                            log::error!("Command::ReadAll resp_tx send `{:?}` failed", e);
                        }
                    }
                }
            } else {
                // 退出
                break;
            }
        }

        // 释放资源
        let _ = buf_readers.clear();
        let _ = buf_writers.clear();
        let _ = vfs.take();
        let _ = ogr.take();
    });

    tokio::spawn(async move {
        if let Err(e) = handle.await {
            log::error!("ogr blocking task failed: {}", e);
        }
    });

    tx
}

#[derive(Debug, Clone)]
pub struct HWoGRecorderAsyncFile {
    meta: HWoGRecorderMetadata,
    // 文件名
    inner: Arc<str>,
    pub tx: Sender<Command>,

    // 新增：本地读取缓冲区（批量预读，减少高频后端调用）
    local_read_buf: Vec<u8>,
    // 新增：本地缓冲区的当前读取位置
    local_buf_pos: usize,
    // 新增：批量预读的容量（可配置，建议为 4KB/8KB/16KB，匹配磁盘块大小）
    batch_read_capacity: usize,
}

impl HWoGRecorderAsyncFile {
    pub fn new(inner: String, meta: HWoGRecorderMetadata, tx: Sender<Command>) -> Self {
        // 512KB
        let batch_read_capacity = DEFAULT_BUF_SIZE;
        Self {
            inner: Arc::from(inner),
            meta,
            tx,
            local_read_buf: Vec::with_capacity(batch_read_capacity),
            local_buf_pos: 0,
            batch_read_capacity,
        }
    }

    pub fn len(&self) -> u64 {
        self.meta.filesize
    }

    pub async fn read_io_wait(&mut self) -> Result<u64, anyhow::Error> {
        log::trace!("enter read_io_wait");
        let (resp_tx, resp_rx) = oneshot::channel::<u64>();
        let cloned_tx = self.tx.clone();

        if let Err(e) = cloned_tx
            .send(Command::FileIoWait {
                name: self.inner.clone(),
                read: true,
                resp_tx,
            })
            .await
        {
            log::error!("read_io_wait send failed, {}", e);
        }
        match resp_rx.await {
            Ok(res) => Ok(res),
            Err(e) => {
                return Err(anyhow::anyhow!("read_io_wait result recv fail: {}", e));
            }
        }
    }

    pub async fn write_io_wait(&mut self) -> Result<u64, anyhow::Error> {
        log::trace!("enter write_io_wait");
        let (resp_tx, resp_rx) = oneshot::channel::<u64>();
        let cloned_tx = self.tx.clone();

        if let Err(e) = cloned_tx
            .send(Command::FileIoWait {
                name: self.inner.clone(),
                read: false,
                resp_tx,
            })
            .await
        {
            log::error!("write_io_wait send failed, {}", e);
        }
        match resp_rx.await {
            Ok(res) => Ok(res),
            Err(e) => {
                return Err(anyhow::anyhow!("write_io_wait result recv fail: {}", e));
            }
        }
    }

    // 读取文件内容
    pub async fn read(&mut self, buf: &mut [u8]) -> Result<u64, anyhow::Error> {
        log::trace!("enter read");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<u64, anyhow::Error>>();
        let cloned_tx = self.tx.clone();

        let inner_buf = vec![0u8; buf.len()];
        let arc_buf = Arc::new(Mutex::new(inner_buf));
        let arc_buf_clone = arc_buf.clone();

        if let Err(e) = cloned_tx
            .send(Command::Read {
                name: self.inner.clone(),
                buf: arc_buf,
                resp_tx,
            })
            .await
        {
            log::error!("read send failed, {}", e);
        }

        let read_bytes = resp_rx
            .await
            .map_err(|e| anyhow!("read recv fail: {}", e))??;
        let locked_buf = arc_buf_clone.lock().unwrap();
        buf[..read_bytes as usize].copy_from_slice(&locked_buf[..read_bytes as usize]);

        log::trace!("leave read, read_bytes {}", read_bytes);
        Ok(read_bytes)
    }

    pub async fn read_exact(&mut self, buf: &mut [u8]) -> Result<u64, anyhow::Error> {
        let need_bytes = buf.len();
        if need_bytes == 0 {
            return Ok(0);
        }

        let mut copied_bytes = 0;
        let mut remaining_buf = buf;

        // 步骤1：优先从本地缓冲区读取，直到本地缓冲区耗尽或满足需求
        while copied_bytes < need_bytes && self.local_buf_pos < self.local_read_buf.len() {
            let available_bytes = self.local_read_buf.len() - self.local_buf_pos;
            let copy_bytes = std::cmp::min(available_bytes, remaining_buf.len());

            // 拷贝本地缓冲区数据
            remaining_buf[..copy_bytes].copy_from_slice(
                &self.local_read_buf[self.local_buf_pos..self.local_buf_pos + copy_bytes],
            );

            // 更新状态
            copied_bytes += copy_bytes;
            self.local_buf_pos += copy_bytes;
            remaining_buf = &mut remaining_buf[copy_bytes..];
        }

        // 步骤2：本地缓冲区耗尽，批量从后端读取数据
        if copied_bytes < need_bytes {
            // 计算需要批量读取的字节数（取「剩余需要」和「批量预读容量」的最大值，提升预读效率）
            let batch_read_bytes =
                std::cmp::max(need_bytes - copied_bytes, self.batch_read_capacity);
            let mut batch_buf = vec![0u8; batch_read_bytes];

            // 调用底层读取（这里用优化后的批量读取方法，替代单次 read_exact）
            // let actual_read_bytes = self.batch_read(&mut batch_buf).await?;
            let actual_read_bytes = self.read_exact_old(&mut batch_buf).await?;

            // 更新本地缓冲区
            self.local_read_buf.clear();
            self.local_read_buf
                .extend_from_slice(&batch_buf[..actual_read_bytes as usize]);
            self.local_buf_pos = 0;

            // 从新的本地缓冲区继续拷贝剩余数据
            let remaining_need = need_bytes - copied_bytes;
            let copy_bytes = std::cmp::min(actual_read_bytes as usize, remaining_need);
            if copy_bytes > 0 {
                remaining_buf[..copy_bytes].copy_from_slice(&self.local_read_buf[..copy_bytes]);
                copied_bytes += copy_bytes;
                self.local_buf_pos += copy_bytes;
            }
        }

        Ok(copied_bytes as u64)
    }

    // 读取文件内容
    pub async fn read_exact_old(&mut self, buf: &mut [u8]) -> Result<u64, anyhow::Error> {
        log::trace!("enter read_exact");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<u64, anyhow::Error>>();
        let cloned_tx = self.tx.clone();

        let inner_buf = vec![0u8; buf.len()];
        let arc_buf = Arc::new(Mutex::new(inner_buf));
        let arc_buf_clone = arc_buf.clone();

        if let Err(e) = cloned_tx
            .send(Command::Read {
                name: self.inner.clone(),
                buf: arc_buf,
                resp_tx,
            })
            .await
        {
            log::error!("read_exact send failed, {}", e);
        }

        let read_bytes = resp_rx
            .await
            .map_err(|e| anyhow!("read_exact recv fail: {}", e))??;
        let locked_buf = arc_buf_clone.lock().unwrap();
        buf[..read_bytes as usize].copy_from_slice(&locked_buf[..read_bytes as usize]);

        log::trace!("leave read_exact, read_bytes {}", read_bytes);
        Ok(read_bytes)
    }

    // 读取所有数据到
    pub async fn read_to_end(&mut self, buf: &mut Vec<u8>) -> Result<u64, anyhow::Error> {
        log::trace!("enter read_to_end");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<u64, anyhow::Error>>();
        let cloned_tx = self.tx.clone();

        let inner_buf = Vec::new();
        let arc_buf = Arc::new(Mutex::new(inner_buf));
        let arc_buf_clone = arc_buf.clone();

        if let Err(e) = cloned_tx
            .send(Command::ReadAll {
                name: self.inner.clone(),
                buf: arc_buf,
                resp_tx,
            })
            .await
        {
            log::error!("read_to_end send failed, {}", e);
        }

        let read_bytes = resp_rx
            .await
            .map_err(|e| anyhow!("read_to_end recv fail: {}", e))??;
        let locked_buf = arc_buf_clone.lock().unwrap();
        buf.extend_from_slice(&locked_buf[..read_bytes as usize]);

        log::trace!("leave read_to_end, read_bytes {}", read_bytes);
        Ok(read_bytes)
    }

    pub async fn read_to_string(&mut self) -> Result<String, anyhow::Error> {
        let mut buf = Vec::new();
        self.read_to_end(&mut buf).await?;
        Ok(String::from_utf8_lossy(&buf).to_string())
    }

    // 读取文件内容
    pub async fn seek(&mut self, from: std::io::SeekFrom) -> Result<i64, anyhow::Error> {
        log::trace!("enter seek");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<i64, anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx
            .send(Command::Seek {
                name: self.inner.clone(),
                from,
                resp_tx,
            })
            .await
        {
            log::error!("seek send failed, {}", e);
        }

        return resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("seek result recv fail: {}", e))?;
    }

    // 写文件
    // name: 文件名
    // data: 写入数据
    // cover: 是否覆盖写
    pub async fn write(
        &mut self,
        data: &[u8],
        truncate: bool,
    ) -> Result<(u64, u64), anyhow::Error> {
        let (resp_tx, resp_rx) = oneshot::channel::<Result<(u64, u64), anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx
            .send(Command::Write {
                name: self.inner.clone(),
                data: Arc::from(data),
                truncate,
                resp_tx,
            })
            .await
        {
            log::error!("write send failed, {}", e);
        }

        let res = match resp_rx.await {
            Ok(res) => match res {
                Ok((write_bytes, filesize)) => Ok((write_bytes, filesize)),
                Err(e) => Err(e.into()),
            },
            Err(e) => Err(anyhow::anyhow!("seek result recv fail: {}", e)),
        };

        return res;
    }

    // 关闭文件
    // file: 文件名
    // locked: 是否上锁，如果需要上锁：检查文件是否与期望大小一致，如果不一致，则报错
    pub async fn close(&self, locked: bool) -> Result<u64, anyhow::Error> {
        log::trace!("enter close_file");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<u64, anyhow::Error>>();
        let cloned_tx = self.tx.clone();

        if let Err(e) = cloned_tx
            .send(Command::FileClose {
                locked,
                name: self.inner.clone(),
                resp_tx,
            })
            .await
        {
            log::error!("close_file send failed, {}", e);
        }

        log::trace!("leave close_file");
        return resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("close_file result recv fail: {}", e))?;
    }
}

#[derive(Debug, Clone)]
pub struct HWoGRecorderAsync {
    pub tx: Sender<Command>,

    log_home: String,
    addr: String,
    dir: String,
    flags: String,
}

impl HWoGRecorderAsync {
    // 1, 初始化日志
    // 2, 创建实例
    pub async fn start(log_home: String, addr: String, dir: String, flags: String) -> Result<Self, anyhow::Error> {
        let tx = ogrcli(log_home.clone(), addr.clone(), dir.clone(), flags.clone()).await;
        let (resp_tx, resp_rx) = oneshot::channel::<Result<(), anyhow::Error>>();
        if let Err(e) = tx.send(Command::Init { resp_tx }).await {
            log::error!("start send failed, {}", e);
        }

        match resp_rx.await {
            Ok(res) => match res {
                Ok(()) => Ok(Self {
                    tx,
                    log_home,
                    addr,
                    dir,
                    flags,
                    // current_filename: None,
                }),
                Err(e) => Err(e.into()),
            },
            Err(e) => Err(anyhow!("start result recv fail: {}", e)),
        }
    }

    // 发送心跳
    pub async fn heartbeat(&self) -> Result<(), anyhow::Error> {
        log::trace!("enter heartbeat");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<(), anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx.send(Command::Heartbeat { resp_tx }).await {
            log::error!("heartbeat send failed, {}", e);
        }
        let res = resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("heartbeat result recv fail: {}", e))?;
        log::trace!("leave heartbeat");
        res
    }

    // 重置
    pub async fn reset(&mut self) -> Result<(), anyhow::Error> {
        self.tx = ogrcli(self.log_home.clone(), self.addr.clone(), self.dir.clone(), self.flags.clone()).await;
        let (resp_tx, resp_rx) = oneshot::channel::<Result<(), anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx.send(Command::Init { resp_tx }).await {
            log::error!("reset send failed, {}", e);
        }

        return resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("reset result recv fail: {}", e))?;
    }

    ////////////////////////////////// reader //////////////////////////////////////
    // 配置当前打开的文件，只针对 reader 有效
    // pub fn with_current_filename(&mut self, filename: &str) {
    //     self.current_filename = Some(String::from(filename))
    // }

    // 获取文件大小
    //
    pub async fn len(&self, name: &str) -> Result<u64, anyhow::Error> {
        let meta = self.metadata(name).await?;
        Ok(meta.filesize)
    }

    // 打开文件
    //
    pub async fn open(
        &self,
        name: &str,
        readonly: bool,
    ) -> Result<HWoGRecorderAsyncFile, anyhow::Error> {
        log::trace!("enter open");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<HWoGRecorderMetadata, anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx
            .send(Command::FileOpen {
                name: Arc::from(name),
                readonly,
                resp_tx,
            })
            .await
        {
            log::error!("open send failed, {}", e);
        }

        match resp_rx.await {
            Ok(res) => res.and_then(|meta| {
                Ok(HWoGRecorderAsyncFile::new(
                    String::from(name),
                    meta,
                    cloned_tx,
                ))
            }),
            Err(e) => Err(anyhow::anyhow!("open result recv fail: {}", e)),
        }
    }

    // 获取文件元数据
    //
    pub async fn metadata(&self, name: &str) -> Result<HWoGRecorderMetadata, anyhow::Error> {
        log::trace!("enter metadata");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<HWoGRecorderMetadata, anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx
            .send(Command::FileMetadata {
                name: Arc::from(name),
                resp_tx,
            })
            .await
        {
            log::error!("metadata send failed, {}", e);
        }

        log::trace!("leave metadata");
        return resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("metadata result recv fail: {}", e))?;
    }

    // 删除文件
    pub async fn remove(&self, name: &str) -> Result<bool, anyhow::Error> {
        log::trace!("enter remove");

        let (resp_tx, resp_rx) = oneshot::channel::<Result<bool, anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx
            .send(Command::FileRemove {
                name: Arc::from(name),
                resp_tx,
            })
            .await
        {
            log::error!("remove send failed, {}", e);
        }

        log::trace!("leave remove");
        return resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("remove result recv fail: {}", e))?;
    }

    // 检查文件是否存在
    pub async fn exists(&self, name: &str) -> Result<bool, anyhow::Error> {
        log::trace!("enter file exists");
        let (resp_tx, resp_rx) = oneshot::channel::<Result<bool, anyhow::Error>>();
        let cloned_tx = self.tx.clone();
        if let Err(e) = cloned_tx
            .send(Command::FileExists {
                name: Arc::from(name),
                resp_tx,
            })
            .await
        {
            log::error!("file exists send failed, {}", e);
        }

        log::trace!("leave file exists");
        return resp_rx
            .await
            .map_err(|e| anyhow::anyhow!("file exists result recv fail: {}", e))?;
    }
}

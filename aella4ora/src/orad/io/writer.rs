use std::{io::SeekFrom, path::PathBuf};

use oracle_common::{
    flags::MiscellaneousFlags, io::{MyDeserialize, MySerialize, ParseBuf}, packets::{
        PacketContext, SCN, data::function::rfs::{RFSIC, RFSMessage},
    }, redo::{BlockCtx, FileHeader, RedoHeader},
};
use tokio::{
    fs::{self, File, OpenOptions},
    io::{AsyncReadExt, AsyncSeekExt, AsyncWrite, AsyncWriteExt, BufWriter},
    time::Instant,
};

use crate::{
    debug,
    error::{Error, Result},
    info_with_all, info_with_ss,
    orad::{
        conn::Connection,
        handle::rfs::is_sync_mode,
        io::{CompDecoder, SCNScanner, Timer},
    },
};

#[derive(Debug)]
pub struct FileWriter {
    // 解压器
    pub comp_decoder: CompDecoder,
    // 速度计时器
    pub speed_timer: Timer,
    // 刷盘用时
    pub io_write_timer: Timer,
    // 网络读
    pub net_read_timer: Timer,
    // 网络写
    pub net_write_timer: Timer,
    //
    inner: BufWriter<File>,
    //
    file_path: PathBuf,

    session_id: u32,

    pub is_sync: bool,
    pub thrd: u16,
    pub seq: u32,
    pub csq: u32,
    cpid: u32,
    pub block_size: u32,

    // 整个文件的块数（当前日志组为最大的块数）
    pub total_blocks: u32,

    // 是否启用压缩
    pub comp: bool,
    buffer: Vec<u8>,
    buffer_length: usize,
    // 每批数据的块数
    pub blocks: u32,

    // 临时存放，主要是为了Close前的RFX
    pub rfsarb: Option<RFSIC>,
    pub rfsic: Option<RFSIC>,

    // 块序号： Start Block number
    pub sblkn: u32,

    // SCN 扫描器
    scn_scnner: SCNScanner,

    // 是否需要校验checkesum
    // enable_checksum: bool,
    // 是否是否更新日志头
    fixed_redo_header_on_switch: bool,
    // 文件关闭后设置为只读
    readonly_on_close: bool,
    // SCN时间格式化
    // datetime_format: String,
}

// 如果文件存在，则按需处理，默认是删除文件，也可以换另一个名称
async fn hook_on_exists(file_path: &PathBuf) -> Result<()> {
    fs::remove_file(file_path)
        .await
        .map_err(|e| crate::error::Error::FileRemoveError(file_path.display().to_string(), e.into()).into())
}

// 数据写入完成后需要做什么？
async fn hook_after_write(_data: &[u8]) -> Result<()> {
    Ok(())
}

impl FileWriter {
    pub async fn new<T: AsyncWrite + Unpin>(
        file_path: PathBuf,
        conn: &Connection<T>,
        message: &RFSMessage<'_>,
        readonly_on_close: bool,
        enable_checksum: bool,
        fixed_redo_header_on_switch: bool,
        datetime_format: String,
    ) -> Result<Self> {
        // 文件文件存在，则删除
        if file_path.exists() {
            hook_on_exists(&file_path).await?;
            info_with_ss!(
                conn.session_id(),
                *message.rfsthrd,
                *message.rfsseq,
                "Removed {:?} (Policy)",
                file_path.display()
            );
        }

        let file = OpenOptions::new()
            .write(true)
            .read(true)
            .create(true)
            .open(&file_path)
            .await
            .map_err(|e| crate::error::Error::FileOpenError(file_path.display().to_string(), e.into()))?;

        info_with_ss!(
            conn.session_id(),
            *message.rfsthrd,
            *message.rfsseq,
            "CPID:{} Open '{}'",
            *message.rfscpid,
            file_path.display()
        );

        let header = FileHeader::new(*message.rfsalsiz, *message.rfsblksz, conn.packet_context());

        // 写文件头
        let mut inner = BufWriter::with_capacity(4 * 1024 * 1024, file);
        let mut src = Vec::new();
        header.serialize(&mut src);
        inner
            .write_all(&src)
            .await
            .map_err(|e| crate::error::Error::FileWriteError(file_path.display().to_string(), e.into()))?;

        Ok(Self {
            speed_timer: Timer::new(),
            io_write_timer: Timer::new(),
            net_read_timer: Timer::new(),
            net_write_timer: Timer::new(),
            comp_decoder: CompDecoder::default(),
            inner,
            file_path,
            session_id: conn.session_id(),
            is_sync: is_sync_mode(*message.rfsflag),
            thrd: *message.rfsthrd,
            seq: *message.rfsseq,
            csq: *message.rfscsq,
            cpid: *message.rfscpid,
            comp: false,
            buffer: Vec::with_capacity(1048576),
            buffer_length: 0,
            block_size: *message.rfsblksz,
            total_blocks: if message.rfsseq == message.rfscsq { 0 } else { *message.rfsalsiz }, // 当前的日志组rfsalsiz的值是整个日志文件的数据块上限，并未真实。
            blocks: 0,
            rfsarb: message.rfsarb,
            rfsic: message.rfsic,
            sblkn: 0,
            scn_scnner: SCNScanner {
                session_id: conn.session_id(),
                scan_remaining_len: 0,
                scan_lwn_timestamp: 0,
                thrd: *message.rfsthrd,
                timez: conn.client.tz,
                seq: *message.rfsseq,
                csq: *message.rfscsq,
                cpid: *message.rfscpid,
                block_size: *message.rfsblksz as usize,
                version: conn.packet_context().version(),
                enable_checksum,
                datetime_format,
            },
            readonly_on_close,
            fixed_redo_header_on_switch,
        })
    }

    pub fn with_buffer_length(&mut self, buffer_length: usize) {
        self.buffer.clear();
        self.buffer.reserve(buffer_length);
        self.buffer_length = buffer_length;
        debug!(self.session_id, "Writer: buffer clear, buffer_length: {}", buffer_length);
    }

    pub fn is_arc(&self) -> bool {
        self.seq != self.csq
    }

    // return: remaining_len: 0
    pub async fn write(&mut self, data: &[u8]) -> Result<(bool, usize)> {
        // 还需要多少字节
        let mut remaining_data_len = self.buffer_length.saturating_sub(self.buffer.len());
        // 填充多少字节
        let data_len = data.len();

        let is_fill = if data_len >= remaining_data_len {
            debug!(self.session_id, "write: {:?}", remaining_data_len);
            self.buffer.extend_from_slice(&data[..remaining_data_len]);
            // 写入并刷盘
            self.write_and_flush().await?;
            true
        } else {
            debug!(self.session_id, "write: {:?}", data_len);
            self.buffer.extend_from_slice(data);
            false
        };

        // 重新计算剩余字节
        remaining_data_len = remaining_data_len.saturating_sub(data_len);
        debug!(
            self.session_id,
            "writer::write: is_fill: {}, remaining_len: {}", is_fill, remaining_data_len
        );

        // true  remaining_data_len>0: 剩余多少字节
        // true  remaining_data_len=0: 全部用完
        // false remaining_data_len>0: 不存在该场景
        // false remaining_data_len=0: 全部用完
        Ok((is_fill, remaining_data_len))
    }

    // 写入并刷盘
    async fn write_and_flush(&mut self) -> Result<()> {
        let raw = if self.comp {
            self.comp_decoder
                .decode((self.blocks.saturating_mul(self.block_size)) as usize, &self.buffer)?
        } else {
            &self.buffer[..]
        };

        // 计算IO用时
        let now = Instant::now();
        self.inner
            .write_all(raw)
            .await
            .map_err(|e| Error::FileWriteError(self.file_path.display().to_string(), e.into()))?;
        self.io_write_timer.elapsed += now.elapsed();

        hook_after_write(&raw).await?;

        let (scn, scan_lwn_timestamp, scn_timestamp) = self.scn_scnner.scan(self.sblkn, raw);
        let scn_val = scn.value();
        info_with_ss!(
            self.session_id,
            self.thrd,
            self.seq,
            "SBLKN:{:<4} WBLK:{:<4} {}",
            self.sblkn,
            self.blocks,
            if scn_val == 0 || scan_lwn_timestamp == 0 {
                "".to_owned()
            } else {
                format!("SCN:{} {}", scn_val, scn_timestamp)
            }
        );
        self.inner
            .flush()
            .await
            .map_err(|e| Error::FileWriteError(self.file_path.display().to_string(), e.into()))?;
        Ok(())
    }


    pub fn file_size(&self) -> f64 {
        self.total_blocks.saturating_mul(self.block_size) as f64
    }

    pub fn total_blocks(&self) -> u32 {
        self.blocks + self.sblkn
    }

    pub fn update_current_blocks(&mut self, blkct: u32, sblkn: u32) {
        self.blocks = blkct;
        self.sblkn = sblkn;
        self.total_blocks = sblkn + blkct;
    }

    // 更新文件头
    pub async fn update_header_if_need(&mut self, blocks: u32, next_scn: SCN, next_scn_time: u32, ctx: PacketContext) -> Result<()> {
        if !self.fixed_redo_header_on_switch || self.is_arc() {
            return Ok(());
        }

        let p = self.file_path.display().to_string();
        info_with_ss!(
            self.session_id,
            self.thrd,
            self.seq,
            "Updating log header, next_scn:{}=0x{} {}, blocks:{}",
            next_scn.value(),
            next_scn,
            next_scn_time,
            blocks,
        );

        /*
        读取和写入原则：
        读取第二个日志块：block#1
        合并写入两个日志块：[block#0, block#1]
        */
        // IO Read
        let block_size = self.block_size as usize;
        let mut block1 = vec![0u8; block_size];
        self.inner
            .seek(SeekFrom::Start(self.block_size as u64))
            .await
            .map_err(|e| crate::error::Error::FileSeekError(p.clone(), e.into()))?;
        // block#1
        self.inner
            .read_exact(&mut block1)
            .await
            .map_err(|e| crate::error::Error::FileReadError(p.clone(), e.into()))?;

        let parse_buf = &mut ParseBuf(&block1);
        let mut log_header = RedoHeader::deserialize(
            BlockCtx {
                block_size: self.block_size as u32,
                proto: ctx.pvsn,
                thrd: None,
                n_change: None,
                header: None,
                lwn: None,
            },
            parse_buf,
        )?;
        if log::log_enabled!(log::Level::Debug) {
            debug!(self.session_id, "before update log_header: {:?}", log_header);
        }
        log_header.with_next_scn(next_scn);
        log_header.with_next_scn_time(next_scn_time);
        log_header.with_nab(blocks + 1);
        // if *log_header.nab == 0xffffffff {
        //     log::error!("update_control_seq: thd: {}, seq: {} ORA-00332: archived log is too small - may be incompletely archived", *log_header.thread, *log_header.file_seq);
        //     return Ok(());
        // }
        log_header.with_zero_blocks(8);

        // 主库：
        // < #1 checksum: 0xfc6f, Control Seq=114212=0x1be24, descrip: "T 0001, S 0000003893, SCN 0x0000000002377531-0x00000000023775ff", NAB=388272=0x5ecb0, Next SCN: 0x00000000023775ff, Largest LWN: 4869 blocks
        // 备库：
        // > #1 checksum: 0xdef5, Control Seq=114230=0x1be36, descrip: "T 0001, S 0000003893, SCN 0x0000000002377531-0x00000000023775ff", NAB=388272=0x5ecb0, Next SCN: 0x00000000023775ff, Largest LWN: 0 blocks
        // 原生ADG将largest_lwn设置为0
        // log_header.with_largest_lwn(largest_lwn);
        if *log_header.compatibility_vsn > 0xc200000 {
            log_header.with_miscellaneous_flags(
                MiscellaneousFlags::FILE_HEADER_VALID
                    | MiscellaneousFlags::DATABASE_OPEN
                    | MiscellaneousFlags::COMPAT_VSN12
                    | MiscellaneousFlags::ENABLE_CHECKSUM,
            );
        } else {
            log_header.with_miscellaneous_flags(
                MiscellaneousFlags::FILE_HEADER_VALID | MiscellaneousFlags::DATABASE_OPEN | MiscellaneousFlags::ENABLE_CHECKSUM,
            );
        }
        *log_header.hws += 1;
        if log::log_enabled!(log::Level::Debug) {
            debug!(self.session_id, "after update log_header: {:?}", log_header);
        }

        // IO Write: [block#0, block#1]
        let header = FileHeader::new(blocks, self.block_size as u32, ctx);

        let mut block_buf = Vec::with_capacity(block_size.saturating_mul(2));
        header.serialize(&mut block_buf);
        log_header.serialize(&mut block_buf);

        self.inner
            .seek(SeekFrom::Start(0))
            .await
            .map_err(|e| crate::error::Error::FileSeekError(p.clone(), e.into()))?;
        self.inner
            .write_all(&block_buf)
            .await
            .map_err(|e| crate::error::Error::FileWriteError(p.clone(), e.into()))?;

        info_with_ss!(self.session_id, self.thrd, self.seq, "FIXED REDO HEADER BLOCKS (Policy)",);

        self.inner.flush().await.map_err(|e| Error::FileWriteError(p.clone(), e.into()))?;

        Ok(())
    }

    // 修改为只读
    pub async fn readonly_on_close_if_need(&mut self) -> Result<()> {
        if !self.readonly_on_close || !self.is_arc() {
            return Ok(());
        }

        self.inner
            .flush()
            .await
            .map_err(|e| Error::FileWriteError(self.file_path.display().to_string(), e.into()))?;

        let inner = self.inner.get_mut();
        let mut perm = inner
            .metadata()
            .await
            .map_err(|e| Error::FileMetadataError(self.file_path.display().to_string(), e.into()))?
            .permissions();
        perm.set_readonly(true);
        inner
            .set_permissions(perm)
            .await
            .map_err(|e| Error::FileMetadataError(self.file_path.display().to_string(), e.into()))?;
        inner
            .sync_all()
            .await
            .map_err(|e| Error::FileMetadataError(self.file_path.display().to_string(), e.into()))?;

        info_with_all!(
            self.session_id,
            self.cpid,
            if self.is_arc() { 1 } else { 0 },
            self.thrd,
            self.seq,
            "SET READONLY ON CLOSE (Policy)",
        );

        Ok(())
    }
}

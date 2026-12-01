use std::{cmp, io::Read, time::Duration};

use chrono::{Local, offset::LocalResult};
use flate2::bufread::ZlibDecoder;
use oracle_common::{
    consts::ProtoVersion,
    io::ParseBuf,
    packets::SCN,
    redo::{checksum, time::OracleTime},
    redo_magic_with_block_size_1,
};
use tokio::time::Instant;

use crate::{
    debug,
    error::{Error, Result},
    orad::param::TimeZoneSpec,
    warn_with_all,
};

pub mod common;
pub mod reader;
pub mod writer;

pub(crate) fn unexpected_buf_eof() -> oracle_common::error::Error {
    oracle_common::error::Error::UnexpectedEof
}

#[derive(Debug)]
pub struct Timer {
    start: Instant,
    #[allow(unused)]
    end: Option<Instant>,
    // 增量计算耗时
    elapsed: Duration,
}

impl Timer {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            end: None,
            elapsed: Duration::ZERO,
        }
    }
    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    pub fn add_elapsed(&mut self, elapsed: Duration) {
        self.elapsed += elapsed;
    }

    pub fn add_elapsed_with_start(&mut self) {
        self.elapsed += self.start.elapsed();
    }

    pub fn reset_start(&mut self) {
        self.start = Instant::now();
    }
}

#[derive(Debug, Default)]
pub struct CompDecoder {
    // 计算总耗时
    elapsed: Duration,
    data: Vec<u8>,
    offset: usize,
}

impl CompDecoder {
    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    fn _decode(&mut self, raw: &[u8]) -> Result<&[u8]> {
        let now = Instant::now();
        self.offset = 0;
        let len = raw.len();
        loop {
            if raw.get(self.offset) != Some(&120) {
                break;
            }
            let mut decoder = ZlibDecoder::new(&raw[self.offset..]);
            decoder
                .read_to_end(&mut self.data)
                .map_err(|e| Error::CodecDecompressError(e.to_string()))?;
            self.offset += decoder.total_in() as usize;
            if len == self.offset {
                break;
            }
        }
        self.elapsed += now.elapsed();
        Ok(&self.data)
    }

    pub fn decode(&mut self, capacity: usize, raw: &[u8]) -> Result<&[u8]> {
        self.data.clear();
        self.data.reserve(capacity);
        self._decode(raw)
    }
}

#[derive(Debug)]
pub struct SCNScanner {
    // 扫描SCN跨块状态缓存
    scan_remaining_len: usize,
    scan_lwn_timestamp: u32,

    timez: TimeZoneSpec,
    block_size: usize,
    session_id: u32,
    thrd: u16,
    seq: u32,
    csq: u32,
    cpid: u32,
    version: ProtoVersion,
    // 是否需要校验checkesum
    enable_checksum: bool,
    // SCN时间格式化
    datetime_format: String,
}

impl SCNScanner {
    const REDO_BLOCK_HEADER_LEN: usize = 16;

    pub fn is_arc(&self) -> bool {
        self.seq == self.csq
    }

    pub fn scan(&mut self, sblkn: u32, data: &[u8]) -> (SCN, u32, String) {
        // 快速跳扫的方式一遍获取SCN和Timestamp
        let mut scn = SCN::default();
        let mut scn_timestamp = String::new();
        if sblkn <= 1 {
            self.scan_lwn_timestamp = 0;
            self.scan_remaining_len = 0;
        }
        let mut delays = 0u32;
        if let Err(e) = self.scan_scn_timestamp_from_blocks(data, &mut scn, &mut scn_timestamp, self.version, self.timez, &mut delays) {
            warn_with_all!(
                self.session_id,
                self.cpid,
                if self.is_arc() { 1 } else { 0 },
                self.thrd,
                self.seq,
                "scn scan error: {}",
                e
            );
        }
        (scn, self.scan_lwn_timestamp, scn_timestamp)
    }

    pub fn scan_scn_timestamp_from_blocks(
        &mut self,
        data: &[u8],
        scn: &mut SCN,
        scn_timestamp: &mut String,
        version: ProtoVersion,
        timez: TimeZoneSpec,
        delays: &mut u32,
    ) -> Result<(), anyhow::Error> {
        // let mut record_size;
        let free_size = self.block_size - Self::REDO_BLOCK_HEADER_LEN;
        let block_size_u32 = self.block_size as u32;
        let data_buf = &mut ParseBuf(data);
        let mut record_size;
        let mut block_free_size;
        let mut remaining_len = self.scan_remaining_len;
        loop {
            if data_buf.is_empty() {
                break;
            }

            let mut block_buf: ParseBuf<'_> = data_buf.parse_checked(self.block_size)?;
            let calc_checksum_val = if self.enable_checksum { checksum(block_buf.0) } else { 0 };
            let mut header_buf: ParseBuf<'_> = block_buf.parse_checked(Self::REDO_BLOCK_HEADER_LEN)?;

            // block_header
            let redo_block_type = header_buf.checked_eat_u32_le().ok_or_else(unexpected_buf_eof)?;

            if redo_magic_with_block_size_1(block_size_u32)? != redo_block_type {
                return Err(oracle_common::error::Error::InvalidRedoType(redo_block_type).into());
            }
            let n_block = header_buf.checked_eat_u32_le().ok_or_else(unexpected_buf_eof)?;

            let seq = header_buf.checked_eat_u32_le().ok_or_else(unexpected_buf_eof)?;
            // header_buf.skip(4)?;
            let record_offset = header_buf.checked_eat_u16_le().ok_or_else(unexpected_buf_eof)?;
            let checksum_value = header_buf.checked_eat_u16_le().ok_or_else(unexpected_buf_eof)?;
            if self.enable_checksum && checksum_value > 0 && calc_checksum_val > 0 && calc_checksum_val != checksum_value {
                return Err(oracle_common::error::Error::InvalidRedoChecksum {
                    expected: checksum_value,
                    actual: calc_checksum_val,
                }
                .into());
            }
            // block_header end.

            // 496
            block_free_size = free_size;
            //
            if remaining_len > 0 {
                // With Previous Block Attrs
                let skip = cmp::min(remaining_len, block_free_size);
                block_buf.skip(skip)?;
                if remaining_len >= block_free_size {
                    remaining_len -= skip;
                    continue;
                } else {
                    block_free_size -= skip;
                    remaining_len -= skip;
                }
            } else if n_block <= 1 || record_offset == 0x0000 || record_offset == 0x8000 {
                // Skip
                block_buf.skip(free_size)?;
                continue;
            } else if record_offset == 0x8010 {
                // Standard Block
            } else {
                if (record_offset & 0x7FFF) % 4 == 0 {
                    // Inline block offset
                    let skip = (record_offset & 0x7FFF) as usize - Self::REDO_BLOCK_HEADER_LEN;
                    block_buf.skip(skip)?;
                    block_free_size -= skip;
                    // Reset this.
                    remaining_len = 0;
                } else {
                    block_buf.skip(free_size)?;
                    continue;
                }
            }

            loop {
                let page_offset = self.block_size.saturating_sub(block_free_size);
                if block_free_size <= 20 || block_buf.is_empty() {
                    // 块尾不足 21 字节，剩余可能是旧数据，直接跳到块尾
                    break;
                }
                record_size = block_buf.checked_eat_u32_le().ok_or_else(unexpected_buf_eof)? as usize;
                block_free_size -= 4;

                if record_size < 24 || record_size >= 0xFFFF {
                    block_buf.skip(block_free_size)?;
                    break;
                }

                let size = cmp::min(block_free_size, record_size.saturating_sub(4));
                let mut record_buf: ParseBuf<'_> = block_buf.parse_checked(size)?;
                if size >= 20 {
                    // 24B: record_size(4B) + 20B
                    let mut record_header_buf: ParseBuf<'_> = record_buf.parse_checked(20)?;
                    let vld = record_header_buf.checked_eat_u8().ok_or_else(unexpected_buf_eof)?;

                    record_header_buf.skip(1)?;
                    let sw = record_header_buf.checked_eat_u16_le().ok_or_else(unexpected_buf_eof)?;
                    let sb = record_header_buf.checked_eat_u32_le().ok_or_else(unexpected_buf_eof)?;

                    *scn = SCN::new_with_wrp(sb, sw, 0, version);
                    record_header_buf.skip(12)?;
                    if size >= 64 && (vld & 0x04) != 0 {
                        // 24B: record_size(4B) + 20B
                        // 44B: LWN header
                        let mut record_header_lwn_buf: ParseBuf<'_> = record_buf.parse_checked(44)?;
                        record_header_lwn_buf.skip(40)?;
                        self.scan_lwn_timestamp = record_header_lwn_buf.checked_eat_u32_le().ok_or_else(unexpected_buf_eof)?;
                    }

                    debug!(
                        self.session_id,
                        "REDO RECORD - Thread:{:?} RBA: 0x{:06x?}.{:08x?}.{:04x?} LEN: 0x{:04x?} VLD: 0x{:02x?}: SCN: {} {}",
                        self.thrd,
                        seq,
                        n_block,
                        page_offset,
                        record_size,
                        vld,
                        scn.value(),
                        self.scan_lwn_timestamp
                    );
                }

                if size < record_size - 4 {
                    remaining_len = record_size - 4 - size;
                }

                block_free_size -= size;
            }
        }

        *delays = self.format_scn_timestamp(scn_timestamp, timez);
        self.scan_remaining_len = remaining_len;

        Ok(())
    }

    fn format_scn_timestamp(&self, scn_timestamp: &mut String, timez: TimeZoneSpec) -> u32 {
        if let Some(naive) = OracleTime(self.scan_lwn_timestamp).to_naive() {
            let (ts, s) = match timez {
                TimeZoneSpec::Fixed(offset) => match naive.and_local_timezone(offset) {
                    LocalResult::Single(a) | LocalResult::Ambiguous(a, _) => {
                        let cst = a.with_timezone(&Local::now().timezone());
                        (a.timestamp(), cst.format(&self.datetime_format).to_string())
                    }
                    LocalResult::None => (0, String::new()),
                },
                TimeZoneSpec::Named(tz) => match naive.and_local_timezone(tz) {
                    LocalResult::Single(a) | LocalResult::Ambiguous(a, _) => {
                        let cst = a.with_timezone(&Local::now().timezone());
                        (a.timestamp(), cst.format(&self.datetime_format).to_string())
                    }
                    LocalResult::None => (0, String::new()),
                },
            };

            let value = Local::now().timestamp().saturating_sub(ts);
            scn_timestamp.push_str(&s);
            scn_timestamp.push_str(" DLY:");
            let delays = if value >= 0 { value as u32 } else { 0u32 };
            scn_timestamp.push_str(&delays.to_string());
            return delays;
        }
        0u32
    }
}

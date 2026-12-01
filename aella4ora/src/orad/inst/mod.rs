use std::{collections::HashMap, time::Instant};

use bytes::BufMut;
use oracle_common::{
    error::{Error, Result},
    io::{MyDeserialize, MySerialize, ParseBuf},
    raw::{
        Const, RawInt,
        int::{LeU16, LeU32, LeU64},
    },
};

use crate::{debug, err, info, orad::{global_locks::AELLA_STATUS, io::common::write_ais_file}};

#[derive(Debug, Clone)]
pub enum AellaFileType {
    /// 检查点文件 | 断点续传缓存
    Checkpoint = 1,
    //
}

#[derive(Debug, Clone)]
pub struct InstanceStatus {
    /// Global Database name
    pub gdbn: String,
    /// Data Guard ID
    pub dgid: RawInt<LeU32>,
    // Resetlogs ID
    pub branch: RawInt<LeU32>,
    /// Database ID
    pub dbid: RawInt<LeU32>,
    /// Primary Global Database name
    pub pgdbn: String,

    /// Sync or ASync, `true` => Sync Mode
    is_sync: Const<bool, u8>,
    /// Compression, `true` => Compression Mode
    is_comp: Const<bool, u8>,

    /// LGWR or ARCH, `true` => ARCH
    is_arch_mode: Const<bool, u8>,

    // 上次ping的时间
    ping_time: RawInt<LeU64>,

    pub its: Vec<InstanceThreadStatus>,
}

#[derive(Debug, Clone)]
pub struct InstanceThreadStatus {
    //  --- Current ---
    /// Thread
    pub thrd: RawInt<LeU16>,
    /// Reading Sequence
    pub seq: RawInt<LeU32>,
    /// Database Current Sequence
    pub csq: RawInt<LeU32>,
    /// Written block number
    wbn: RawInt<LeU32>,

    // --- Archive ---
    /// Low Sequence
    pub lsq: RawInt<LeU32>,
    /// High Sequence
    pub hsq: RawInt<LeU32>,

    // 是否打开了fal
    pub open_fal: bool,
    // 打开Fal时的intv: [start, end)
    pub open_fal_intv: Option<Interval>,
    // 已拉取的日志文件，即已经关闭的归档文件序号: 文件大小（用于统计速度）
    // 不存文件，只在内存
    pub open_fal_files: HashMap<u32, u64>,
    /// Low Sequence
    pub lsq_value: u32,
    /// High Sequence
    pub hsq_value: u32,

    // 最大延时（从delay_start到计算的时候的时长），平均延时（从delay_start到计算的时候的时长）
    // pub delay_start: Option<Instant>,
    // pub delay_max: u32, // 最小0
    // pub delay_avgs: Vec<u32>, // 最小0
    pub open_fal_time: Option<Instant>,

    // 归档清单，
    // 1-2 4-5 10-100，这里看就缺了 2-3，5-9
    pub arch_intervals: Vec<Interval>,
}

impl InstanceThreadStatus {
    pub fn new(thrd: u16, lsq: u32, hsq: u32) -> Self {
        Self {
            thrd: RawInt::new(thrd),
            seq: RawInt::new(0),
            csq: RawInt::new(0),
            wbn: RawInt::new(0),
            lsq: RawInt::new(lsq),
            hsq: RawInt::new(hsq),
            open_fal: false,
            open_fal_intv: None,
            open_fal_files: HashMap::with_capacity(128),
            arch_intervals: Vec::with_capacity(128),
            lsq_value: lsq,
            hsq_value: hsq,
            open_fal_time: None,
            // delay_max: 0u32,
            // delay_avgs: Vec::with_capacity(1024),
            // delay_start: None,
        }
    }

    // pub fn with_delay(&mut self, delays: u32) {
    //     if delays > self.delay_max {
    //         self.delay_max = delays;
    //     }
    // }

    // pub fn delay_avg(&self) -> f32 {
    //     self.delay_avgs
    // }

    pub fn with_seq(&mut self, seq: u32) {
        self.seq = RawInt::new(seq);
    }

    pub fn add_open_fal_files(&mut self, seq: u32, file_size: u64) {
        if let Some(intv) = self.open_fal_intv {
            if intv.start() <= seq && seq <= intv.end() {
                self.open_fal_files.insert(seq, file_size);
            }
        }
    }

    pub fn with_open_fal_intv(&mut self, open_fal_intv: Interval) {
        self.open_fal = true;
        self.open_fal_intv = Some(open_fal_intv);
        self.open_fal_files.clear();
        // 更新开始时间
        self.open_fal_time = Some(Instant::now());
    }

    pub fn reset_open_fal(&mut self) {
        self.open_fal = false;
        self.open_fal_intv = None;
        self.open_fal_files.clear();
        self.lsq_value = *self.lsq;
        self.hsq_value = *self.hsq;
    }

    // 间隙日志是否拉取完成
    // 如果间隙范围不在主库有效的范围内，则一直无法完成：这个也是合理的，需要人工调整lsq
    pub fn is_fal_completed(&self) -> bool {
        let Some(intv) = &self.open_fal_intv else {
            return false;
        };
        for i in intv.start()..intv.next() {
            if self.open_fal_files.get(&i).is_none() {
                return false;
            }
        }
        true
    }

    pub fn fal_count(&self) -> u32 {
        let Some(intv) = &self.open_fal_intv else {
            return 0;
        };
        intv.next().saturating_sub(intv.start())
    }
}

impl<'a> InstanceStatus {
    const MAGIC: u32 = 0x414C4C41; // alla
    const BLOCK_SIZE: u32 = 512;

    pub fn new(gdbn: &str, pgdbn: &str, dgid: u32, dbid: u32, resetlogs_id: u32) -> Self {
        Self {
            gdbn: gdbn.to_string(),
            dgid: RawInt::new(dgid),
            branch: RawInt::new(resetlogs_id),
            dbid: RawInt::new(dbid),
            pgdbn: pgdbn.to_string(),
            is_sync: Const::new(false),
            is_comp: Const::new(false),
            is_arch_mode: Const::new(false),
            ping_time: RawInt::new(0),
            its: Vec::with_capacity(1),
        }
    }

    pub fn exists_thrd_its(&self, thrd: u16) -> bool {
        let mut exists = false;
        for its in &self.its {
            if *its.thrd == thrd {
                exists = true;
                break;
            }
        }
        exists
    }

    pub fn with_csq(&mut self, thrd: u16, seq: u32, csq: u32) {
        for its in self.its.iter_mut() {
            if *its.thrd == thrd {
                its.csq = RawInt::new(csq);
                its.seq = RawInt::new(seq);
                break;
            }
        }
    }

    // 更新间隙范围
    pub fn with_lsq_hsq(&mut self, thrd: u16, lsq: u32, hsq: u32) {
        for its in self.its.iter_mut() {
            if *its.thrd == thrd {
                // its.lsq = RawInt::new(lsq);
                // its.hsq = RawInt::new(hsq);
                its.lsq_value = lsq;
                its.hsq_value = hsq;
                break;
            }
        }
    }

    // 更新间隙范围2
    pub fn with_open_fal_intv(&mut self, thrd: u16, intv: Interval) {
        for its in self.its.iter_mut() {
            if *its.thrd == thrd {
                its.with_open_fal_intv(intv);
                break;
            }
        }
    }

    pub fn with_ping_time(&mut self, ping_time: u64) {
        self.ping_time = RawInt::new(ping_time);
    }
}

impl<'a> MyDeserialize<'a> for InstanceThreadStatus {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'a>) -> Result<Self> {
        let thrd = buf.parse_checked(())?;
        buf.checked_skip(1); // open_fal
        let seq = buf.parse_checked(())?;
        let csq = buf.parse_checked(())?;
        let wbn = buf.parse_checked(())?;
        let lsq: RawInt<LeU32> = buf.parse_checked(())?;
        let hsq = buf.parse_checked(())?;

        let arch_interval_count: RawInt<LeU16> = buf.parse_checked(())?;
        let mut arch_intervals = Vec::new();
        for _ in 0..*arch_interval_count {
            arch_intervals.push(buf.parse_checked(())?);
        }

        Ok(InstanceThreadStatus {
            thrd,
            seq,
            csq,
            wbn,
            lsq,
            hsq,
            open_fal: false,
            open_fal_intv: None,
            open_fal_files: HashMap::with_capacity(128),
            arch_intervals,
            lsq_value: *lsq,
            hsq_value: *hsq,
            open_fal_time: None, // delay_max: 0u32,
                                 // delay_avgs: Vec::with_capacity(1024),
                                 // delay_start: None,
        })
    }
}

impl<'a> MySerialize for InstanceThreadStatus {
    fn serialize(&self, buf: &mut Vec<u8>) {
        self.thrd.serialize(&mut *buf);
        buf.put_u8(0); // open_fal
        self.seq.serialize(&mut *buf);
        self.csq.serialize(&mut *buf);
        self.wbn.serialize(&mut *buf);
        self.lsq.serialize(&mut *buf);
        self.hsq.serialize(&mut *buf);
        buf.put_u16_le(self.arch_intervals.len() as u16);
        for n in &self.arch_intervals {
            n.serialize(&mut *buf);
        }
    }
}

impl<'a> MyDeserialize<'a> for InstanceStatus {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'a>) -> Result<Self> {
        // 512
        let _file_type: RawInt<LeU16> = buf.parse_checked(())?;
        if *_file_type != AellaFileType::Checkpoint as u16 {
            return Err(Error::InvalidFileBlockFlags {
                expected: AellaFileType::Checkpoint as u32,
                actual: *_file_type as u32,
            });
        }
        // 是否和上一个块连续
        // 如果连续，则会存下一个块的块号。否则就是0
        let _next_block_number: RawInt<LeU16> = buf.parse_checked(())?;

        let gdbnl: RawInt<LeU16> = buf.parse_checked(())?;
        let gdbn = String::from_utf8_lossy(buf.checked_eat(*gdbnl as usize).unwrap_or_default()).to_string();
        let dgid = buf.parse_checked(())?;
        let branch = buf.parse_checked(())?;
        let dbid = buf.parse_checked(())?;
        let pgdbnl: RawInt<LeU16> = buf.parse_checked(())?;
        let pgdbn = String::from_utf8_lossy(buf.checked_eat(*pgdbnl as usize).unwrap_or_default()).to_string();
        let is_sync = buf.parse_checked(())?;
        let is_comp = buf.parse_checked(())?;
        // let is_gap_flag = buf.parse_checked(())?;
        let is_arch_mode = buf.parse_checked(())?;
        let ping_time = buf.parse_checked(())?;

        // 读取数组长度
        let its_count: RawInt<LeU16> = buf.parse_checked(())?;
        let mut its: Vec<InstanceThreadStatus> = Vec::new();
        for _ in 0..*its_count {
            its.push(buf.parse_checked(())?);
        }

        Ok(InstanceStatus {
            gdbn,
            dgid,
            branch,
            dbid,
            pgdbn,
            is_sync,
            is_comp,
            is_arch_mode,
            ping_time,
            its,
        })
    }
}

impl<'a> MySerialize for InstanceStatus {
    fn serialize(&self, buf: &mut Vec<u8>) {
        let block_size = Self::BLOCK_SIZE as usize;
        let mut new_buf = Vec::with_capacity(block_size);

        // FILE_TYPE: 1 checkpoint
        new_buf.put_u16_le(AellaFileType::Checkpoint as u16);
        // 连续块标记
        new_buf.put_u16_le(0);

        new_buf.put_u16_le(self.gdbn.len() as u16);
        new_buf.put_slice(&self.gdbn.as_bytes());
        self.dgid.serialize(&mut new_buf);
        self.branch.serialize(&mut new_buf);
        self.dbid.serialize(&mut new_buf);
        new_buf.put_u16_le(self.pgdbn.len() as u16);
        new_buf.put_slice(&self.pgdbn.as_bytes());
        self.is_sync.serialize(&mut new_buf);
        self.is_comp.serialize(&mut new_buf);
        self.is_arch_mode.serialize(&mut new_buf);
        self.ping_time.serialize(&mut new_buf);

        new_buf.put_u16_le(self.its.len() as u16);
        for its in &self.its {
            its.serialize(&mut new_buf);
        }

        if new_buf.len() <= block_size {
            new_buf.resize(block_size, 0);
        } else {
            log::error!("Serialized checkpoint data exceeds block size: Data truncated");
            new_buf.truncate(block_size);
        }
        buf.extend_from_slice(&new_buf);
    }
}

#[derive(Debug, Clone)]
pub struct AellaStatus {
    pub inst: HashMap<u32, InstanceStatus>,
}

impl AellaStatus {
    pub fn new(inst: HashMap<u32, InstanceStatus>) -> Self {
        Self { inst }
    }
}

impl<'a> MyDeserialize<'a> for AellaStatus {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'a>) -> Result<Self> {
        // FILE_TYPE: 1 checkpoint
        // BLOCK_SIZE: u32
        // BLOCKS: u32
        // MAGIC: u32
        let _file_type: RawInt<LeU32> = buf.parse_checked(())?;
        if *_file_type != AellaFileType::Checkpoint as u32 {
            return Err(Error::InvalidFileBlockFlags {
                expected: AellaFileType::Checkpoint as u32,
                actual: *_file_type,
            });
        }
        let block_size: RawInt<LeU32> = buf.parse_checked(())?;
        if *block_size < InstanceStatus::BLOCK_SIZE {
            return Err(Error::InvalidFileBlockSize {
                expected: InstanceStatus::BLOCK_SIZE,
                actual: *block_size,
            });
        }
        let mut sbuf: ParseBuf<'_> = buf.parse(*block_size as usize - 8)?;

        let blocks: RawInt<LeU32> = sbuf.parse_checked(())?;
        let _magic: RawInt<LeU32> = sbuf.parse_checked(())?;
        if *_magic != InstanceStatus::MAGIC {
            return Err(Error::InvalidFileMagic {
                expected: InstanceStatus::MAGIC,
                actual: *_magic,
            });
        }

        let mut inst = HashMap::new();
        for _ in 0..*blocks {
            let mut new_sbuf: ParseBuf<'_> = buf.parse(*block_size as usize)?;
            let my_inst = InstanceStatus::deserialize((), &mut new_sbuf)?;
            inst.insert(*my_inst.dgid, my_inst);
        }

        Ok(AellaStatus { inst })
    }
}

impl<'a> MySerialize for AellaStatus {
    fn serialize(&self, buf: &mut Vec<u8>) {
        // FILE_TYPE: 1 checkpoint
        // BLOCK_SIZE: u32
        // BLOCKS: u32
        // MAGIC: u32
        buf.put_u32_le(AellaFileType::Checkpoint as u32);
        buf.put_u32_le(InstanceStatus::BLOCK_SIZE);
        buf.put_u32_le(self.inst.len() as u32); // blocks
        buf.put_u32_le(InstanceStatus::MAGIC);

        let len = (InstanceStatus::BLOCK_SIZE as usize).checked_sub(buf.len()).unwrap_or_default();
        buf.put_slice(&vec![0u8; len]);

        for inst in self.inst.values() {
            inst.serialize(&mut *buf);
        }
    }
}

// New: [start, end]
// Get: [start, end)
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash, Default)]
pub struct Interval {
    start: u32,
    end: u32,
}

impl Interval {
    pub fn new(start: u32, end: u32) -> Self {
        Self { start, end }
    }

    pub fn start(&self) -> u32 {
        self.start
    }

    pub fn end(&self) -> u32 {
        self.end
    }

    pub fn next(&self) -> u32 {
        self.end + 1
    }
}

impl<'a> MyDeserialize<'a> for Interval {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'a>) -> Result<Self, oracle_common::error::Error> {
        let start: RawInt<LeU32> = buf.parse_checked(())?;
        let end: RawInt<LeU32> = buf.parse_checked(())?;
        Ok(Self { start: *start, end: *end })
    }
}

impl<'a> MySerialize for Interval {
    fn serialize(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.start);
        buf.put_u32_le(self.end);
    }
}


/**
 * 根据本地缓存，判断是否拉取间隙日志
 *
 * 一次性最多拉取50个
 */
#[derive(Debug, Default)]
pub struct GapManager {
    thrd: u16,
    dgid: u32,
    sid: u32,
}

impl GapManager {
    pub fn new(dgid: u32, sid: u32, thrd: u16) -> Self {
        Self { dgid, sid, thrd }
    }

    // pub fn with_dgid(&mut self, dgid: u32) {
    //     self.dgid = dgid;
    // }

    // 获取间隙范围
    // 如果 lsq = 0，则禁用
    pub fn get_gap_interval(
        &self,
        default_end: u32,
        auto_hsq: &mut bool,
    ) -> Option<Interval> {
        debug!(self.sid, "get_gap_interval...");

        let global_lock = AELLA_STATUS.read();
        let Some(status) = global_lock.get(&self.dgid) else {
            // 缓存还没有这个status对象
            debug!(self.sid, "get_gap_interval: No GLOBAL_LOCK");
            return None;
        };

        debug!(self.sid, "get_gap_interval::status: {:?}", status);

        // 通过thrd获取
        let Some(its) = status.its.iter().find(|f| *f.thrd == self.thrd) else {
            debug!(self.sid, "get_gap_interval: No status.its");
            return None;
        };

        if *its.lsq == 0 {
            debug!(self.sid, "get_gap_interval: lsq is unset");
            return None;
        }

        if its.open_fal {
            debug!(
                self.sid,
                "get_gap_interval::status::its::open_fal={}",
                its.open_fal
            );
            return None;
        }

        if *its.csq < its.hsq_value {
            err!(
                self.sid,
                "INST {}, Invalid Gap Range [lsq({}), hsq({})]. The high sequence (hsq) exceeds the maximum allowed limit (csq: {}).",
                status.gdbn,
                its.lsq_value,
                its.hsq_value,
                *its.csq
            );
            return None;
        }

        // its.arch_intervals.sort_by_key(|i| i.start);

        let lsq = its.lsq_value;
        let mut hsq = its.hsq_value;
        if lsq > 0 && hsq == 0 {
            // 自适应
            hsq = default_end;
            *auto_hsq = true;
        }
        let mut current = lsq;
        for intv in &its.arch_intervals {
            debug!(self.sid, "get_gap_interval_intv:{:?}", intv);
            if intv.end <= current {
                continue;
            }
            if intv.start > current {
                // let gap_start = current;
                // let gap_end = intv.start.min(hsq);
                // if gap_start == lsq && gap_end == hsq {
                //     return None;
                // }
                debug!(self.sid, "get_gap_interval_intv: intv.start > current");
                let end = if intv.start < hsq {
                    intv.start.saturating_sub(1)
                } else {
                    hsq
                };
                return Some(Interval::new(current, end));
            }
            current = current.max(intv.end);
            if current >= hsq {
                return None;
            }
        }
        if current < hsq {
            debug!(self.sid, "get_gap_interval_intv: current < hsq");
            Some(Interval::new(current, hsq))
        } else {
            debug!(self.sid, "get_gap_interval_intv: current >= hsq");
            None
        }
    }

    pub async fn update_instance_status_after_rfs_close(
        &self,
        seq: u32,
        file_size: u64,
    ) -> crate::error::Result<()> {
        debug!(self.sid, "update_arch_interval_with_seq:seq={}", seq);

        let ais;
        {
            let mut global_lock = AELLA_STATUS.write();
            let Some(status) = global_lock.get_mut(&self.dgid) else {
                return Ok(());
            };

            for its in status.its.iter_mut() {
                if *its.thrd != self.thrd {
                    continue;
                }
                its.with_seq(seq);
                its.add_open_fal_files(seq, file_size);

                // 只统计FAL范围
                if its.is_fal_completed() {
                    let intv = its.open_fal_intv.unwrap_or_default();
                    info!(
                        self.sid,
                        "Complete FAL archive (dbid {} branch {} thread {} sequence {}-{} count {} {}->{})",
                        *status.dbid,
                        *status.branch,
                        *its.thrd,
                        intv.start,
                        intv.end(),
                        its.fal_count(),
                        status.pgdbn,
                        status.gdbn
                    );
                    // 计算平均速度
                    if let Some(open_fal_time) = its.open_fal_time {
                        // 使用多少秒
                        let secs = open_fal_time.elapsed().as_secs_f64();
                        // Bytes
                        let sum: u64 = its.open_fal_files.values().sum();
                        // 平均速度
                        let speed = (sum as f64 / secs) / 1048576.0;

                        info!(
                            self.sid,
                            "THREAD:{} SIZE:{} ELAPSED:{:.2}s SPEED:{:.2}MB/s",
                            *its.thrd,
                            sum,
                            secs,
                            speed,
                        );
                    }

                    its.reset_open_fal();
                }

                // 插入后再合并
                let new_intv = Interval::new(seq, seq + 1);
                let pos = its
                    .arch_intervals
                    .partition_point(|i| i.start < new_intv.start);
                its.arch_intervals.insert(pos, new_intv);

                let mut write_idx = 0;
                for read_idx in 1..its.arch_intervals.len() {
                    let last_end = its.arch_intervals[write_idx].end;
                    let curr_start = its.arch_intervals[read_idx].start;

                    if last_end >= curr_start {
                        let curr_end = its.arch_intervals[read_idx].end;
                        if curr_end > last_end {
                            its.arch_intervals[write_idx].end = curr_end;
                        }
                    } else {
                        write_idx += 1;
                        if write_idx != read_idx {
                            its.arch_intervals[write_idx] = its.arch_intervals[read_idx];
                        }
                    }
                }
                its.arch_intervals.truncate(write_idx + 1);

                debug!(
                    self.sid,
                    "update_instance_status_after_rfs_close::status: {:?}",
                    status
                );
                break;
            }

            ais = AellaStatus::new(global_lock.clone());
        }
        // 
        write_ais_file("update_instance_status_after_rfs_close", ais).await
    }
}
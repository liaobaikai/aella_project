use std::collections::hash_map::Entry;

use crate::{
    debug,
    error::{Error, Result},
    info, info_with_ss,
    orad::{
        conn::Connection,
        global_locks::AELLA_STATUS,
        handle::{
            ConnectionPhase, RFSHandler,
            data::CoordinateDataHandler,
            rfs::{
                attach::RFSAttachHandler, close::RFSCloseHandler, create::RFSCreateHandler, detch::RFSDetchHandler, ping::RFSPingHandler,
                write::RFSWriteHandler,
            },
        },
        inst::{AellaStatus, InstanceStatus, InstanceThreadStatus, Interval},
        io::common::write_ais_file,
        param::sys_inst_vars,
    },
    trace,
};
use bytes::Bytes;
use chrono::Utc;
use oracle_common::{
    io::{MyDeserialize, MySerialize, ParseBuf},
    packets::{
        PacketContext, PacketHeader, TNSPacket,
        data::{
            function::rfs::{RFSMessage, RFSMod, RedoVectorHeader, RedoVectorHeaderWraper},
            param::ParameterMessage,
            rfx::{ParameterRFXMessage, RfxMode},
        },
        dd::DataDescriptorMessage,
    },
};
use tokio::io::AsyncWrite;

pub mod attach;
pub mod close;
pub mod create;
pub mod detch;
pub mod ping;
pub mod write;

// async: 0x400
//  sync: 0x800
pub(crate) fn is_sync_mode(rfsflag: u32) -> bool {
    rfsflag & 0x800 != 0
}

// CURRENT: 0x000882
// ARCHIVE: 0x400882
pub(crate) fn is_stream_mode(rfsflag: u32) -> bool {
    rfsflag & 0x400000 != 0
}

// 判断是否为压缩
pub(crate) fn to_cmp_string(cmp: Option<u32>) -> &'static str {
    match cmp {
        Some(v) => {
            if v == 1 {
                "Y"
            } else {
                "N"
            }
        }
        None => "-",
    }
}

// 更新实例信息
pub(super) async fn update_instance_status(
    message: &RFSMessage<'_>,
    conn: &Connection<impl AsyncWrite + Unpin>,
    update_ping_time: bool,
    open_fal: bool,
    update_lsq_and_hsq: bool, // 在什么情况下需要更新 lsq 和 hsq
    fal_intv: Option<Interval>,
    from: &str,
) -> Result<()> {
    debug!(
        conn.session_id(),
        "{from}::update_instance_status: update_ping_time: {}, open_fal: {}, update_lsq_and_hsq: {}, fal_intv: {:?}",
        update_ping_time,
        open_fal,
        update_lsq_and_hsq,
        fal_intv,
    );
    let ais;
    let mut is_new = false;
    {
        let mut global_lock = AELLA_STATUS.write();
        let status = match global_lock.entry(conn.dgid()) {
            Entry::Occupied(o) => o.into_mut(),
            Entry::Vacant(v) => {
                is_new = true;
                let gdbn = &conn.client.service_name;
                let rfsgdbn = message.rfsgdbn.clone().unwrap_or_default();
                let pgdbn = rfsgdbn.as_str().to_string();
                let resetlogs_id = match &message.rfsarb {
                    Some(v) => *v.icrlc,
                    None => 0,
                };
                v.insert(InstanceStatus::new(&gdbn, &pgdbn, conn.dgid(), *message.rfsdbi, resetlogs_id))
            }
        };

        let thrd = *message.rfsthrd;
        if !status.exists_thrd_its(thrd) {
            let (lsq, hsq) = match sys_inst_vars(&status.gdbn) {
                Some(iv) => (iv.lsq_with_thrd(thrd), iv.hsq_with_thrd(thrd)),
                None => (0, 0),
            };
            // [start, end] => [lsq, hsq]
            status.its.push(InstanceThreadStatus::new(thrd, lsq, hsq));
        }
        if update_ping_time {
            status.with_ping_time(Utc::now().timestamp() as u64);
        }

        if open_fal {
            if let Some(intv) = fal_intv {
                if update_lsq_and_hsq {
                    // intv=[lsq, hsq]
                    status.with_lsq_hsq(thrd, intv.start(), intv.end());
                }
                status.with_open_fal_intv(thrd, intv);
            }
        } else {
            debug!(conn.session_id(), "{from}::update_instance_status: status: {:?}", status,);
            let lsq = sys_inst_vars(&status.gdbn).and_then(|var| var.lsq_with_thrd2(thrd));
            let (s_lsq, lsq_is_unset) = if let Some(v) = lsq {
                (format!("{}", v), false)
            } else {
                ("<UNSET>".to_owned(), true)
            };
            for its in &status.its {
                if *its.thrd == thrd {
                    let mut s = String::with_capacity(64);
                    for it in &its.arch_intervals {
                        s.push_str("[");
                        s.push_str(&it.start().to_string());
                        s.push_str(",");
                        s.push_str(&it.end().to_string());
                        s.push_str("),");
                    }

                    let s_hsq = if *its.hsq > 0 {
                        format!("{}", *its.hsq)
                    } else if lsq_is_unset {
                        "<UNSET>".to_owned()
                    } else {
                        "<AUTO>".to_owned()
                    };

                    if its.open_fal {
                        // 如果打印超过3次并且its.open_fal_files一直为空，则代表主库的日志已经被删除，没法拉取
                        if update_ping_time {
                            info!(
                                conn.session_id(),
                                "Thread {} on FAL, ITS: {{lsq={}, hsq={}, intervals={{{}}}}}{}",
                                thrd,
                                s_lsq,
                                s_hsq,
                                s.trim_end_matches(","),
                                if let Some(intv) = its.open_fal_intv {
                                    format!(", FAL: [{}, {})", intv.start(), intv.next())
                                } else {
                                    format!(", FAL: [0, 1)")
                                }
                            );
                        }
                    } else if is_new {
                        if *its.lsq > 0 {
                            info!(
                                conn.session_id(),
                                "Thread {} Gap Manager Ready, ITS: {{lsq={}, hsq={}}}", thrd, s_lsq, s_hsq,
                            );
                        }
                    } else {
                        if update_ping_time {
                            info!(
                                conn.session_id(),
                                "Thread {} no GAP, ITS: {{lsq={}, hsq={}, intervals={{{}}}}}",
                                thrd,
                                s_lsq,
                                s_hsq,
                                s.trim_end_matches(",")
                            );
                        }
                    }

                    break;
                }
            }
        }
        status.with_csq(thrd, *message.rfsseq, *message.rfscsq);

        debug!(conn.session_id(), "{}::update_instance_status: {:?}", from, status);

        ais = AellaStatus::new(global_lock.clone());
    }

    write_ais_file("update_instance_status", ais).await
}

#[derive(Debug, Default)]
pub struct CoordinateRFSHandler;

impl CoordinateRFSHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: RFSMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", *message.rfsmod);
        match *message.rfsmod {
            RFSMod::Attch => RFSAttachHandler::default().handle(conn, sid, message, ctx).await,
            RFSMod::Create => RFSCreateHandler::default().handle(conn, sid, message, ctx).await,
            RFSMod::Write => RFSWriteHandler::default().handle(conn, sid, message, ctx).await,
            RFSMod::Close => RFSCloseHandler::default().handle(conn, sid, message, ctx).await,
            RFSMod::Detch => RFSDetchHandler::default().handle(conn, sid, message, ctx).await,
            RFSMod::Ping => {
                RFSPingHandler::new(conn.dgid(), sid, *message.rfsthrd)
                    .handle(conn, sid, message, ctx)
                    .await
            }
        }
    }
}

#[derive(Debug)]
pub enum StreamPhase {
    // 数据块描述，描述后面会跟着多少个chunks
    DataDescribe,
    // 这个包决定是否结束Stream
    DataOffset,
    // 描述后面的数据的长度、是否压缩等等信息
    DataAttrs,
    // 实际的数据
    Data,
}

#[derive(Debug)]
pub struct RFSStreamHandler {
    // 流阶段
    stream_phase: StreamPhase,
    // DD 描述的总长度有多少
    dd_total_data_len: u32,
    // 当前的长度是多少
    data_len: usize,
    // 是否临时借用，如果是临时借用，则Data结束后，需要跳转回CoordinateDataHandler
    borrow: bool,
    //
    use_long_descriptor: bool,
}

impl RFSStreamHandler {
    pub fn new(stream_phase: StreamPhase, borrow: bool) -> Self {
        Self {
            stream_phase,
            dd_total_data_len: 0,
            data_len: 0,
            borrow,
            use_long_descriptor: false,
        }
    }

    pub fn stream_phase(&self) -> &StreamPhase {
        &self.stream_phase
    }

    pub fn with_stream_phase_dd(&mut self) {
        self.stream_phase = StreamPhase::DataDescribe;
    }

    pub fn with_stream_phase_offset(&mut self) {
        self.stream_phase = StreamPhase::DataOffset;
    }

    pub fn with_stream_phase_attrs(&mut self) {
        self.stream_phase = StreamPhase::DataAttrs;
    }

    pub fn with_stream_phase_data(&mut self) {
        self.stream_phase = StreamPhase::Data;
    }

    pub async fn handle(
        mut self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: Bytes,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        // 不是二进制流模式，不应该进来这里
        debug!(sid, "stream_data_len: {:?}", message.len());

        if !conn.rfs_stream_mode {
            return Err(Error::ProtocolError);
        }
        let buf = &mut ParseBuf(&message);
        match self.stream_phase {
            StreamPhase::DataDescribe => {
                let packet = TNSPacket::new(buf.parse_checked::<PacketHeader>(conn.is_large_sdu())?, Some(buf.0.to_vec()));
                let dd = packet.read_packet::<DataDescriptorMessage>(ctx)?;
                debug!(sid, "dd: {:?}", dd);
                self.dd_total_data_len = *dd.total_data_len;
                self.data_len = self.dd_total_data_len as usize;

                if dd.use_long_descriptor {
                    // { descriptor_flag: 0, use_long_descriptor: true, total_data_len: 1048576, section_data_len: [1048576] }
                    if let Some(writer) = conn.writer_mut() {
                        // dd_total_data_len: 所有包的总长度
                        // 取第一个包的长度即可。
                        if let Some(data_len) = dd.section_data_len.first() {
                            writer.with_buffer_length(*data_len as usize);
                        }
                    }
                    self.with_stream_phase_data();
                } else {
                    // { descriptor_flag: 2, use_long_descriptor: false, total_data_len: 1072, section_data_len: [12, 36, 1024] }
                    self.with_stream_phase_offset();
                }

                // 接下来有多少段数据
                conn.reader.with_dd_data(dd.section_data_len);
                self.use_long_descriptor = dd.use_long_descriptor;

                debug!(
                    sid,
                    "DataDescribe: data_len: {}, total_data_len: {}", self.data_len, self.dd_total_data_len
                );
            }
            StreamPhase::DataOffset => {
                if message.len() != RedoVectorHeaderWraper::LEN {
                    return Err(Error::ProtocolError);
                }
                self.data_len = self.data_len.saturating_sub(RedoVectorHeaderWraper::LEN);
                debug!(sid, "DataOffset: data_len: {}", self.data_len);

                let vhrw = RedoVectorHeaderWraper::deserialize(ctx, buf)?;
                debug!(sid, "vhrw: {:?}", vhrw);
                // { typ: 2, sub_typ: 1, data_offset: 36 }
                if *vhrw.data_offset == 0 {
                    // 结束当前的二进制流，需要发送RFXWrite，标记结束
                    let msg_seq = conn.next_seq();
                    let dgid = conn.dgid();
                    if let Some(writer) = conn.writer_mut() {
                        info_with_ss!(sid, writer.thrd, writer.seq, "Stream close.");

                        let response_message = ParameterMessage::RFS(ParameterRFXMessage::new(
                            RfxMode::Write { is_sync: writer.is_sync },
                            ctx,
                            dgid,
                            writer.total_blocks,
                            0xa1030,
                            writer.rfsarb.take(),
                            writer.rfsic.take(),
                            msg_seq,
                            writer.seq != writer.csq,
                        ));

                        debug!(sid, "rsp: {:?}", response_message);
                        let mut data = Vec::with_capacity(1024);
                        response_message.serialize(&mut data);
                        conn.write_data_message(&data).await?;
                    }
                    conn.rfs_stream_mode = false;
                    trace!(sid, "len: {}, buf: {:?}", conn.buffer.len(), conn.buffer.to_vec());
                    return Ok(ConnectionPhase::Data(CoordinateDataHandler::default()));
                }

                self.with_stream_phase_attrs();
            }
            StreamPhase::DataAttrs => {
                if message.len() != RedoVectorHeader::LEN {
                    return Err(Error::ProtocolError);
                }

                self.data_len = self.data_len.saturating_sub(RedoVectorHeader::LEN);
                debug!(sid, "DataAttrs:data_len: {}", self.data_len);

                // COMP=1
                // { rfsver: 100, rfscmp: 0, piece_sequence: 1, rfssblkn: 1, rfsblkct: 1, rfsbufl: 0, rfsalscn: 140737491886500, rfsalost: 1248524394 }
                // { rfsver: 100, rfscmp: 1, piece_sequence: 1, rfssblkn: 2, rfsblkct: 2048, rfsbufl: 167073, rfsalscn: 140737491886500, rfsalost: 1248524394 }

                // COMP=0
                // { rfsver: 100, rfscmp: 0, piece_sequence: 1, rfssblkn: 1, rfsblkct: 1, rfsbufl: 0, rfsalscn: 140737491887671, rfsalost: 1248524901 }
                // { rfsver: 100, rfscmp: 0, piece_sequence: 1, rfssblkn: 2, rfsblkct: 2048, rfsbufl: 0, rfsalscn: 140737491887671, rfsalost: 1248524901 }

                let vhr = RedoVectorHeader::deserialize(ctx, buf)?;
                debug!(sid, "vhr: {:?}", vhr);

                if let Some(writer) = conn.writer_mut() {
                    writer.comp = *vhr.rfscmp == 1;
                    let bufl = if writer.comp {
                        *vhr.rfsbufl
                    } else {
                        *vhr.rfsblkct * writer.block_size
                    };
                    // 小包
                    writer.with_buffer_length(bufl as usize);
                    writer.update_current_blocks(*vhr.rfsblkct, *vhr.rfssblkn);
                }

                if self.data_len == 0 {
                    self.with_stream_phase_dd();
                } else {
                    self.with_stream_phase_data();
                }
            }
            StreamPhase::Data => {
                if let Some(writer) = conn.writer_mut() {
                    if self.use_long_descriptor {
                        // 更新缓冲区大小
                        writer.with_buffer_length(message.len());
                    }

                    let (is_fill, remaining_len) = writer.write(&message).await?;
                    if is_fill {
                        // true  remaining_data_len>0: 剩余多少字节
                        // true  remaining_data_len=0: 全部用完
                        // false remaining_data_len>0: 不存在该场景
                        // false remaining_data_len=0: 全部用完
                        if remaining_len > 0 {
                            debug!(sid, "data fill, remaining_len: {:?}", message.len().saturating_sub(remaining_len));
                        } else {
                            debug!(sid, "data fill, all");
                        }
                        // 是否结束
                        if conn.reader.dd().is_last() {
                            if self.borrow {
                                debug!(sid, "Stream borrow end, switch to PHASE:DATA....");
                                // 借用结束，需要将流关闭
                                conn.rfs_stream_mode = false;
                                return Ok(ConnectionPhase::Data(CoordinateDataHandler::default()));
                            }
                            debug!(sid, "Switch to dd....");
                            self.with_stream_phase_dd();
                            conn.reader.end_of_rfs_stream_data = true;
                        }
                    }
                }
                self.data_len = self.data_len.saturating_sub(message.len());
                debug!(sid, "Data:data_len: {}", self.data_len);
            }
        }

        // StreamPhase::Data
        Ok(ConnectionPhase::RFS(self))
    }
}

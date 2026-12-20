use oracle_common::{
    consts::ProtoVersion,
    packets::{
        PacketContext,
        data::{
            function::rfs::RFSMessage,
            rfx::{ParameterRFXMessage, RfxMode},
        },
    },
};
use tokio::io::AsyncWrite;

use crate::{
    debug, debug_with_ss,
    error::{Error, Result},
    info_with_ss,
    orad::{
        conn::Connection,
        handle::{
            ConnectionPhase, RFSHandler,
            data::CoordinateDataHandler,
            rfs::{RFSStreamHandler, StreamPhase, is_stream_mode, is_sync_mode},
        },
    },
};

#[derive(Debug, Default)]
pub struct RFSWriteHandler;

// impl RFSWriteHandler {
//     pub async fn write(&self, conn: &mut Connection<impl AsyncWrite + Unpin>, data: &[u8]) -> Result<ConnectionPhase> {
//         let mut bufl = conn.rfs_buffer_len.unwrap_or_default();
//         if let Some(writer) = conn.writer_mut() {
//             bufl = bufl.saturating_sub(data.len());

//             // true  written_bytes>0: 已用多少字节
//             // true  written_bytes=0: 全部用完
//             // false written_bytes>0: 不存在该场景
//             // false written_bytes=0: 全部用完
//             let (is_fill, written_bytes) = writer.write(&data).await?;
//             if is_fill {
//                 if written_bytes < data.len() {
//                     let footer = &data[written_bytes..];
//                     let
//                     deserialize_rfs_footer(ctx, buf, rfsgdbnl, rfsarbl, rfspdbunl, rfscinaml, rfspdbun, rfsciname, rfsgdbn, rfsarb, rfsic)
//                     debug!(conn.session_id(), "footer: {:?}", &data[written_bytes..]);
//                 } else {
//                     debug!(conn.session_id(), "footer: NO");
//                 }
//             }
//         }
//         if bufl == 0 {
//             conn.rfs_buffer_len = None;
//         }
//         Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
//     }
// }

impl RFSHandler for RFSWriteHandler {
    fn build_response_message<'a>(
        &self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        message: &RFSMessage<'a>,
        ctx: PacketContext,
        mode: oracle_common::packets::data::rfx::RfxMode<'a>,
    ) -> oracle_common::packets::data::rfx::ParameterRFXMessage<'a> {
        ParameterRFXMessage::new(
            mode,
            ctx,
            conn.dgid(),
            0,
            0xa1130,
            message.rfsarb,
            message.rfsic,
            conn.next_seq(),
            message.rfsseq != message.rfscsq,
        )
    }

    // [ RFSWRITE + BLOCK1...BLOCKn ]
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: RFSMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);
        let is_sync_mode = is_sync_mode(*message.rfsflag);
        let mut is_stream_mode = is_stream_mode(*message.rfsflag);

        // 同步或异步
        let mut is_sync = if ctx.version() <= ProtoVersion::VERSION_10G {
            // 10G 异步也不采用流式
            is_stream_mode = false;
            conn.rfs_message_len = Some(380);
            true
        } else {
            // 11G+会采用流式，所以如果是归档的话，需要采用流式。
            is_sync_mode && message.rfsseq == message.rfscsq
        };
        debug!(sid, "is_sync_mode: {:?}, is_sync(calc): {}", is_sync_mode, is_sync);
        conn.rfs_mode = Some(*message.rfsmod);

        let bufl = *message.rfsbufl as usize;
        if *message.rfsbufl > 0 {
            // 第一种情况，Write包夹带着数据
            // 写入数据
            if let Some(writer) = conn.writer_mut() {
                writer.with_buffer_length(bufl);
                writer.update_current_blocks(*message.rfsblkct, *message.rfssblkn);
                writer.comp = message.rfscmp.map(|v| *v) == Some(1);

                if let Some(data) = &message.piggyback_data {
                    // 超大包，需要回退至data合并
                    // RFSWrite + DATA + DATA + DATA...footer
                    if message.is_long_blocks {
                        conn.rfs_buffer_len = Some(bufl);
                        return Err(Error::RFSWriteLongWarn);
                    }
                    writer.write(&data.0).await?;
                }
                is_sync = true;
            }
        }

        if is_sync {
            conn.rfs_buffer_len = None;
            if conn.rfs_message_len.is_none() {
                conn.rfs_message_len = Some(message.message_len.saturating_sub(*message.rfsbufl as usize));
            }
            self.response(conn, sid, &message, ctx, RfxMode::Write { is_sync }).await?;
        }

        conn.rfs_stream_mode = !is_sync || is_stream_mode;
        if conn.rfs_stream_mode {
            info_with_ss!(sid, *message.rfsthrd, *message.rfsseq, "Stream open.");
            return Ok(ConnectionPhase::RFS(RFSStreamHandler::new(
                StreamPhase::DataDescribe,
                is_sync && is_stream_mode,
            )));
        }

        debug_with_ss!(sid, *message.rfsthrd, *message.rfsseq, "Redo sync context.");
        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

use oracle_common::{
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
    debug,
    error::{Error, Result},
    info_with_ss,
    orad::{
        conn::Connection,
        handle::{
            ConnectionPhase, RFSHandler,
            data::CoordinateDataHandler,
            rfs::{is_sync_mode, to_cmp_string},
        },
        inst::GapManager,
        percentage,
    },
    warn_with_ss,
};

#[derive(Debug, Default)]
pub struct RFSCloseHandler;

impl RFSHandler for RFSCloseHandler {
    fn build_response_message<'a>(
        &self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        message: &RFSMessage<'a>,
        ctx: PacketContext,
        mode: RfxMode<'a>,
    ) -> ParameterRFXMessage<'a> {
        ParameterRFXMessage::new(
            mode,
            ctx,
            conn.dgid(),
            0,
            0x21030,
            message.rfsarb,
            message.rfsic,
            conn.next_seq(),
            message.rfsseq != message.rfscsq,
        )
    }
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: RFSMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);

        let Some(mut writer) = conn.take_writer() else {
            return Err(Error::ViolatedProtocolError {
                expected: "`File Writer`".to_string(),
                actual: format!("None"),
            }
            .into());
        };

        // 这个判断可能不是准：如果日志切换很频繁，则那个判断就可能不对
        if !writer.is_arc() {
            let next_scn = message.rfsanscn.unwrap_or(message.rfsanscn6);
            writer
                .update_header_if_need(*message.rfsalbct, next_scn, *message.rfsalnst, ctx)
                .await?;
        }
        writer.readonly_on_close_if_need().await?;

        let is_sync = is_sync_mode(*message.rfsflag);

        // file header + blocks
        let block_size = writer.block_size;
        let file_size = block_size.saturating_mul(*message.rfsalbct + 1) as f64;

        writer.speed_timer.add_elapsed_with_start();
        let elapsed = writer.speed_timer.elapsed();

        let secs = elapsed.as_nanos().max(1) as f64 / 1e9;
        let speed = (file_size / secs) / 1048576.0;
        let write_file_size = writer.file_size();
        debug!(sid, "write_file_size: {}", write_file_size);
        if file_size != write_file_size {
            // 数据不对
            warn_with_ss!(
                sid,
                *message.rfsthrd,
                *message.rfsseq,
                "CPID:{} ARC:{} WBLKS:{} BLKCT:{} SYN:{} CMP:{} SIZ:{} ELAPSED:{:.2}s SPEED:{:.2}MB/s",
                *message.rfscpid,
                if writer.is_arc() { 1 } else { 0 },
                writer.total_blocks(),
                *message.rfsalbct + 1,
                if is_sync { 1 } else { 0 },
                to_cmp_string(message.rfscmp.and_then(|s| Some(*s))),
                file_size,
                secs,
                speed,
            );
        } else {
            info_with_ss!(
                sid,
                *message.rfsthrd,
                *message.rfsseq,
                "CPID:{} ARC:{} WBLKS:{} BLKCT:{} SYN:{} CMP:{} SIZ:{} ELAPSED:{:.2}s SPEED:{:.2}MB/s",
                *message.rfscpid,
                if writer.is_arc() { 1 } else { 0 },
                writer.total_blocks(),
                *message.rfsalbct + 1,
                if is_sync { 1 } else { 0 },
                to_cmp_string(message.rfscmp.and_then(|s| Some(*s))),
                file_size,
                secs,
                speed,
            );
        }

        // RC
        // Resource Consumption
        let net_read = percentage(writer.net_read_timer.elapsed().as_secs_f64(), secs);
        let net_write = percentage(writer.net_write_timer.elapsed().as_secs_f64(), secs);
        let io_write = percentage(writer.io_write_timer.elapsed().as_secs_f64(), secs);
        let decompressed = percentage(writer.comp_decoder.elapsed().as_secs_f64(), secs);
        info_with_ss!(
            sid,
            *message.rfsthrd,
            *message.rfsseq,
            "CPID:{} ARC:{} SYN:{} CMP:{} ELAPSED:{:.2}s NETRE:{:.2}% NETWR:{:.2}% IO:{:.2}% DEC:{:.2}%",
            *message.rfscpid,
            if writer.is_arc() { 1 } else { 0 },
            if is_sync { 1 } else { 0 },
            to_cmp_string(message.rfscmp.and_then(|s| Some(*s))),
            secs,
            if net_read == 100.0 {
                100.0 - io_write - decompressed - net_write
            } else {
                net_read
            },
            net_write,
            io_write,
            decompressed,
        );
        self.response(conn, sid, &message, ctx, RfxMode::Close { is_sync }).await?;
        conn.rfs_mode = Some(*message.rfsmod);

        // 跨线程更新
        GapManager::new(conn.dgid(), sid, *message.rfsthrd)
            .update_instance_status_after_rfs_close(*message.rfsseq, file_size as u64)
            .await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

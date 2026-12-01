use std::path::Path;

use oracle_common::packets::{
    PacketContext,
    data::{
        function::rfs::RFSMessage,
        rfx::{ParameterRFXMessage, RfxMode},
    },
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::{Error, Result},
    info,
    orad::{
        conn::Connection,
        handle::{ConnectionPhase, RFSHandler, data::CoordinateDataHandler, rfs::update_instance_status},
        inst::{GapManager, Interval},
        io::common::read_fal_file,
    },
};

// 读取FAL文件，可以通过文件配置拉取的归档范围
async fn read_fal_file_if_exists(
    thrd: u16,
    source_dbi: u32,
    service_name: &str,
    file_name: &mut String,
    renamed_file_name: &mut String,
) -> Result<(Option<u32>, Option<u32>)> {
    read_fal_file(service_name, source_dbi, file_name, renamed_file_name, |buf| {
        for line in String::from_utf8_lossy(&buf).lines() {
            // 过滤掉注释
            if line.starts_with("#") || line.starts_with(";") || line.starts_with("--") || line.starts_with("!") {
                continue;
            }
            if let Some((s_thrd, seq)) = line.split_once(":") {
                if thrd != s_thrd.trim().parse::<u16>().map_err(|_| Error::FALFileFormatError)? {
                    continue;
                }
                if let Some((lsq, hsq)) = seq.split_once(":") {
                    return Ok((
                        lsq.trim().parse::<u32>().ok(),
                        hsq.trim().parse::<u32>().ok(),
                    ));
                } else {
                    return Ok((seq.trim().parse::<u32>().ok(), None));
                }
            } else {
                return Err(Error::FALFileFormatError);
            }
        }
        Ok((None, None))
    })
    .await
}

/// 如果只有Ping，无另一个RFS会话，则说明主库没有打开archivelog。<<<<<
/// 优化方案：通过判断状态信息，判断另一个线程是否有在接收日志。
#[derive(Debug, Default)]
pub struct RFSPingHandler {
    gap_mgr: GapManager,
}

impl RFSPingHandler {
    pub fn new(dgid: u32, sid: u32, thrd: u16) -> Self {
        Self {
            gap_mgr: GapManager::new(dgid, sid, thrd),
        }
    }
}

impl RFSHandler for RFSPingHandler {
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
        let thrd = *message.rfsthrd;

        // 按需查找缺失的归档文件
        // 没有间隙日志，无需获取
        let mut update_lsq_and_hsq = false;
        let mut auto_hsq = false;
        let default_end = (*message.rfscsq).saturating_sub(1);
        let mut fal_intv = self.gap_mgr.get_gap_interval(default_end, &mut auto_hsq);
        debug!(
            sid,
            "process_rfs_ping: fal_intv: {:?}, auto_hsq: {}, default_end: {}", fal_intv, auto_hsq, default_end
        );
        if fal_intv.is_none() {
            let mut file_name = String::with_capacity(128);
            let mut renamed_file_name = String::with_capacity(128);
            let (start_seq, end_seq) =
                read_fal_file_if_exists(thrd, *message.rfsdbi, &conn.client.service_name, &mut file_name, &mut renamed_file_name).await?;
            if let Some(start) = start_seq {
                let end = end_seq.unwrap_or(default_end);
                // 需要更新拉取范围，其他情况不需要更新
                update_lsq_and_hsq = true;
                auto_hsq = end_seq.is_none();
                let p = Path::new(&file_name);
                let name = p.file_name().unwrap_or_default().display();
                let dir = p.parent().and_then(|s| s.to_str()).unwrap_or_default();
                info!(sid, "THREAD:{} Read interim FAL file {}, dir: {}", thrd, name, dir);
                info!(
                    sid,
                    "THREAD:{} Interim FAL Interval [{}, {}{}]",
                    thrd,
                    start,
                    end,
                    if auto_hsq { "(AUTO)" } else { "" }
                );
                info!(
                    sid,
                    "THREAD:{} Interim FAL file renamed {} to {}, dir: {}",
                    thrd,
                    name,
                    Path::new(&renamed_file_name).file_name().unwrap_or_default().display(),
                    dir
                );
                fal_intv = Some(Interval::new(start, end))
            }
        } else {
            // hsq未设置，自适应
            if auto_hsq {
                update_lsq_and_hsq = true;
            }
        }

        update_instance_status(&message, conn, true, fal_intv.is_some(), update_lsq_and_hsq, fal_intv, "RFSPING").await?;

        let having_gap = fal_intv.is_some();
        let intv = fal_intv.unwrap_or_default();
        let lsq = intv.start();
        let hsq = intv.end();

        // 打印开始信息
        if having_gap {
            let gdbn = &conn.client.service_name;
            let rfsgdbn = message.rfsgdbn.clone().unwrap_or_default();
            let pgdbn = rfsgdbn.as_str().to_string();
            let resetlogs_id = match &message.rfsarb {
                Some(v) => *v.icrlc,
                None => 0,
            };
            info!(
                sid,
                "Begin FAL archive (dbid {} branch {} thread {} sequence {}-{}{} {}->{})",
                *message.rfsdbi,
                resetlogs_id,
                thrd,
                lsq,
                hsq,
                if auto_hsq { " (AUTO)" } else { "" },
                gdbn,
                pgdbn
            );
        }

        self.response(
            conn,
            sid,
            &message,
            ctx,
            RfxMode::Ping {
                having_gap,
                gapdbi: *message.rfsdbi,
                gapthrd: thrd as u32,
                gaplsq: lsq,
                gaphsq: hsq,
            },
        )
        .await?;
        conn.rfs_mode = Some(*message.rfsmod);

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

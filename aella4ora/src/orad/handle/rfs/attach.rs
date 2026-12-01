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
    error::Result,
    orad::{
        conn::Connection,
        handle::{ConnectionPhase, RFSHandler, data::CoordinateDataHandler},
    },
};

#[derive(Debug, Default)]
pub struct RFSAttachHandler;

impl RFSHandler for RFSAttachHandler {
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
            0xa1130,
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

        self.response(conn, sid, &message, ctx, RfxMode::Attch).await?;
        conn.client.pid = *message.rfscpid;
        conn.rfs_mode = Some(*message.rfsmod);

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

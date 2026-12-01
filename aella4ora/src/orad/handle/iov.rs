use bytes::BufMut;
use oracle_common::{consts::MessageType, io::MySerialize, packets::{PacketContext, data::{iov::IoVectorMessage, piggyback::CloseCursorsMessage}}};
use tokio::io::AsyncWrite;

use crate::{
    debug, error::Result, orad::{conn::Connection, handle::{ConnectionPhase, data::CoordinateDataHandler}},
};

#[derive(Debug, Default)]
pub struct IoVectorHandler;

impl IoVectorHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: IoVectorMessage<'_>,
        _ctx: PacketContext,
    ) -> Result<ConnectionPhase> {

        debug!(sid, "message: {:?}", message);
        // 17 105

        let ccm = CloseCursorsMessage::new();
        let mut buf = Vec::with_capacity(64);
        buf.put_u8(MessageType::Piggyback as u8);
        ccm.serialize(&mut buf);

        conn.write_data_message(&buf).await?;

        Ok(ConnectionPhase::Data(CoordinateDataHandler::default()))
    }
}

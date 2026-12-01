use oracle_common::{
    consts::PacketType,
    io::MySerialize,
    packets::{PacketContext, PacketHeader, TNSPacket, refuse::RefuseMessage},
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::{Error, Result},
    orad::{conn::Connection, handle::ConnectionPhase},
};

#[derive(Debug, Default)]
pub struct RefuseHandler;

impl RefuseHandler {
    pub async fn handle(self, conn: &mut Connection<impl AsyncWrite + Unpin>, sid: u32, _ctx: PacketContext) -> Result<ConnectionPhase> {
        // 
        let mut buf = Vec::with_capacity(128);
        let packet = RefuseMessage::default();
        debug!(sid, "msg: {:?}", packet);
        let mut data = Vec::with_capacity(128);
        packet.serialize(&mut data);
        let header = PacketHeader::with_length(PacketType::Refuse, 0, conn.is_large_sdu());
        let tns_packet = TNSPacket::new(header, Some(data));
        tns_packet.serialize(&mut buf);
        conn.write(&buf).await?;
        Err(Error::Eof)
    }
}

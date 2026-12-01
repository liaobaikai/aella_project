use oracle_common::{
    io::{MyDeserialize, ParseBuf}, packets::{
        PacketContext, data::{
            function::FunctionMessage, piggyback::{CloseCursorsMessage, PacketData, PiggybackMessage, SessionSwitchingMessage},
        },
    },
};
use tokio::io::AsyncWrite;

use crate::{
    debug, error::Result, orad::{
        conn::Connection, handle::{ConnectionPhase, FunctionHandler, PiggybackHandler, data::CoordinateDataHandler, function::CoordinateFunctionHandler},
    },
};

/// Piggyback function
#[derive(Debug, Default)]
pub struct CoordinatePiggybackHandler;

impl PiggybackHandler for CoordinatePiggybackHandler {
    async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: PiggybackMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);
        match message.read_data(ctx)? {
            PacketData::CloseCursors(message) => CloseCursorsHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::SessionSwitching(message) => SessionSwitchingHandler::default().handle(conn, sid, message, ctx).await,
            _ => Ok(ConnectionPhase::Data(CoordinateDataHandler::default())),
        }
    }
}

/// Piggyback function
#[derive(Debug, Default)]
pub struct SessionSwitchingHandler;

impl SessionSwitchingHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: SessionSwitchingMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);
        let function_message = FunctionMessage::deserialize(ctx, &mut ParseBuf(&message.data.0))?;
        CoordinateFunctionHandler::default().handle(conn, sid, function_message, ctx).await
    }
}


/// Piggyback function
#[derive(Debug, Default)]
pub struct CloseCursorsHandler;

impl CloseCursorsHandler {
    pub async fn handle(
        self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        message: CloseCursorsMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: {:?}", message);
        conn.is_close_cursors = true;
        let function_message = FunctionMessage::deserialize(ctx, &mut ParseBuf(&message.data.0))?;
        CoordinateFunctionHandler::default().handle(conn, sid, function_message, ctx).await
    }
}

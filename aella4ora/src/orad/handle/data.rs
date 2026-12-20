use oracle_common::{
    flags::DataFlags,
    io::ParseBuf,
    packets::{
        PacketContext,
        data::{DataMessage, PacketData, function::rfs::RFSMod},
    },
    raw::{RawInt, int::LeU32},
};
use tokio::io::AsyncWrite;

use crate::{
    debug,
    error::{Error, Result},
    orad::{
        conn::Connection,
        global_locks::PENDING_SHUTDOWN_USER_SID,
        handle::{
            ConnectionPhase, DataHandler, FunctionHandler, PiggybackHandler, function::CoordinateFunctionHandler, iov::IoVectorHandler,
            piggyback::CoordinatePiggybackHandler,
        },
    },
};

// Data Message
#[derive(Debug, Default)]
pub struct CoordinateDataHandler {
    // 包的大小，这个用于RFS分包的情况下，计算整个大包的大小
    data: Option<Vec<u8>>,
    expected_data_size: usize,
}

impl DataHandler for CoordinateDataHandler {
    async fn handle(
        mut self,
        conn: &mut Connection<impl AsyncWrite + Unpin>,
        sid: u32,
        mut packet: DataMessage<'_>,
        ctx: PacketContext,
    ) -> Result<ConnectionPhase> {
        debug!(sid, "msg: Data, flags: {}", packet.data_flags.0);

        if packet.data_flags.get().contains(DataFlags::EOF) {
            if let Some(session) = conn.session_mut()
                && session.logoff
            {
                if let Some(_shutdown_mode) = conn.shutdown_mode {
                    // 退出程序，标记退出
                    let mut lock = PENDING_SHUTDOWN_USER_SID.write();
                    *lock = sid;
                }
                return Err(Error::Logoff);
            }
            return Err(Error::Eof);
        }

        // ========================= RFSWrite 预处理 =====================================
        // 同步模式(SYNC)下的 RFSWrite
        if let Some(RFSMod::Write) = conn.rfs_mode {
            // 这种情况做特殊处理，整个包都是数据
            if let Some(data) = &mut self.data {
                let remaining_data_len = self.expected_data_size.saturating_sub(data.len());
                // 填充多少字节
                let packet_data = packet.data();
                let packet_data_len = packet_data.len();
                let is_fill = packet_data_len >= remaining_data_len;
                // if is_fill {
                //     data.extend_from_slice(&packet_data[..remaining_data_len]);
                //     if packet_data_len > remaining_data_len {
                //         // 基本上不会进来
                //         warn!(sid, "Data Corruption: {:?}", &packet_data[remaining_data_len..]);
                //     }
                // } else {
                data.extend_from_slice(packet_data);
                // }
                debug!(
                    sid,
                    "data_size: {}, buff_len: {}, is_fill: {}",
                    self.expected_data_size,
                    data.len(),
                    is_fill
                );
                if !is_fill {
                    return Ok(ConnectionPhase::Data(self));
                }
                packet = DataMessage::new(data);
            } else if let Some(rfs_message_len) = conn.rfs_message_len {
                // 预计算长度是否满足
                // 3 + 4 + 2 +4 + 2 + 4 + 8 + 4
                // 获取bufl的长度
                let buffer_length = {
                    let buf = &mut ParseBuf(packet.data());
                    buf.skip(27)?;
                    let rfsbufl: RawInt<LeU32> = buf.parse_checked(())?;
                    *rfsbufl as usize
                };
                if buffer_length > 0 {
                    // 3B: MessageType(1B) + FunctionCode(1B) + Seq_num(1B)
                    // expected_data_size: 3B + RFS_MESSAGE_LEN(BASE_LEN + FOOTER_LEN) + BUFFER_LENGTH
                    let expected_data_size = 3 + rfs_message_len + buffer_length as usize;
                    debug!(
                        sid,
                        "rfs_message_len: {}, buffer_length: {}, data_size: {}", rfs_message_len, buffer_length, expected_data_size
                    );
                    if packet.data().len() < expected_data_size {
                        self.expected_data_size = expected_data_size;
                        let mut data = packet.data().to_vec();
                        data.reserve(expected_data_size);
                        self.data = Some(data);
                        debug!(sid, "data_size: {} too short", expected_data_size);
                        return Ok(ConnectionPhase::Data(self));
                    }
                }
            }
        }
        // ========================= RFSWrite 预处理完成 =====================================
        // 是否大数据包
        let mut is_long_block_flag = false;
        match packet.read_data(ctx)? {
            PacketData::IoVector(message) => return IoVectorHandler::default().handle(conn, sid, message, ctx).await,
            PacketData::Function(message) => {
                let result = CoordinateFunctionHandler::default().handle(conn, sid, message, ctx).await;
                is_long_block_flag = match result {
                    Err(Error::RFSWriteLongWarn) if let Some(RFSMod::Write) = conn.rfs_mode => true,
                    _ => return result,
                };
            }
            PacketData::Piggyback(message) => {
                let result = CoordinatePiggybackHandler::default().handle(conn, sid, message, ctx).await;
                is_long_block_flag = match result {
                    Err(Error::RFSWriteLongWarn) if let Some(RFSMod::Write) = conn.rfs_mode => true,
                    _ => return result,
                };
            }
            _ => {}
        }

        if is_long_block_flag {
            if let Some(rfs_message_len) = conn.rfs_message_len {
                let buffer_length = conn.rfs_buffer_len.unwrap_or_default();
                if buffer_length > 0 {
                    let expected_data_size = 3 + rfs_message_len + buffer_length;
                    self.expected_data_size = expected_data_size;
                    let mut data = packet.data().to_vec();
                    data.reserve(expected_data_size);
                    self.data = Some(data);
                    debug!(sid, "RFSWriteLongWarn: data_size: {} too short", expected_data_size);
                    debug!(
                        sid,
                        "rfs_message_len: {}, buffer_length: {}, data_size: {}", rfs_message_len, buffer_length, expected_data_size
                    );
                }
            }
        }
        Ok(ConnectionPhase::Data(self))
    }
}

use bytes::BytesMut;
use oracle_common::{
    io::ParseBuf,
    packets::{Message, PacketHeader, TNSPacket},
};

use crate::{
    debug,
    error::Result,
    orad::{get_packet_len, split_to},
};

#[derive(Debug, Default)]
pub struct DataDescriptor {
    inner: Vec<u32>,
    ptr: usize,
    is_initialized: bool,
}

impl DataDescriptor {
    pub fn with_data(&mut self, data: Vec<u32>) {
        self.inner = data;
        self.ptr = 0;
        self.is_initialized = true;
    }

    pub fn has_next(&self) -> bool {
        self.is_initialized && self.ptr < self.inner.len()
    }

    pub fn current(&self) -> Option<u32> {
        if self.has_next() { Some(self.inner[self.ptr]) } else { None }
    }

    pub fn next(&mut self) -> Option<u32> {
        let v = self.current();
        self.ptr = self.ptr.saturating_add(1);
        v
    }

    pub fn prev(&mut self) -> Option<u32> {
        self.ptr = self.ptr.saturating_sub(1);
        self.current()
    }

    pub fn is_last(&self) -> bool {
        self.is_initialized && self.ptr == self.inner.len()
    }
}

#[derive(Debug)]
pub struct MessageReader {
    sess_id: u32,
    // large session data unit?
    pub large_sdu: bool,
    // 收到0x21
    pub urgent: bool,

    // DataDescriptor Chunk size, 主要用于RFS的 arch 模式下的大数据包分段
    pub dd: DataDescriptor,

    // 请求包是否结束
    end_of_request: bool,

    // 标记流数据是否结束
    pub end_of_rfs_stream_data: bool,
}

impl MessageReader {
    pub fn new(sess_id: u32) -> Self {
        Self {
            dd: DataDescriptor::default(),
            sess_id,
            large_sdu: false,
            urgent: false,
            end_of_request: false,
            end_of_rfs_stream_data: false,
        }
    }

    pub fn with_dd_data(&mut self, data: Vec<u32>) {
        self.dd.with_data(data);
        self.end_of_rfs_stream_data = false;
    }

    pub fn dd(&self) -> &DataDescriptor {
        &self.dd
    }

    // 只有解析完成才返回？不解析完返回None
    // urgent=true，则代表明确可能会有!
    pub async fn read(&mut self, rfs_stream_mode: bool, buf: &mut BytesMut) -> Result<Option<Message>> {
        if self.end_of_request {
            self.end_of_request = false;
        }

        // 分段
        let packet_size = match self.dd.next() {
            // RFS Packet
            Some(chunk_size) => chunk_size as usize,
            None => {
                // Urgent
                if buf == "!" || (self.urgent && buf.starts_with(&[0x21])) {
                    1
                } else {
                    // 正常的包
                    self.urgent = false;
                    // TNS Packet
                    if buf.len() < 8 {
                        debug!(
                            self.sess_id,
                            "packet too short: expected at least 8 bytes, got {}, combo next packet...",
                            buf.len()
                        );
                        return Ok(None);
                    }
                    get_packet_len(self.large_sdu, &buf)?
                }
            }
        };

        let raw = match split_to(buf, packet_size) {
            Ok(bytes) => bytes.freeze(),
            Err(_) => {
                // 如果data结束的话，下一个包应该是 DD
                if rfs_stream_mode && !self.end_of_rfs_stream_data {
                    // 回退到上一个dd_chunk_size
                    let _ = self.dd.prev();
                }
                debug!(
                    self.sess_id,
                    "packet too short: expected at least {} bytes, got {}, combo next packet...",
                    packet_size,
                    buf.len()
                );
                return Ok(None);
            }
        };

        self.end_of_request = true;

        if self.urgent {
            self.urgent = false;
            return Ok(Some(Message::Urgent));
        } else if rfs_stream_mode {
            return Ok(Some(Message::Stream(raw)));
        }

        let buf = &mut ParseBuf(&raw);
        Ok(Some(Message::Normal(TNSPacket::new(
            buf.parse_checked::<PacketHeader>(self.large_sdu)?,
            Some(buf.0.to_vec()),
        ))))
    }
}

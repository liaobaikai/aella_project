use std::borrow::Cow;

use bytes::BufMut;
use mysql_async::binlog::{EventFlags, events::BinlogEventHeader};
use mysql_common::{
    misc::raw::{RawBytes, RawInt, bytes::EofBytes, int::LeU64},
    proto::MySerialize,
};


// #[allow(unused)]
// https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/fake-gtid_list-event
// pub struct FakeGtidListEvent<'a>(FakeRotateEvent<'a>);

#[allow(unused)]
// https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/fake-rotate_event
pub struct FakeRotateEvent<'a> {
    header: BinlogEventHeader,
    // post-header
    /// Only available if binlog version > 1 (zero otherwise).
    position: RawInt<LeU64>,
    // payload
    /// Name of the next binlog.
    name: RawBytes<'a, EofBytes>,
    // 是否需半同步复制的魔术字符
    semi_sync: bool,
    checksum: bool
}

#[allow(unused)]
impl<'a> FakeRotateEvent<'a> {
    const OK: u8 = 0;
    const MAGIC_NUM: u8 = 0xef;
    const NEED_ACK: u8 = 0;
    pub fn new(
        name: impl Into<Cow<'a, [u8]>>,
        pos: u64,
        server_id: u32,
        checksum: bool,
        semi_sync: bool,
    ) -> Self {
        let name = RawBytes::new(name);
        let event_size = BinlogEventHeader::LEN + 8 + name.len() + if checksum { 4 } else { 0 };

        let header = BinlogEventHeader::new(
            0,
            mysql_async::binlog::EventType::ROTATE_EVENT,
            server_id,
            event_size as u32,
            0,
            EventFlags::LOG_EVENT_ARTIFICIAL_F,
        );

        Self {
            header,
            position: RawInt::new(pos),
            name,
            semi_sync,
            checksum
        }
    }

    /// Sets the `position` field value.
    pub fn with_position(mut self, position: u64) -> Self {
        self.position = RawInt::new(position);
        self
    }

    /// Sets the `name` field value.
    pub fn with_name(mut self, name: impl Into<Cow<'a, [u8]>>) -> Self {
        self.name = RawBytes::new(name);
        self
    }

    /// Returns the position within the binary log to rotate to.
    pub fn position(&self) -> u64 {
        self.position.0
    }

    /// Returns raw name of the binlog to rotate to.
    pub fn name_raw(&'a self) -> &'a [u8] {
        self.name.as_bytes()
    }

    /// Returns name of the binlog to rotate to as a string (lossy converted).
    pub fn name(&'a self) -> Cow<'a, str> {
        self.name.as_str()
    }

    /// Returns true if it's a fake [`RotateEvent`] (its log postion is `0`).
    pub fn is_fake(&self) -> bool {
        self.position() == 0
    }
}

impl<'a> MySerialize for FakeRotateEvent<'a> {
    fn serialize(&self, buf: &mut Vec<u8>) {
        buf.put_u8(Self::OK);
        if self.semi_sync {
            buf.put_u8(Self::MAGIC_NUM);
            buf.put_u8(Self::NEED_ACK);
        }
        self.header.serialize(&mut *buf);
        self.position.serialize(&mut *buf);
        self.name.serialize(&mut *buf);
        if self.checksum {
            let mut hasher = crc32fast::Hasher::new();
            let mut crc_buf = Vec::new();
            self.header.serialize(&mut crc_buf);
            self.position.serialize(&mut crc_buf);
            self.name.serialize(&mut crc_buf);
            hasher.update(&crc_buf);
            buf.put_u32_le(hasher.finalize().to_le());
        }
    }
}

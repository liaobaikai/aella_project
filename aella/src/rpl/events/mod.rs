use std::{borrow::Cow, io, str::FromStr};

use anyhow::Result;
use bytes::BufMut;
use mysql_async::binlog::EventFlags;
use mysql_common::{
    io::ParseBuf,
    misc::raw::{
        RawBytes, RawFlags, RawInt,
        bytes::EofBytes,
        int::{LeU16, LeU32, LeU64},
    },
    proto::{MyDeserialize, MySerialize},
};

use crate::packets::Sid;

pub mod fake_events;
pub mod gtid_event;

// MariaDB FORMAT_DESCRIPTION_EVENT的事件长度
// 直接写死，可以通过自定义，但是没必要，都是固定的。
#[allow(unused)]
pub static MA_FDE_EVENT_TYPE_HEADER_LENGTHS: [u8; 171] = [
    56, 13, 0, 8, 0, 18, 0, 4, 4, 4, 4, 18, 0, 0, 228, 0, 4, 26, 8, 0, 0, 0, 8, 8, 8, 2, 0, 0, 0,
    10, 10, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 4, 19, 4, 0, 13, 8, 8, 8, 10, 10, 10,
];

// pub struct EventOptions {
//     semi_sync: bool,
//     need_ack: bool,
//     checksum: bool
// }

pub struct HeartbeatEvent<'a> {
    filename: RawBytes<'a, EofBytes>,
}

impl<'a> HeartbeatEvent<'a> {
    pub fn new(name: impl Into<Cow<'a, [u8]>>) -> Self {
        Self {
            filename: RawBytes::new(name),
        }
    }
}

impl<'a> MySerialize for HeartbeatEvent<'a> {
    fn serialize(&self, buf: &mut Vec<u8>) {
        self.filename.serialize(&mut *buf);
    }
}

#[derive(Debug, Clone)]
pub struct PreviousGtidsEvent<'a> {
    // sql/rpl_gtid_set.cc: add_gtid_encoding
    sid_count: RawInt<LeU64>,
    sid_list: Vec<Sid<'a>>,
}

#[allow(unused)]
impl<'a> PreviousGtidsEvent<'a> {
    pub fn new(sids: Vec<Sid<'a>>) -> Self {
        Self {
            sid_count: RawInt::new(sids.len() as u64),
            sid_list: sids,
        }
    }

    pub fn sid_list(&self) -> Vec<Sid<'a>> {
        self.sid_list.clone()
    }

    pub fn sid_count(&self) -> u64 {
        self.sid_count.0
    }

    pub fn from_str(s: &str) -> Result<Self> {
        let mut sid_count = 0;
        let mut sid_list = Vec::new();
        for gtid in s.split_terminator(",") {
            sid_count += 1;
            sid_list.push(Sid::from_str(
                gtid.trim_start_matches("\n").trim_end_matches("\n").trim(),
            )?);
        }

        Ok(Self {
            sid_count: RawInt::new(sid_count),
            sid_list,
        })
    }

    pub fn to_string(&self) -> String {
        let mut sids = String::new();
        for (i, sid) in self.sid_list.iter().enumerate() {
            if i > 0 {
                sids.push_str(", ");
            }
            sids.push_str(&uuid::Uuid::from_bytes(sid.uuid()).to_string());
            sids.push_str(":");
            for (x, interval) in sid.intervals().iter().enumerate() {
                if x > 0 {
                    sids.push_str(":");
                }
                let end = interval.end() - 1;
                if interval.start() == end {
                    sids.push_str(&format!("{}", end));
                } else {
                    sids.push_str(&format!("{}-{}", interval.start(), end));
                }
            }
        }
        sids
    }
}

impl<'de> MyDeserialize<'de> for PreviousGtidsEvent<'de> {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let n_sids: RawInt<LeU64> = buf.parse(())?;
        let mut sid_list = Vec::new();
        for _ in 0..*n_sids {
            sid_list.push(Sid::deserialize((), buf)?);
        }

        Ok(Self {
            sid_count: n_sids,
            sid_list,
        })
    }
}

impl<'a> MySerialize for PreviousGtidsEvent<'a> {
    fn serialize(&self, buf: &mut Vec<u8>) {
        self.sid_count.serialize(&mut *buf);
        for item in self.sid_list.iter() {
            item.serialize(&mut *buf);
        }
    }
}

#[derive(Debug)]
pub struct BinlogCheckpointEvent<'a> {
    filename: RawBytes<'a, EofBytes>,
}

#[allow(unused)]
impl<'a> BinlogCheckpointEvent<'a> {

    pub fn new(
        filename: impl Into<Cow<'a, [u8]>>,
    ) -> Self {
        let filename: RawBytes<'a, EofBytes> = RawBytes::new(filename);
        Self {
            filename,
        }
    }

    pub fn filename(&'a self) -> Cow<'a, str> {
        self.filename.as_str()
    }

    pub fn len(&self) -> usize {
        self.filename.len()
    }
}

impl<'a> MySerialize for BinlogCheckpointEvent<'a> {
    fn serialize(&self, buf: &mut Vec<u8>) {
        let len: RawInt<LeU32> = RawInt::new(self.filename.len() as u32);
        len.serialize(&mut *buf);
        self.filename.serialize(&mut *buf);
    }
}

/// The binlog event header starts each event and is 19 bytes long assuming binlog version >= 4.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash)]
pub struct BinlogEventHeader {
    /// Seconds since unix epoch.
    timestamp: RawInt<LeU32>,
    /// Raw event Type.
    event_type: u8,
    /// Server-id of the originating mysql-server.
    ///
    /// Used to filter out events in circular replication.
    server_id: RawInt<LeU32>,
    /// Size of the event (header, post-header, body).
    event_size: RawInt<LeU32>,
    /// Position of the next event.
    log_pos: RawInt<LeU32>,
    /// Binlog Event Flag.
    ///
    /// This field contains the raw value. Use [`Self::flags()`] to get the actual flags.
    flags: RawFlags<EventFlags, LeU16>,
}

#[allow(unused)]
impl BinlogEventHeader {
    /// Binlog event header length for version >= 4.
    pub const LEN: usize = 19;

    /// Creates a new `BinlogEventHeader`.
    pub fn new(
        timestamp: u32,
        event_type: u8,
        server_id: u32,
        event_size: u32,
        log_pos: u32,
        flags: EventFlags,
    ) -> Self {
        Self {
            timestamp: RawInt::new(timestamp),
            event_type,
            server_id: RawInt::new(server_id),
            event_size: RawInt::new(event_size),
            log_pos: RawInt::new(log_pos),
            flags: RawFlags::new(flags.bits()),
        }
    }

    /// Returns the `timestamp` value.
    ///
    /// `timestamp` is in seconds since unix epoch.
    pub fn timestamp(&self) -> u32 {
        self.timestamp.0
    }

    /// Returns the raw event type.
    pub fn event_type_raw(&self) -> u8 {
        self.event_type
    }

    /// Returns the server Id of the originating mysql-server.
    ///
    /// Used to filter out events in circular replication.
    pub fn server_id(&self) -> u32 {
        self.server_id.0
    }

    /// Returns the size of the event (header, post-header, body).
    pub fn event_size(&self) -> u32 {
        self.event_size.0
    }

    /// Returns the position of the next event.
    pub fn log_pos(&self) -> u32 {
        self.log_pos.0
    }

    pub fn with_log_pos(&mut self, log_pos: u32) {
        self.log_pos = RawInt::new(log_pos)
    }

    /// Returns event flags (unknown bits are truncated).
    pub fn flags(&self) -> EventFlags {
        self.flags.get()
    }

    /// Returns raw event flags (unknown bits are preserved).
    pub fn flags_raw(&self) -> u16 {
        self.flags.0
    }

    /// Returns raw event flags (unknown bits are preserved).
    pub fn remove_log_event_binlog_in_use_f_flags(&mut self) {
        self.flags.0 &= !(EventFlags::LOG_EVENT_BINLOG_IN_USE_F.bits())
    }
}

impl<'de> MyDeserialize<'de> for BinlogEventHeader {
    const SIZE: Option<usize> = Some(Self::LEN);
    type Ctx = ();

    fn deserialize((): Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let mut buf: ParseBuf<'_> = buf.parse_unchecked(Self::LEN)?;
        Ok(Self {
            timestamp: buf.parse_unchecked(())?,
            event_type: buf.eat_u8(),
            server_id: buf.parse_unchecked(())?,
            event_size: buf.parse_unchecked(())?,
            log_pos: buf.parse_unchecked(())?,
            flags: buf.parse_unchecked(())?,
        })
    }
}

impl MySerialize for BinlogEventHeader {
    fn serialize(&self, buf: &mut Vec<u8>) {
        self.timestamp.serialize(&mut *buf);
        buf.put_u8(self.event_type);
        self.server_id.serialize(&mut *buf);
        self.event_size.serialize(&mut *buf);
        self.log_pos.serialize(&mut *buf);
        self.flags.serialize(&mut *buf);
    }
}

#[allow(unused)]
#[cfg(test)]
mod tests {
    use std::{
        io::{self, Read},
        str::FromStr,
    };

    use anyhow::{Result, anyhow};
    use byteorder::{ByteOrder, LittleEndian};
    use bytes::{BufMut, BytesMut};
    use mysql_async::binlog::{
        BinlogChecksumAlg, EventFlags, EventType, Gno,
        events::{BinlogEventFooter, BinlogEventHeader, Event, FormatDescriptionEvent},
    };
    use mysql_common::{
        io::ParseBuf,
        misc::raw::{
            RawInt,
            int::{LeU32, LeU64},
        },
        proto::{MyDeserialize, MySerialize},
    };
    use uuid::Uuid;

    use crate::{
        com::query::select_func::unix_timestamp,
        packets::{GnoInterval, Sid},
        rpl::{
            events::{
                BinlogCheckpointEvent, HeartbeatEvent, MA_FDE_EVENT_TYPE_HEADER_LENGTHS,
                PreviousGtidsEvent, fake_events::FakeRotateEvent,
            },
            ma_dump::RplStartEventWith,
        },
    };

    #[test]
    fn test() {
        //  HEARTBEAT_EVENT:: header: BinlogEventHeader { timestamp: 0, event_type: HEARTBEAT_EVENT, server_id: 1235, event_size: 39, log_pos: 5640, flags: EventFlags(0x0) }
        // 09 17 17:42:50.837 TRACE  34868 aella::rpl::slave:459    : HEARTBEAT_EVENT:: data: [109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]

        // [0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]
        // [0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]
        // [0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]

        // [42, 0, 0, 10, 0, 239, 0, 0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]
        // [42, 0, 0, 11, 0, 239, 0, 0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]
        // [42, 0, 0, 12, 0, 239, 0, 0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]
        // [42, 0, 0, 76, 0, 239, 0, 0, 0, 0, 0, 27, 211, 4, 0, 0, 39, 0, 0, 0, 8, 22, 0, 0, 0, 0, 109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 49, 131, 107, 215, 203]

        // let hb = HeartbeatEvent::new(1235, 5640, "mysql-bin.000001".as_bytes(), true, true);
        // println!("header: {:?}", hb.header);
        // println!("data: {:?}", hb.data);

        // let mut buf = Vec::new();
        // hb.serialize(&mut buf);
        // println!("{:?}", buf);
    }

    #[test]
    fn test_fake_rotate() {
        // from mariadb
        let raw = [
            0, 0, 0, 0, 4, 211, 4, 0, 0, 47, 0, 0, 0, 0, 0, 0, 0, 32, 0, 133, 2, 0, 0, 0, 0, 0, 0,
            109, 121, 115, 113, 108, 45, 98, 105, 110, 46, 48, 48, 48, 48, 48, 50, 142, 11, 182,
            221,
        ];
        // my new
        let fre = FakeRotateEvent::new("mysql-bin.000002".as_bytes(), 645, 1235, true, false);
        let mut buf = Vec::new();
        fre.serialize(&mut buf);
        println!("{:?}", buf);
    }

    #[test]
    fn test_fde() {
        // from mariadb
        let raw = [
            73, 171, 210, 104, 15, 211, 4, 0, 0, 252, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 49, 48, 46,
            51, 46, 51, 57, 45, 77, 97, 114, 105, 97, 68, 66, 45, 49, 58, 49, 48, 46, 51, 46, 51,
            57, 43, 109, 97, 114, 105, 97, 126, 117, 98, 117, 50, 48, 48, 52, 45, 108, 111, 103, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 19, 56, 13, 0, 8, 0, 18, 0, 4, 4, 4, 4, 18, 0, 0, 228, 0,
            4, 26, 8, 0, 0, 0, 8, 8, 8, 2, 0, 0, 0, 10, 10, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            4, 19, 4, 0, 13, 8, 8, 8, 10, 10, 10, 1, 139, 66, 209, 189,
        ];

        let _a = [
            44, 130, 211, 104, 15, 211, 4, 0, 0, 195, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0, 49, 48, 46,
            51, 46, 51, 57, 45, 77, 97, 114, 105, 97, 68, 66, 45, 49, 58, 49, 48, 46, 51, 46, 51,
            57, 43, 109, 97, 114, 105, 97, 126, 117, 98, 117, 50, 48, 48, 52, 45, 108, 111, 103, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 19, 56, 13, 0, 8, 0, 18, 0, 4, 4, 4, 4, 18, 0, 0, 228, 0,
            4, 26, 8, 0, 0, 0, 8, 8, 8, 2, 0, 0, 0, 10, 10, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            4, 19, 4, 0, 13, 8, 8, 8, 10, 10, 10, 1, 114, 124, 152, 74,
        ];
        // 228 + 19 + 4

        // 73, 171, 210, 104, 15, 211, 4, 0, 0, 252, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0
        // 95,  97, 211, 104, 15, 211, 4, 0, 0,  76, 0, 0, 0, 0, 0, 0, 0, 0, 0, 4, 0,

        let data = [
            49, 48, 46, 51, 46, 51, 57, 45, 77, 97, 114, 105, 97, 68, 66, 45, 49, 58, 49, 48, 46,
            51, 46, 51, 57, 43, 109, 97, 114, 105, 97, 126, 117, 98, 117, 50, 48, 48, 52, 45, 108,
            111, 103, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];

        let data = [
            49, 48, 46, 51, 46, 51, 57, 45, 77, 97, 114, 105, 97, 68, 66, 45, 49, 58, 49, 48, 46,
            51, 46, 51, 57, 43, 109, 97, 114, 105, 97, 126, 117, 98, 117, 50, 48, 48, 52, 45, 108,
            111, 103, 0, 0, 0, 0, 0, 0, 0,
        ];

        let fde = FormatDescriptionEvent::new(mysql_async::binlog::BinlogVersion::Version4);
        // let raw = [
        //     0, 0, 0, 0, 15, 211, 4, 0, 0, 76, 0, 0, 0, 0, 1, 0, 0, 32, 0, 4, 0, 49, 48, 46, 51, 46,
        //     51, 57, 45, 77, 97, 114, 105, 97, 68, 66, 45, 49, 58, 49, 48, 46, 51, 46, 51, 57, 43,
        //     109, 97, 114, 105, 97, 126, 117, 98, 117, 50, 48, 48, 52, 45, 108, 111, 103, 0, 0, 0,
        //     0, 0, 0, 0, 178, 95, 211, 104, 19, 231, 237, 169, 32,
        // ];

        let event_type_header = [
            56, 13, 0, 8, 0, 18, 0, 4, 4, 4, 4, 18, 0, 0, 228, 0, 4, 26, 8, 0, 0, 0, 8, 8, 8, 2, 0,
            0, 0, 10, 10, 10,
        ];

        // my new
        let mut footer = BinlogEventFooter::new(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_OFF);
        // if sysvar.binlog_checksum() == "CRC32" {
        footer.set_checksum_enabled(true);
        // }
        // 10.3.39-MariaDB-1:10.3.39+maria~ubu2004-log0000000
        // 10.3.39-MariaDB-1:10.3.39+maria~ubu2004-log
        let _fde = Event::read(&fde, &raw[..]).unwrap();
        println!("{:?}", _fde);

        let _fde_data = _fde.read_event::<FormatDescriptionEvent>().unwrap();
        println!("{:?}", _fde_data);
        println!(
            "get_event_type_header_length::GTID_EVENT::{:?}",
            _fde_data.get_event_type_header_length(EventType::GTID_EVENT)
        );
        println!("{:?}", _fde_data.event_type_header_lengths());

        let mut fde_data_buf = Vec::new();
        // 10.3.39-MariaDB-1:10.3.39+maria~ubu2004-log

        fde.with_server_version(("10.3.39-MariaDB-1:10.3.39+maria~ubu2004-log").as_bytes())
            .with_event_type_header_lengths(&MA_FDE_EVENT_TYPE_HEADER_LENGTHS)
            .with_footer(footer)
            .serialize(&mut fde_data_buf);

        println!(
            "xxxxxxxx: {}",
            usize::from(EventType::GTID_EVENT as u8).saturating_sub(1)
        );

        println!("fde_data_buf: {:?}", fde_data_buf);

        let mut fde_header_buf = Vec::new();
        BinlogEventHeader::new(
            unix_timestamp(),
            EventType::FORMAT_DESCRIPTION_EVENT,
            1235,
            (BinlogEventHeader::LEN + fde_data_buf.len()) as u32,
            0,
            EventFlags::default(),
        )
        .serialize(&mut fde_header_buf);

        let mut fde_data = BytesMut::new();
        fde_data.extend_from_slice(&fde_header_buf);
        fde_data.extend_from_slice(&fde_data_buf);
        fde_data.put_u8(1); // 1: CRC32; 0: NONE
        // 计算Checksum
        // if sysvar.binlog_checksum() == "CRC32" {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&fde_header_buf);
        hasher.update(&fde_data_buf);

        fde_data.put_u32_le(hasher.finalize().to_le());
        // }
        println!("fde_data: {:?}", fde_data.to_vec());

        // let mut buffer = Vec::new();
        // let fde = MaFormatDescriptionEvent::new(
        //     1235,
        //     "10.3.39-MariaDB-1:10.3.39+maria~ubu2004-log".as_bytes(),
        //     false,
        //     true,
        // );
        // fde.serialize(&mut buffer);
        // println!("buffer:: {:?}", buffer);
    }

    #[test]
    fn test3() -> Result<()> {
        // sql/rpl_gtid_set.cc: add_gtid_encoding

        let raw = [
            2, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119,
            35, 74, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 104,
            246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119, 35, 74, 13, 1, 0, 0, 0, 0,
            0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 26, 0, 0, 0, 0, 0, 0, 0, 116, 243, 14, 217,
        ];
        let mut buf = ParseBuf(&raw);
        let n_sids: RawInt<LeU64> = buf.parse(())?;
        println!("n_sids: {:?}", n_sids);
        // source_uuid
        for index in 0..*n_sids {
            let mut uuid_buf = [0u8; 16];
            buf.read_exact(&mut uuid_buf)?;
            let source_uuid = Uuid::from_bytes(uuid_buf);
            println!("index: {}, source_uuid: {}", index, source_uuid);

            let n_intervals: RawInt<LeU64> = buf.parse(())?;
            for _ in 0..*n_intervals {
                let interval_start: RawInt<LeU64> = buf.parse(())?;
                let interval_end: RawInt<LeU64> = buf.parse(())?;
                println!("index: {}, interval_start: {:?}", index, interval_start);
                println!("index: {}, interval_end: {:?}", index, *interval_end - 1);
            }
        }

        // checksum
        let mut checksum_buf = [0u8; 4];
        buf.read_exact(&mut checksum_buf)?;
        println!(
            "CRC32: 0x{:02x}{:02x}{:02x}{:02x}",
            checksum_buf[3], checksum_buf[2], checksum_buf[1], checksum_buf[0]
        );

        println!("buf: {:?}", buf);

        Ok(())
    }

    #[test]
    fn test4() -> Result<()> {
        let raw = [
            2, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119,
            35, 74, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 104,
            246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119, 35, 74, 13, 1, 0, 0, 0, 0,
            0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 26, 0, 0, 0, 0, 0, 0, 0, 116, 243, 14, 217,
        ];

        // [1, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119, 35, 74, 13, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 82, 6, 170, 41]
        // [1, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119, 35, 74, 13, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 26, 0, 0, 0, 0, 0, 0, 0, 12, 111, 64, 136]
        // [2, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119, 35, 74, 1, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119, 35, 74, 13, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 26, 0, 0, 0, 0, 0, 0, 0, 116, 243, 14, 217]
        let raw = [
            1, 0, 0, 0, 0, 0, 0, 0, 104, 246, 120, 238, 120, 216, 17, 240, 158, 182, 186, 186, 119,
            35, 74, 13, 1, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 26, 0, 0, 0, 0, 0, 0, 0,
            12, 111, 64, 136,
        ];

        let file_pge = PreviousGtidsEvent::deserialize((), &mut ParseBuf(&raw))?;
        println!("file_pge: {:?}", file_pge);

        let previous_gtids_event = PreviousGtidsEvent::from_str(
            "68f678ee-78d8-11f0-9eb6-baba77234a01:1-5, 68f678ee-78d8-11f0-9eb6-baba77234a0d:1-25",
        )?;
        println!("previous_gtids_event: {:?}", previous_gtids_event);

        // println!("res: {:?}", previous_gtids_event.compare(&file_pge)?);

        // // 返回true，则代表GTID在本文件内，否则就是在上一个文件，如果jump_next_file为true，则在下个文件
        // // 当gi1>gi2返回true
        // fn compare(gi1: &[GnoInterval], gi2: &[GnoInterval]) -> Result<bool> {
        //     let len = gi1.len();
        //     if len < gi2.len() {
        //         // 需要跳到上一个文件
        //         return Ok(false);
        //     } else if len > gi2.len() {
        //         // 输入的区间范围比文件的还要多
        //         // 多段的GTID区间，如：UUID:1-3:11:47-49
        //         // 暂时不做兼容，后续有需要再做兼容
        //         return Err(anyhow!("GTID is not compatible with {:?}", gi1));
        //     }

        //     for index in 0..len {
        //         let gi1_item = gi1[index];
        //         let gi2_item = gi2[index];
        //         // 只判断结束
        //         if gi1_item.end() > gi2_item.end() {
        //             return Ok(true);
        //         }
        //     }
        //     Ok(false)
        // }

        // let mut is_inline = false;
        // for find_gtid in previous_gtids_event.sid_list() {
        //     for file_gtid in file_pge.sid_list() {
        //         if find_gtid.uuid() == file_gtid.uuid() {
        //             is_inline |= compare(find_gtid.intervals(), file_gtid.intervals())?;
        //         }
        //     }
        // }
        // println!("is_inline: {:?}", is_inline);

        Ok(())
    }

    #[test]
    fn test5() {
        // let mut data =
        //     BinlogCheckpointEvent::new(10116, 327, "mysql-bin.000062".as_bytes(), false, false);
        // println!("data: {:?}", data);
        // let mut buf = Vec::new();
        // data.serialize(&mut buf);
        // println!("buf: {:02x?}", buf);

        // [00,
        //  7b, e9, d3, 68, a1, 84, 27, 00, 00, 27, 00, 00, 00, 47, 01, 00,
        //  00, 00, 00, 10, 00, 00, 00, 6d, 79, 73, 71, 6c, 2d, 62, 69, 6e,
        //  2e, 30, 30, 30, 30, 36, 32]

        // 12 ad 26 5a a1 84 27 00  00 27 00 00 00 47 01 00  ..&Z..'..'...G..
        // 00 00 00 10 00 00 00 6d  79 73 71 6c 2d 62 69 6e  .......mysql-bin
        // 2e 30 30 30 30 36 32                              .000062
    }

    #[test]
    fn test6() {
        let previous_gtid_intervals = vec![GnoInterval::new(1, 14), GnoInterval::new(20, 21)];
        let mut gtid_executed_intervals = vec![
            GnoInterval::new(1, 14),
            GnoInterval::new(20, 21),
            GnoInterval::new(25, 26),
        ];

        // 是否在有效范围内，
        // 即gtid_executed_intervals范围需要大于previous_gtid_intervals
        let mut is_after_previous_gtid = false;
        'p: for previous_gtid_interval in previous_gtid_intervals {
            is_after_previous_gtid = false;
            'e: for (index, gtid_executed_interval) in gtid_executed_intervals.iter().enumerate() {
                if *gtid_executed_interval == previous_gtid_interval {
                    gtid_executed_intervals.remove(index);
                    is_after_previous_gtid = true;
                    break 'e;
                }
                // start必须相同
                if gtid_executed_interval.start() == previous_gtid_interval.start() {
                    is_after_previous_gtid =
                        previous_gtid_interval.end() <= gtid_executed_interval.end();
                } else {
                    println!(
                        "Invalid range {:?} : {:?}",
                        gtid_executed_interval, previous_gtid_interval
                    );
                }
            }
        }

        if gtid_executed_intervals.is_empty() {
            is_after_previous_gtid = false;
        }

        println!("is_after_previous_gtid: {:?}", is_after_previous_gtid);
    }

    #[test]
    fn test7() {
        let gno = 26;
        let mut gtid_executed_intervals = vec![
            GnoInterval::new(1, 14),
            GnoInterval::new(20, 21),
            GnoInterval::new(25, 26),
        ];

        let mut start_with = RplStartEventWith::Unknown;
        // 是否在有效范围内，
        for gtid_executed_interval in gtid_executed_intervals.iter() {
            if gtid_executed_interval.end() - 1 == gno {
                // 从这个开始复制
                start_with = RplStartEventWith::Next;
            } else if gtid_executed_interval.end() <= gno {
                start_with = RplStartEventWith::Current;
            }
        }

        println!("start_with: {:?}", start_with);
    }

    // 合并GTID intervals
    fn merge_gtid_executed_intervals(gtid_executed: &mut Vec<Sid<'_>>) {
        for gtid in gtid_executed {
            let mut gtid_executed_intervals = gtid.intervals().to_vec();

            // 先排序
            gtid_executed_intervals.sort_by_key(|g| g.start());
            let mut new_gtid_executed_intervals = vec![];
            let mut frist_gtid_executed_interval = gtid_executed_intervals.remove(0);
            // 合并
            for gtid_executed_interval in gtid_executed_intervals.iter() {
                if frist_gtid_executed_interval.end() == gtid_executed_interval.start() {
                    frist_gtid_executed_interval = GnoInterval::new(
                        frist_gtid_executed_interval.start(),
                        gtid_executed_interval.end(),
                    );
                } else {
                    // 不合并
                    new_gtid_executed_intervals.push(frist_gtid_executed_interval);
                    frist_gtid_executed_interval = gtid_executed_interval.clone();
                }
            }
            new_gtid_executed_intervals.push(frist_gtid_executed_interval);
            gtid.with_intervals(new_gtid_executed_intervals);
        }
    }

    #[test]
    fn test8() {
        let mut gtid_executed =
            vec![Sid::from_str("66d40f4c-a581-11f0-a509-0242ac110004:1-19:20-24:25-27").unwrap()];
        merge_gtid_executed_intervals(&mut gtid_executed);
        println!("gtid_executed: {:?}", gtid_executed);

        // 1-19:20-24:25-27
        // 1-15:20:25

        // let sids: Vec<String> = new_gtid_executed_intervals
        //     .iter()
        //     .map(|sid| sid.to_string())
        //     .collect();

        // println!(
        //     "new_gtid_executed_intervals: {:?}",
        //     new_gtid_executed_intervals
        // );
    }

    #[test]
    fn test9() {
        let logs = [
            "Event 0x21 at mysql-bin.000004 4221, sent, Gtid 28abedff-a519-11f0-9d06-5645cf394ffb:43",
            "Event 0x02 at mysql-bin.000004 4297, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x13 at mysql-bin.000004 4354, sent",
            "Event 0x1e at mysql-bin.000004 4408, sent",
        ];

        let mut fold_log = String::new();
        let mut fold_log_count = 0;

        for new_log in logs {
            if fold_log == new_log {
                fold_log_count += 1;
            } else {
                if fold_log_count > 1 && !fold_log.is_empty() {
                    if fold_log_count > 1 {
                        println!("{} ({})", fold_log, fold_log_count);
                    }
                }
                println!("{}", new_log);
                // 重置
                fold_log = new_log.to_string();
                fold_log_count = 0;
            }
        }
        
    }
}

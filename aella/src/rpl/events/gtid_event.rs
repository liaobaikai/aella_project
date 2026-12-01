use std::io;

use bytes::BufMut;
use mysql_async::binlog::Gno;
use mysql_common::{
    io::ParseBuf,
    misc::raw::{
        RawBytes, RawConst, RawFlags, RawInt,
        int::{LeU16, LeU32, LeU64, LenEnc},
    },
    proto::{MyDeserialize, MySerialize},
};

//
macro_rules! my_bitflags {
    ($name:ident, $(#[$em:meta])+ $err:ident, $ty:path, $($def:tt)*) => {
        #[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, thiserror::Error)]
        $(#[$em])+
        pub struct $err(pub $ty);

        impl TryFrom<$ty> for $name {
            type Error = $err;

            fn try_from(val: $ty) -> std::result::Result<$name, $err> {
                $name::from_bits(val).ok_or_else(|| $err(val))
            }
        }

        impl From<$name> for $ty {
            fn from(val: $name) -> $ty {
                val.bits()
            }
        }

        impl Default for $name {
            fn default() -> $name {
                $name::empty()
            }
        }

        bitflags::bitflags! { $($def)* }
    };
}

#[allow(unused)]
// https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/gtid_list_event
// sql/sql_repl.cc: fake_gtid_list_event
// sql/log_event.cc: to_packet
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct MaGtidListEvent {
    // header: BinlogEventHeader,
    // uint<4> Number of GTIDs.
    gtid_count: RawInt<LeU32>,
    gtid_list: Vec<MaGtid>,
    // 是否需半同步复制的魔术字符
    // semi_sync: bool,
    // checksum: bool,
}

#[allow(unused)]
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct MaGtid {
    domain_id: RawInt<LeU32>,
    server_id: RawInt<LeU32>,
    sequence_id: RawInt<LeU64>,
}

impl MaGtid {
    pub fn new_fake_gtid() -> Self {
        Self {
            domain_id: RawInt::new(0),
            server_id: RawInt::new(0),
            sequence_id: RawInt::new(1),
        }
    }

    pub fn new(domain_id: u32, server_id: u32, sequence_id: u64) -> Self {
        Self {
            domain_id: RawInt::new(domain_id),
            server_id: RawInt::new(server_id),
            sequence_id: RawInt::new(sequence_id),
        }
    }

    pub fn domain_id(&self) -> u32 {
        self.domain_id.0
    }

    pub fn server_id(&self) -> u32 {
        self.server_id.0
    }

    pub fn sequence_id(&self) -> u64 {
        self.sequence_id.0
    }
}

impl MySerialize for MaGtid {
    fn serialize(&self, buf: &mut Vec<u8>) {
        self.domain_id.serialize(&mut *buf);
        self.server_id.serialize(&mut *buf);
        self.sequence_id.serialize(&mut *buf);
    }
}

impl<'de> MyDeserialize<'de> for MaGtid {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(ctx: Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let domain_id = buf.parse_unchecked(ctx)?;
        let server_id = buf.parse_unchecked(ctx)?;
        let sequence_id = buf.parse_unchecked(ctx)?;
        Ok(Self {
            domain_id,
            server_id,
            sequence_id,
        })
    }
}

impl ToString for MaGtid {
    fn to_string(&self) -> String {
        format!(
            "{}-{}-{}",
            self.domain_id.0, self.server_id.0, self.sequence_id.0
        )
    }
}

impl TryFrom<String> for MaGtid {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let mut domain_id = 0;
        let mut server_id = 0;
        let mut sequence_id = 0;

        for (index, s) in value.split_terminator("-").enumerate() {
            match index {
                0 => {
                    domain_id = match s.parse() {
                        Ok(v) => v,
                        Err(_) => return Err("Replication domain ID format error"),
                    }
                } // domain_id,
                1 => {
                    server_id = match s.parse() {
                        Ok(v) => v,
                        Err(_) => return Err("Master server ID format error"),
                    }
                } // server_id,
                2 => {
                    sequence_id = match s.parse() {
                        Ok(v) => v,
                        Err(_) => return Err("Sequence ID format error"),
                    }
                } // sequence_id,
                _ => return Err("GTID format error"),
            }
        }

        Ok(Self {
            domain_id: RawInt::new(domain_id),
            server_id: RawInt::new(server_id),
            sequence_id: RawInt::new(sequence_id),
        })
    }
}

impl MaGtidListEvent {

    pub fn new(
        gtid_list: Vec<MaGtid>,
    ) -> Self {
        let count = gtid_list.len();
        let gtid_count: RawInt<LeU32> = RawInt::new(count as u32);
        Self {
            gtid_count,
            gtid_list,
        }
    }

    pub fn gtid_list(&self) -> &Vec<MaGtid> {
        &self.gtid_list
    }
}

my_bitflags! {
    GtidFlags,
    #[error("Unknown flags in the raw value of GtidFlags (raw={0:b})")]
    UnknownGtidFlags,
    u8,

    /// Gtid event flags.
    #[derive(PartialEq, Eq, Hash, Debug, Clone, Copy)]
    pub struct GtidFlags: u8 {
        /// Set when there is no terminating COMMIT event.
        const FL_STANDALONE = 0x01;
        // Set when event group is part of a group commit on the master. Groups with same commit_id are part of the same group commit.
        const FL_GROUP_COMMIT_ID = 0x02;
        // Set for an event group that can be safely rolled back (no MyISAM, for instance).
        const FL_TRANSACTIONAL = 0x04;
        // Reflects the (negation of the) value of @@SESSION.skip_parallel_replication at the time of commit.
        const FL_ALLOW_PARALLEL = 0x08;
        // Set if a row lock wait (or other wait) is detected during the execution of the transaction.
        const FL_WAITED = 0x10;
        // XA transaction completed (committed or rolled back).
        const FL_DDL = 0x20;
        // XA transaction completed (committed or rolled back).
        const FL_PREPARED_XA = 0x40;
        // XA transaction completed (committed or rolled back).
        const FL_COMPLETED_XA = 0x80;
    }
}

// https://mariadb.com/docs/server/reference/clientserver-protocol/replication-protocol/gtid_event
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct MaGtidEvent<'a> {
    /// GTID sequence.
    sequence_id: RawInt<LeU64>,
    /// Replication Domain ID.
    domain_id: RawInt<LeU32>,
    //
    flags: RawFlags<GtidFlags, u8>,

    commit_id: RawInt<LeU64>,

    format_id: RawInt<LeU32>,
    gtid_length: RawInt<u8>,
    bqual_length: RawInt<u8>,
    // xid, where n is sum of gtrid and bqual lengths.
    xid: RawBytes<'a, LenEnc>,
}

#[allow(unused)]
impl MaGtidEvent<'_> {
    pub fn new(domain_id: u32, sequence_id: u64) -> Self {
        Self {
            sequence_id: RawInt::new(sequence_id),
            domain_id: RawInt::new(domain_id),
            flags: RawFlags::new(GtidFlags::FL_STANDALONE.bits()),
            commit_id: RawInt::new(0),
            format_id: RawInt::new(0),
            gtid_length: RawInt::new(0),
            bqual_length: RawInt::new(0),
            xid: RawBytes::new("".as_bytes()),
        }
    }

    pub fn sequence_id(&self) -> u64 {
        *self.sequence_id
    }
    pub fn domain_id(&self) -> u32 {
        *self.domain_id
    }
}

impl<'de> MyDeserialize<'de> for MaGtidEvent<'de> {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let sequence_id = buf.parse_unchecked(())?;
        let domain_id = buf.parse_unchecked(())?;
        let flags: RawFlags<GtidFlags, u8> = buf.parse_unchecked(())?;

        let mut commit_id = RawInt::new(0);
        let mut format_id = RawInt::new(0);
        let mut gtid_length = RawInt::new(0);
        let mut bqual_length = RawInt::new(0);
        let mut xid = Default::default();

        if flags.0 & GtidFlags::FL_GROUP_COMMIT_ID.bits() > 0 {
            commit_id = buf.parse_unchecked(())?;
        } else if flags.0 & GtidFlags::FL_PREPARED_XA.bits() > 0
            || flags.0 & GtidFlags::FL_COMPLETED_XA.bits() > 0
        {
            format_id = buf.parse_unchecked(())?;
            gtid_length = buf.parse_unchecked(())?;
            bqual_length = buf.parse_unchecked(())?;

            let mut data: ParseBuf<'_> =
                buf.parse(gtid_length.0 as usize + bqual_length.0 as usize)?;
            xid = data.parse::<RawBytes<'_, LenEnc>>(())?;
        } else {
            // uint<6> 0.
        }

        Ok(Self {
            sequence_id,
            domain_id,
            flags,
            commit_id,
            format_id,
            gtid_length,
            bqual_length,
            xid,
        })
    }
}

impl<'de> MyDeserialize<'de> for MaGtidListEvent {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let gtid_count: RawInt<LeU32> = buf.parse_unchecked(())?;
        let mut gtid_list = Vec::with_capacity(gtid_count.0 as usize);
        // 如果长度是0，则需要填充空字节，解释来源 sql/log_event.cc: to_packet
        //   /* Initialise the padding for empty Gtid_list. */
        //        if (count == 0)
        //        int2store(p, 0);
        if gtid_count.0 == 0 {
            let _: RawInt<LeU16> = buf.parse_unchecked(())?;
        }

        for _ in 0..gtid_count.0 {
            gtid_list.push(MaGtid {
                domain_id: buf.parse_unchecked(())?,
                server_id: buf.parse_unchecked(())?,
                sequence_id: buf.parse_unchecked(())?,
            });
        }

        // 简单处理一下序列化，BinlogEventHeader只是做一个初始化，没有实际的赋值
        Ok(Self {
            gtid_count,
            gtid_list,
        })
    }
}

impl MySerialize for MaGtidListEvent {
    fn serialize(&self, buf: &mut Vec<u8>) {
        self.gtid_count.serialize(&mut *buf);
        // 如果长度是0，则需要填充空字节，解释来源 sql/log_event.cc: to_packet
        //   /* Initialise the padding for empty Gtid_list. */
        //        if (count == 0)
        //        int2store(p, 0);
        if self.gtid_count.0 == 0 {
            buf.put_u16(0);
        }
        for gtid in self.gtid_list.iter() {
            gtid.domain_id.serialize(&mut *buf);
            gtid.server_id.serialize(&mut *buf);
            gtid.sequence_id.serialize(&mut *buf);
        }
    }
}

/// GTID stands for Global Transaction IDentifier.
#[derive(Debug, Clone, Eq, PartialEq, Hash)]
pub struct SimpleGtidEvent {
    /// Raw flags value.
    flags: RawFlags<GtidFlags, u8>,
    /// UUID representing the SID.
    sid: [u8; Self::ENCODED_SID_LENGTH],
    /// Group number, second component of GTID.
    ///
    ///
    /// Should be an integer between `MIN_GNO` and `MAX_GNO` for GtidEvent
    /// or `0` for AnonymousGtidEvent.
    gno: RawConst<LeU64, Gno>,
}

#[allow(unused)]
impl SimpleGtidEvent {
    pub const ENCODED_SID_LENGTH: usize = 16;

    pub fn new(sid: [u8; Self::ENCODED_SID_LENGTH], gno: u64) -> Self {
        Self {
            flags: Default::default(),
            sid,
            gno: RawConst::new(gno),
        }
    }

    /// Defines the `flags` value.
    pub fn with_flags(mut self, flags: GtidFlags) -> Self {
        self.flags = RawFlags::new(flags.bits());
        self
    }

    /// Returns the raw `flags` value.
    pub fn flags_raw(&self) -> u8 {
        self.flags.0
    }

    /// Returns the `flags` value. Unknown bits will be truncated.
    ///
    /// `00000001` – Transaction may have changes logged with SBR.
    ///
    /// In 5.6, 5.7.0-5.7.18, and 8.0.0-8.0.1, this flag is always set. Starting in 5.7.19 and
    /// 8.0.2, this flag is cleared if the transaction only contains row events.
    /// It is set if any part of the transaction is written in statement format.
    pub fn flags(&self) -> GtidFlags {
        self.flags.get()
    }

    /// Defines the `sid` value.
    pub fn with_sid(mut self, sid: [u8; Self::ENCODED_SID_LENGTH]) -> Self {
        self.sid = sid;
        self
    }

    /// Returns the `sid` value.
    ///
    /// `sid` is the UUID representing the SID.
    pub fn sid(&self) -> [u8; Self::ENCODED_SID_LENGTH] {
        self.sid
    }

    /// Defines the `gno` value.
    pub fn with_gno(mut self, gno: u64) -> Self {
        self.gno = RawConst::new(gno);
        self
    }

    /// Returns the `gno` value.
    ///
    /// `gno` is a group number, second component of GTID.
    pub fn gno(&self) -> u64 {
        self.gno.0
    }
}

impl<'de> MyDeserialize<'de> for SimpleGtidEvent {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize(_ctx: Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let mut sbuf: ParseBuf<'_> = buf.parse(1 + Self::ENCODED_SID_LENGTH + 8)?;
        let flags = sbuf.parse_unchecked(())?;
        let sid: [u8; Self::ENCODED_SID_LENGTH] = sbuf.parse_unchecked(())?;
        let gno = sbuf.parse_unchecked(())?;

        Ok(Self { flags, sid, gno })
    }
}

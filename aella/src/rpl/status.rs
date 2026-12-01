use std::{borrow::Cow, collections::HashMap, io, path::Path, str::FromStr};

use mysql_common::{
    io::ParseBuf,
    misc::raw::{
        Either, RawBytes, RawConst, RawFlags, RawInt,
        int::{LeU32, LeU64, LenEnc},
    },
    proto::{MyDeserialize, MySerialize},
};
use tokio::io::AsyncReadExt;
use uuid::Uuid;

use crate::{
    mysqld::StatusTypes,
    rpl::events::{PreviousGtidsEvent, gtid_event::MaGtid},
    variable::sysvars,
};

pub type GtidValue<'a> = Either<MaGtid, PreviousGtidsEvent<'a>>;

#[allow(non_camel_case_types)]
#[repr(u8)]
#[derive(Debug, Clone, Copy, Eq, PartialEq, Hash, Default)]
pub enum MySQLFlags {
    #[default]
    MariaDB = 1,
    MySQL = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
#[error("Unknown event type {0}")]
#[repr(transparent)]
pub struct UnknownMySQLFlags(pub u8);

impl From<UnknownMySQLFlags> for u8 {
    fn from(x: UnknownMySQLFlags) -> Self {
        x.0
    }
}

impl TryFrom<u8> for MySQLFlags {
    type Error = UnknownMySQLFlags;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::MariaDB),
            2 => Ok(Self::MySQL),
            x => Err(UnknownMySQLFlags(x)),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SlaveStatusBucket<'a>(pub HashMap<String, SlaveStatus<'a>>);

impl<'a> MySerialize for SlaveStatusBucket<'a> {
    fn serialize(&self, buf: &mut Vec<u8>) {
        for ss in self.0.values() {
            ss.serialize(&mut *buf);
        }
    }
}

impl<'de> MyDeserialize<'de> for SlaveStatusBucket<'de> {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize((): Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        let mut ss = HashMap::new();
        loop {
            if buf.is_empty() {
                break;
            }
            let s = SlaveStatus::deserialize((), buf)?;
            ss.insert(s.channel_name.as_str().to_string(), s);
        }
        Ok(Self(ss))
    }
}

#[derive(Debug, Clone)]
pub struct SlaveStatus<'a> {
    // 一个对象的大小，主要是为了后面能支持多个channel
    _block_size: RawInt<LeU32>,
    // Slave运行状态
    status: RawFlags<StatusTypes, u8>,
    // 主库是否为Mariadb
    mysql_flags: RawConst<u8, MySQLFlags>,
    // GTID
    gtid: GtidValue<'a>,
    // 源端的Server_ID
    server_id: RawInt<LeU32>,
    // 源端的Server_UUID
    server_uuid: Option<[u8; crate::packets::UUID_LEN]>,
    // 读取到哪个位点
    log_pos: RawInt<LeU64>,
    // 读取到哪个日志文件
    log_filename: RawBytes<'a, LenEnc>,
    // 唯一标识
    channel_name: RawBytes<'a, LenEnc>,
}

impl<'a> SlaveStatus<'a> {
    pub fn new_ma_status(
        status: StatusTypes,
        gtid: MaGtid,
        server_id: u32,
        log_pos: u64,
        log_filename: impl Into<Cow<'a, [u8]>>,
        channel_name: impl Into<Cow<'a, [u8]>>,
    ) -> Self {
        Self {
            _block_size: RawInt::new(0),
            status: RawFlags::new(status.bits()),
            mysql_flags: RawConst::new(MySQLFlags::MariaDB as u8),
            gtid: Either::Left(gtid),
            server_id: RawInt::new(server_id),
            server_uuid: None,
            log_pos: RawInt::new(log_pos),
            log_filename: RawBytes::new(log_filename),
            channel_name: RawBytes::new(channel_name),
        }
    }

    pub fn new_my_status(
        status: StatusTypes,
        sids: PreviousGtidsEvent<'a>,
        server_id: u32,
        server_uuid: Option<String>,
        log_pos: u64,
        log_filename: impl Into<Cow<'a, [u8]>>,
        channel_name: impl Into<Cow<'a, [u8]>>,
    ) -> Self {
        let uuid = match server_uuid {
            Some(id) => Some(Uuid::from_str(&id).unwrap().into_bytes()),
            None => None,
        };
        Self {
            _block_size: RawInt::new(0),
            status: RawFlags::new(status.bits()),
            mysql_flags: RawConst::new(MySQLFlags::MySQL as u8),
            gtid: Either::Right(sids),
            server_id: RawInt::new(server_id),
            server_uuid: uuid,
            log_pos: RawInt::new(log_pos),
            log_filename: RawBytes::new(log_filename),
            channel_name: RawBytes::new(channel_name),
        }
    }

    pub fn with_status(&mut self, status: StatusTypes) {
        self.status = RawFlags::new(status.bits());
    }

    pub fn status(&self) -> StatusTypes {
        self.status.get()
    }

    pub fn mysql_flags(&self) -> Result<MySQLFlags, UnknownMySQLFlags> {
        self.mysql_flags.get()
    }

    pub fn gtid(&self) -> GtidValue<'a> {
        self.gtid.clone()
    }

    pub fn server_id(&self) -> u32 {
        self.server_id.0
    }

    pub fn log_filename(&self) -> Cow<'_, str> {
        self.log_filename.as_str()
    }

    pub fn log_pos(&self) -> u64 {
        self.log_pos.0
    }

    pub fn server_uuid(&self) -> Option<String> {
        match self.server_uuid {
            Some(id) => Some(Uuid::from_bytes(id).to_string()),
            None => None,
        }
    }
}

impl<'a> MySerialize for SlaveStatus<'a> {
    fn serialize(&self, buf: &mut Vec<u8>) {
        // size 预留大小
        buf.extend_from_slice(&[0u8; 4]);

        self.status.serialize(&mut *buf);
        self.mysql_flags.serialize(&mut *buf);
        match self.gtid.clone() {
            Either::Left(gtid_value) => {
                gtid_value.serialize(&mut *buf);
            }
            Either::Right(sids) => {
                sids.serialize(&mut *buf);
            }
        }

        self.server_id.serialize(&mut *buf);
        if let Some(uuid) = self.server_uuid {
            buf.extend_from_slice(&uuid);
        }

        self.log_pos.serialize(&mut *buf);
        self.log_filename.serialize(&mut *buf);
        self.channel_name.serialize(&mut *buf);

        // 更新block_size
        let size = buf.len() as u32;
        let size_buf = size.to_le_bytes();
        buf[0] = size_buf[0];
        buf[1] = size_buf[1];
        buf[2] = size_buf[2];
        buf[3] = size_buf[3];
    }
}

impl<'de> MyDeserialize<'de> for SlaveStatus<'de> {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize((): Self::Ctx, buf: &mut ParseBuf<'de>) -> io::Result<Self> {
        // 块大小
        let _block_size: RawInt<LeU32> = buf.parse_unchecked(())?;
        // 读取块
        let mut block_buf: ParseBuf<'_> = buf.parse_unchecked((_block_size.0 - 4) as usize)?;

        let status: RawFlags<StatusTypes, u8> = block_buf.parse_unchecked(())?;
        let mysql_flags: RawConst<u8, MySQLFlags> = block_buf.parse_unchecked(())?;
        let gtid = if mysql_flags.0 == MySQLFlags::MariaDB as u8 {
            Either::Left(MaGtid::deserialize((), &mut block_buf)?)
        } else {
            Either::Right(PreviousGtidsEvent::deserialize((), &mut block_buf)?)
        };
        let server_id = block_buf.parse_unchecked(())?;

        let server_uuid = if mysql_flags.0 == MySQLFlags::MySQL as u8 {
            Some(block_buf.parse_unchecked(())?)
        } else {
            None
        };
        let log_pos = block_buf.parse_unchecked(())?;
        let log_filename = block_buf.parse_unchecked(())?;
        let channel_name = block_buf.parse_unchecked(())?;
        Ok(Self {
            _block_size,
            status,
            mysql_flags,
            gtid,
            server_id,
            server_uuid,
            log_pos,
            log_filename,
            channel_name,
        })
    }
}

pub async fn get_rpl_slave_status_data() -> io::Result<Vec<u8>> {
    let slave_status_file = sysvars().slave_status_file().clone();
    let rpl_status_file_path = Path::new(&slave_status_file);
    let mut file = tokio::fs::File::open(rpl_status_file_path).await?;
    let mut buf = Vec::new();
    file.read_to_end(&mut buf).await?;
    Ok(buf)
}

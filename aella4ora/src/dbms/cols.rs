use bytes::BufMut;
use oracle_common::{
    consts::{Charset, OracleType},
    io::{MyDeserialize, MySerialize},
    my_bitflags,
    raw::{RawBytes, RawFlags, bytes::ClrBytes},
};

pub struct ColumnId(pub u16);
impl ColumnId {
    pub fn new() -> Self {
        Self(0)
    }
    pub fn next_value(&mut self) -> u16 {
        self.0 += 1;
        self.0
    }

    pub fn next(&mut self) -> Self {
        self.0 += 1;
        Self(self.0)
    }
}

impl Default for ColumnId {
    fn default() -> Self {
        Self(0)
    }
}

my_bitflags! {
    ConstraintFlags ,
    #[error("Unknown constraint flags in the raw value of ConstraintFlags (raw={0:b})")]
    UnknownConstraintFlags,
    u8,

    /// Constraint flags
    #[derive(PartialEq, Eq, Hash, Debug, Clone, Copy)]
    pub struct ConstraintFlags: u8 {
        const NOT_NULL = 0x01;
        const UNIQUE = 0x02;
        const CHECK = 0x04;
    }
}

pub struct ColumnMeta {
    pub col_id: ColumnId,
    pub col_name: String,
    pub data_type: OracleType,
    pub precision: u8,
    //
    pub scale: u8,
    pub charset: Charset,
    // 0: NUMBER/BINARY/RAW/DATE...
    // 1: VARCHAR2  CHAR  CLOB
    // 2: NVARCHAR2 NCHAR NCLOB
    pub charset_form: u16,
    // 最大长度
    pub max_len: u32,
    // 非空
    // 唯一
    constraints: RawFlags<ConstraintFlags, u8>,
    pub default_value: Option<String>,
}

impl ColumnMeta {
    pub fn new(
        col_id: ColumnId,
        name: impl Into<String>,
        data_type: OracleType,
        precision: u8,
        scale: u8,
        charset: Charset,
        charset_form: u16,
        max_len: u32,
        constraints: ConstraintFlags,
    ) -> Self {
        Self {
            col_id,
            col_name: name.into(),
            data_type,
            precision,
            scale,
            charset,
            charset_form,
            max_len,
            constraints: RawFlags::new(constraints.into()),
            default_value: None,
        }
    }

    pub fn constraints(&self) -> ConstraintFlags {
        self.constraints.get()
    }

    pub fn new_num(col_id: ColumnId, name: impl Into<String>, precision: u8, scale: u8, constraints: ConstraintFlags) -> Self {
        Self::new(
            col_id,
            name,
            OracleType::Number,
            precision,
            scale,
            Charset::NO,
            0,
            precision as u32,
            constraints,
        )
    }

    pub fn new_bfile(col_id: ColumnId, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Bfile, 0, 0, Charset::NO, 0, max_len, constraints)
    }

    pub fn new_raw(col_id: ColumnId, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Raw, 0, 0, Charset::NO, 0, max_len, constraints)
    }

    pub fn new_date(col_id: ColumnId, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Date, 0, 0, Charset::NO, 0, max_len, constraints)
    }

    pub fn new_timestamp(col_id: ColumnId, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Timestamp, 0, 0, Charset::NO, 0, max_len, constraints)
    }

    pub fn new_timestamp_tz(col_id: ColumnId, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::TimestampTz, 0, 0, Charset::NO, 0, max_len, constraints)
    }

    pub fn new_bool(col_id: ColumnId, name: impl Into<String>, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Boolean, 0, 0, Charset::NO, 0, 1u32, constraints)
    }

    pub fn new_varchar(col_id: ColumnId, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Varchar, 0, 0, charset, 1, max_len, constraints)
    }

    pub fn new_nvarchar(col_id: ColumnId, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Varchar, 0, 0, charset, 2, max_len, constraints)
    }

    pub fn new_char(col_id: ColumnId, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Char, 0, 0, charset, 1, max_len, constraints)
    }

    pub fn new_nchar(col_id: ColumnId, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Char, 0, 0, charset, 2, max_len, constraints)
    }

    pub fn new_clob(col_id: ColumnId, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Clob, 0, 0, charset, 1, max_len, constraints)
    }

    pub fn new_nclob(col_id: ColumnId, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) -> Self {
        Self::new(col_id, name, OracleType::Clob, 0, 0, charset, 2, max_len, constraints)
    }
}

impl<'de> MyDeserialize<'de> for ColumnMeta {
    const SIZE: Option<usize> = None;
    type Ctx = ();

    fn deserialize((): Self::Ctx, buf: &mut oracle_common::io::ParseBuf<'de>) -> oracle_common::error::Result<Self> {
        Ok(ColumnMeta {
            col_id: ColumnId(buf.read_u16_le()?),
            col_name: {
                let value: RawBytes<'_, ClrBytes> = buf.parse_checked(false)?;
                value.as_str().to_string()
            },
            data_type: {
                let value = buf.read_u8()?;
                OracleType::try_from(value).map_err(|e| oracle_common::error::Error::ProtocolError(format!("invalid data type, {e}")))?
            },
            precision: buf.read_u8()?,
            scale: buf.read_u8()?,
            charset: {
                let value = buf.read_u16_le()?;
                Charset::try_from(value).map_err(|_| oracle_common::error::Error::InvalidCharsetId(value))?
            },
            charset_form: buf.read_u16_le()?,
            max_len: buf.read_u32_le()?,
            constraints: buf.parse_checked(())?,
            default_value: if buf.len() > 0 {
                let value: RawBytes<'_, ClrBytes> = buf.parse_checked(false)?;
                Some(value.as_str().to_string())
            } else {
                None
            },
        })
    }
}

impl MySerialize for ColumnMeta {
    fn serialize(&self, buf: &mut Vec<u8>) {
        buf.put_u16_le(self.col_id.0);
        buf.put_u8(self.col_name.len() as u8);
        buf.put_slice(self.col_name.as_bytes());
        buf.put_u8(self.data_type as u8);
        buf.put_u8(self.precision);
        buf.put_u8(self.scale);
        buf.put_u16_le(self.charset as u16);
        buf.put_u16_le(self.charset_form);
        buf.put_u32_le(self.max_len);
        self.constraints.serialize(&mut *buf);
        if let Some(ref default_value) = self.default_value {
            buf.put_u8(default_value.len() as u8);
            buf.put_slice(default_value.as_bytes());
        }
    }
}

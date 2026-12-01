use std::{any::TypeId, fmt::Display};

use bytes::BytesMut;
use mysql_async::consts::{CapabilityFlags, ColumnType};
use mysql_common::{
    misc::raw::{RawBytes, RawInt, int::LenEnc},
    packets::SqlState,
    proto::MySerialize,
};

#[cfg(feature = "ogr")]
use crate::com::query::sql_ext::QueryCommand;
use crate::{
    com::query::sql_ext::RplCommand,
    consts::{Charset, ColumnDefinitionFlags, Command},
    mysqld::server_status_flags,
    packets::{ColumnDefinition, EofPacket, ErrPacket, OkPacket, ServerError},
};

pub mod query;

pub fn ok_packet_raw(client_capabilities: CapabilityFlags, is_eof: bool) -> BytesMut {
    let mut buf = BytesMut::new();
    let mut data = vec![];
    OkPacket::new(
        0,
        0,
        server_status_flags(),
        0,
        String::new().as_bytes(),
        String::new().as_bytes(),
        client_capabilities,
        is_eof,
    )
    .serialize(&mut data);
    buf.extend_from_slice(&data);
    buf
}

pub fn err_packet(
    client_capabilities: CapabilityFlags,
    code: u16,
    state: Option<SqlState>,
    msg: String,
) -> BytesMut {
    let mut buf = BytesMut::new();
    let mut data = vec![];
    ErrPacket::Error(ServerError::new(
        code,
        state,
        msg.as_bytes(),
        client_capabilities,
    ))
    .serialize(&mut data);
    buf.extend_from_slice(&data);
    buf
}

pub fn unsupported_syntax_err() -> anyhow::Error {
    sqlparser::parser::ParserError::ParserError("Unsupported syntax".to_owned()).into()
}

fn str_to_bytemut<T: Display + 'static>(s: T) -> BytesMut {
    let mut buf = BytesMut::new();
    buf.extend_from_slice(s.to_string().as_bytes());
    buf
}

//
#[derive(Clone, PartialEq, Debug)]
pub enum Feedback {
    #[allow(unused)]
    Unknown,
    Ok(BytesMut),
    Err(BytesMut),
    ComBinlogDump(BytesMut),
    ComBinlogDumpGtid(BytesMut),
    ComRegisterSlave(BytesMut),
    ComBinlogRequest(RplCommand),
    Com(Command),
    Table(FeedbackTable),
    KillSlaveIO(u32),
    Shutdown(Vec<u32>, BytesMut),
    #[cfg(feature = "ogr")]
    OGR(QueryCommand),
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub struct FeedbackTable {
    header: FeedbackTableHeader,
    rows: Vec<FeedbackTableRow>,
}

#[allow(unused)]
impl FeedbackTable {
    pub fn new() -> Self {
        Self {
            header: FeedbackTableHeader::default(),
            rows: Vec::new(),
        }
    }

    pub fn header_mut(&mut self) -> &mut FeedbackTableHeader {
        &mut self.header
    }

    pub fn header(&self) -> &FeedbackTableHeader {
        &self.header
    }

    pub fn full_header(&mut self, headers: Vec<&str>) {
        for header in headers {
            self.header
                .add_cell(header, ColumnType::MYSQL_TYPE_LONGLONG);
        }
    }

    pub fn add_row(&mut self, row: FeedbackTableRow) {
        self.rows.push(row);
    }

    // 切换到写一行开始
    pub fn rotate_row(&mut self) -> &mut FeedbackTableRow {
        let row = FeedbackTableRow::default();
        self.rows.push(row);
        self.rows.iter_mut().last().unwrap()
    }

    // 添加列
    pub fn add_row_cell<T: Display + 'static>(&mut self, col_name: &str, value: Option<T>) {
        let row = self.rows.iter_mut().last().unwrap();
        // 如果header已经添加了，那就不用重复添加
        if row.inner.len() == self.header.inner.len() {
            if TypeId::of::<String>() == TypeId::of::<T>()
                || TypeId::of::<&str>() == TypeId::of::<T>()
            {
                self.header
                    .add_cell(col_name, ColumnType::MYSQL_TYPE_STRING);
            } else {
                self.header
                    .add_cell(col_name, ColumnType::MYSQL_TYPE_LONGLONG);
            }
        }
        match value {
            Some(v) => row.add_cell(FeedbackTableRowCell::Value(str_to_bytemut(v))),
            None => row.add_cell(FeedbackTableRowCell::Null),
        }
    }

    //
    pub fn add_row_cell_value<T: Display + 'static>(&mut self, value: Option<T>) {
        let row = self.rows.iter_mut().last();
        match row {
            Some(row) => match value {
                Some(v) => row.add_cell(FeedbackTableRowCell::Value(str_to_bytemut(v))),
                None => row.add_cell(FeedbackTableRowCell::Null),
            },
            None => {}
        }
    }

    pub fn serialize(&self, capabilities: CapabilityFlags) -> Vec<BytesMut> {
        // Header
        let mut buffer = self.header.serialize(capabilities);

        // Rows
        for row in self.rows.iter() {
            buffer.push(row.serialize());
        }

        // End
        {
            let mut end_buffer = BytesMut::new();
            let mut data = vec![];
            if capabilities.contains(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
                OkPacket::new(
                    0,
                    0,
                    server_status_flags(),
                    0,
                    String::new().as_bytes(),
                    String::new().as_bytes(),
                    capabilities,
                    true,
                )
                .serialize(&mut data);
            } else {
                EofPacket::new(server_status_flags(), 0, capabilities).serialize(&mut data);
            }
            end_buffer.extend_from_slice(&data);
            buffer.push(end_buffer);
        }

        buffer
    }
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub struct FeedbackTableHeader {
    inner: Vec<BytesMut>,
}

impl Default for FeedbackTableHeader {
    fn default() -> Self {
        Self { inner: Vec::new() }
    }
}

#[allow(unused)]
impl FeedbackTableHeader {
    pub fn new(col_name: &str, data_type: ColumnType) -> Self {
        let mut _self = Self { inner: Vec::new() };
        _self.add_cell(col_name, data_type);
        _self
    }

    // 添加列
    pub fn add_cell(&mut self, col_name: &str, data_type: ColumnType) {
        let mut buf = Vec::new();
        ColumnDefinition::new(
            &[],
            &[],
            &[],
            col_name.as_bytes(),
            &[],
            Charset::LATIN1_SWEDISH_CI as u16,
            0,
            data_type as u8, // 如果需要右对齐，可以用 8: LONGLONG
            ColumnDefinitionFlags::BINARY_FLAG as u16,
            0,
        )
        .serialize(&mut buf);

        let mut data = BytesMut::new();
        data.extend_from_slice(&buf);
        self.inner.push(data);
    }

    // 返回列的信息
    pub fn serialize(&self, capabilities: CapabilityFlags) -> Vec<BytesMut> {
        let mut cols = Vec::new();

        // 列数
        {
            let mut buffer = BytesMut::new();
            let column_count: RawInt<LenEnc> = RawInt::new(self.inner.len() as u64);
            let mut data = vec![];
            column_count.serialize(&mut data);
            buffer.extend_from_slice(&data);
            cols.push(buffer);
        }

        // 具体的列名
        for col in self.inner.iter() {
            cols.push(col.clone());
        }

        //
        if !capabilities.contains(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
            // Marker to set the end of metadata
            let mut buffer = BytesMut::new();
            let mut data = vec![];
            EofPacket::new(server_status_flags(), 0, capabilities).serialize(&mut data);
            buffer.extend_from_slice(&data);
            cols.push(buffer);
        }

        cols
    }
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub struct FeedbackTableRow {
    inner: Vec<FeedbackTableRowCell>,
}

impl<'a> Default for FeedbackTableRow {
    fn default() -> Self {
        Self { inner: Vec::new() }
    }
}

#[allow(unused)]
impl<'a> FeedbackTableRow {
    pub fn new(val: FeedbackTableRowCell) -> Self {
        let mut _self = Self { inner: Vec::new() };
        _self.add_cell(val);
        _self
    }

    pub fn add_cell(&mut self, val: FeedbackTableRowCell) {
        self.inner.push(val);
    }

    pub fn serialize(&self) -> BytesMut {
        let mut vals = BytesMut::new();
        for val in self.inner.iter() {
            let mut buffer = BytesMut::new();
            match val.clone() {
                FeedbackTableRowCell::Value(s) => {
                    let mut v = vec![];
                    let data: RawBytes<'_, LenEnc> = RawBytes::new(&*s);
                    data.serialize(&mut v);
                    buffer.extend_from_slice(&v);
                }

                FeedbackTableRowCell::Null => {
                    buffer.extend_from_slice(&[0xFB]);
                }
            }
            vals.extend_from_slice(&buffer);
        }
        vals
    }
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub enum FeedbackTableRowCell {
    Value(BytesMut),
    Null,
}

use oracle_common::consts::Charset;

use crate::dbms::{
    ObjectId,
    cols::{ColumnId, ColumnMeta, ConstraintFlags},
};

pub struct Table {
    pub table_id: ObjectId,
    pub tab_name: String,
    pub columns: Vec<ColumnMeta>,
    pub col_id: ColumnId,
    pub sql_text: String,
}

impl Table {
    pub fn new(table_id: ObjectId, tab_name: impl Into<String>) -> Self {
        Self {
            table_id,
            tab_name: tab_name.into(),
            columns: Vec::with_capacity(1024),
            sql_text: String::with_capacity(1024),
            col_id: ColumnId::default(),
        }
    }

    pub fn load_columns(&mut self) {}

    pub fn add_col(&mut self, mut col: ColumnMeta) {
        col.col_id = self.col_id.next();
        self.columns.push(col);
    }

    pub fn add_num_col(&mut self, name: impl Into<String>, precision: u8, scale: u8, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_num(self.col_id.next(), name, precision, scale, constraints))
    }

    pub fn add_bfile_col(&mut self, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_bfile(self.col_id.next(), name, max_len, constraints))
    }

    pub fn add_raw_col(&mut self, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_raw(self.col_id.next(), name, max_len, constraints))
    }

    pub fn add_date_col(&mut self, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_date(self.col_id.next(), name, max_len, constraints))
    }

    pub fn add_timestamp_col(&mut self, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_timestamp(self.col_id.next(), name, max_len, constraints))
    }

    pub fn add_timestamp_tz_col(&mut self, name: impl Into<String>, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_timestamp_tz(self.col_id.next(), name, max_len, constraints))
    }

    pub fn add_bool_col(&mut self, name: impl Into<String>, constraints: ConstraintFlags) {
        self.columns.push(ColumnMeta::new_bool(self.col_id.next(), name, constraints))
    }

    pub fn add_varchar_col(&mut self, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_varchar(self.col_id.next(), name, charset, max_len, constraints))
    }

    pub fn add_nvarchar_col(&mut self, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_nvarchar(self.col_id.next(), name, charset, max_len, constraints))
    }

    pub fn add_char_col(&mut self, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_char(self.col_id.next(), name, charset, max_len, constraints))
    }

    pub fn add_nchar_col(&mut self, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_nchar(self.col_id.next(), name, charset, max_len, constraints))
    }

    pub fn add_clob_col(&mut self, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_clob(self.col_id.next(), name, charset, max_len, constraints))
    }

    pub fn add_nclob_col(&mut self, name: impl Into<String>, charset: Charset, max_len: u32, constraints: ConstraintFlags) {
        self.columns
            .push(ColumnMeta::new_nclob(self.col_id.next(), name, charset, max_len, constraints))
    }
}

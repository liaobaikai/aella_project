//! Owner:
//!  -- tables:
//!  ----

use std::collections::HashMap;

use oracle_common::consts::OracleType;

pub struct Schema {
    pub schema_id: u16,
    pub schema_name: String,
    pub table_oids: Vec<u16>,
    pub tables: HashMap<u16, Table>,
}

impl Schema {
    pub fn new(schema_name: String) -> Self {
        Self { schema_id: 0, schema_name, table_oids: Vec::with_capacity(1024), tables: HashMap::with_capacity(1024) }
    }

    pub fn load_tables(&mut self) {
        for table_id in &self.table_oids {
            let table = Table::new(*table_id);
            self.tables.insert(*table_id, table);
        }
    }
}

pub struct Table {
    pub table_id: u16,
    pub columns: Vec<TableColumn>,
    pub sql_text: String,
}

impl Table {
    pub fn new(table_id: u16) -> Self {
        Self { table_id, columns: Vec::with_capacity(1024), sql_text: String::with_capacity(1024) }
    }

    pub fn load_columns(&mut self) {
        
    }
}

pub struct TableColumn {
    pub col_id: u16,
    pub col_name: String,
    pub data_type: OracleType,
}


fn load_directory(){
    let mut schemas = Vec::new();
    let mut schema = Schema::new("sys".to_string());
    schema.load_tables();
    schemas.push(schema);
}
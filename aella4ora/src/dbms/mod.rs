//! Owner:
//!  -- tables:
//!  ----
pub mod cols;
pub mod tab;
pub mod schemas;

use std::collections::HashMap;

use oracle_common::consts::Charset;

use crate::dbms::{cols::ConstraintFlags, tab::Table};

#[derive(Debug, PartialEq, Eq, Hash, Clone, Copy)]
pub struct ObjectId(pub u32);
impl ObjectId {
    pub fn new() -> Self {
        Self(0)
    }
    pub fn next_value(&mut self) -> u32 {
        self.0 += 1;
        self.0
    }

    pub fn next(&mut self) -> Self {
        self.0 += 1;
        Self(self.0)
    }
}

impl Default for ObjectId {
    fn default() -> Self {
        Self(0)
    }
}

pub struct Schema {
    pub schema_id: u16,
    pub schema_name: String,
    pub table_names: HashMap<ObjectId, String>,
    pub tables: HashMap<ObjectId, Table>,
}

impl Schema {
    pub fn new(schema_name: String) -> Self {
        Self {
            schema_id: 0,
            schema_name,
            table_names: HashMap::with_capacity(1024),
            tables: HashMap::with_capacity(1024),
        }
    }

    pub fn load_tables(&mut self) {
        for (id, table_name) in &self.table_names {
            let table = Table::new(*id, table_name);
            self.tables.insert(*id, table);
        }
    }

    pub fn add_table(&mut self, tab: Table) {
        self.tables.insert(tab.table_id, tab);
    }
}

fn load_directory() {
    let mut schemas = Vec::new();
    let mut schema = Schema::new("sys".to_string());
    schema.load_tables();
    schemas.push(schema);
}

fn add_sys_schema() {
    let mut object_id = ObjectId::default();
    let mut schema = Schema::new("SYS".to_string());

    //
    let mut tab_parameter = Table::new(object_id.next(), "V$PARAMETER");
    tab_parameter.add_num_col("NUM", 38, 0, ConstraintFlags::NOT_NULL);
    tab_parameter.add_varchar_col("NAME", Charset::AL32UTF8, 80, ConstraintFlags::NOT_NULL);
    // Parameter type:
    // 1 - Boolean
    // 2 - String
    // 3 - Integer
    // 4 - Parameter file
    // 5 - Reserved
    // 6 - Big integer
    tab_parameter.add_num_col("TYPE", 38, 0, ConstraintFlags::NOT_NULL);
    tab_parameter.add_varchar_col("VALUE", Charset::AL32UTF8, 4000, ConstraintFlags::default());
    tab_parameter.add_varchar_col("DISPLAY_VALUE", Charset::AL32UTF8, 4000, ConstraintFlags::default());
    tab_parameter.add_varchar_col("ISDEFAULT", Charset::AL32UTF8, 9, ConstraintFlags::NOT_NULL);
    schema.add_table(tab_parameter);

    //
    let mut tab_user = Table::new(object_id.next(), "USER$");
    tab_user.add_num_col("USER_ID", 38, 0, ConstraintFlags::NOT_NULL);
    tab_user.add_varchar_col("USERNAME", Charset::AL32UTF8, 128, ConstraintFlags::NOT_NULL);
    tab_user.add_varchar_col("PASSWORD", Charset::AL32UTF8, 4000, ConstraintFlags::default());
    tab_user.add_varchar_col("ACCOUNT_STATUS", Charset::AL32UTF8, 32, ConstraintFlags::NOT_NULL);
    tab_user.add_date_col("LOCK_DATE", 10, ConstraintFlags::default());
    tab_user.add_date_col("EXPIRY_DATE", 10, ConstraintFlags::default());
    tab_user.add_date_col("CREATED", 10, ConstraintFlags::NOT_NULL);
    tab_user.add_date_col("PASSWORD_CHANGE_DATE", 10, ConstraintFlags::default());
    tab_user.add_timestamp_tz_col("LAST_LOGIN", 10, ConstraintFlags::default());
    schema.add_table(tab_user);
}

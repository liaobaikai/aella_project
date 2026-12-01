pub enum QueryColumnType {
    ALL,
    COLUMNS(Vec<String>),
}

#[cfg(test)]
mod tests {
    use oracle_common::{
        consts::{FieldVersion, ProtoVersion}, io::{MyDeserialize, ParseBuf}, packets::{ PacketContext, PacketData},
    };
use sqlparser::{ast::{SetExpr, Statement}, dialect::GenericDialect, parser::Parser};

    #[test]
    fn test_select() {
        let data = [
            0, 0, 1, 105, 6, 0, 0, 0, 0, 0, 3, 94, 7, 97, 128, 0, 0, 0, 0, 0, 0, 254, 255, 255,
            255, 255, 255, 255, 255, 23, 0, 0, 0, 0, 0, 0, 0, 254, 255, 255, 255, 255, 255, 255,
            255, 13, 0, 0, 0, 0, 0, 0, 0, 254, 255, 255, 255, 255, 255, 255, 255, 254, 255, 255,
            255, 255, 255, 255, 255, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 254, 255, 255, 255, 255, 255,
            255, 255, 0, 0, 0, 0, 0, 0, 0, 0, 254, 255, 255, 255, 255, 255, 255, 255, 254, 255,
            255, 255, 255, 255, 255, 255, 96, 238, 91, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 254,
            255, 255, 255, 255, 255, 255, 255, 254, 255, 255, 255, 255, 255, 255, 255, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 23, 115, 101, 108, 101,
            99, 116, 32, 42, 32, 102, 114, 111, 109, 32, 118, 36, 118, 101, 114, 115, 105, 111,
            110, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 128, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];

        let data_packet = DataPacket::deserialize(
            PacketContext::with_field_version(
                true,
                ProtoVersion::VERSION_12C_2,
                FieldVersion::Version_12_2_ext1,
                0,
            ),
            &mut ParseBuf(&data),
        )
        .unwrap();

        match data_packet.read_data(false).unwrap() {
            PacketData::Function(data) => {
                match data.read_data().unwrap() {
                    FunctionData::Execute(exec) => {
                        println!("{:#?}", exec);
                        let sql = exec.sql.as_str();
                        let dialect = GenericDialect {};
                        let ast = Parser::parse_sql(&dialect, &sql).unwrap();
                        println!("AST: {:#?}", ast);

                        for query in &ast {
                            match query {
                                Statement::Query(q) => {
                                    match &*q.body {
                                        SetExpr::Select(a) => {
                                            println!("{:#?}", a);
                                        }
                                        x => { println!("Unsupport query body: {}", x) }
                                    }
                                }
                                x => { println!("Unsupport statement: {}", x) }
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        

    
    }

    #[test]
    fn test_shutdown() {
        let data = [0, 0, 0, 29, 6, 0, 0, 0, 0, 0, 3, 49, 7, 2, 0, 0, 0, 0, 0, 0, 0, 254, 255, 255, 255, 255, 255, 255, 255];

        let data_packet = DataPacket::deserialize(
            PacketContext::with_field_version(
                true,
                oracle_common::packets::ProtoVersion::VERSION_12C_2,
                oracle_common::packets::capabilities::FieldVersion::Version_12_2_ext1,
                0,
            ),
            &mut ParseBuf(&data),
        )
        .unwrap();

        match data_packet.read_data(false).unwrap() {
            PacketData::Function(data) => {
                match data.read_data().unwrap() {
                    FunctionData::Execute(exec) => {
                        println!("{:#?}", exec);
                        let sql = exec.sql.as_str();
                        let dialect = GenericDialect {};
                        let ast = Parser::parse_sql(&dialect, &sql).unwrap();
                        println!("AST: {:#?}", ast);

                        for query in &ast {
                            match query {
                                Statement::Query(q) => {
                                    match &*q.body {
                                        SetExpr::Select(a) => {
                                            println!("{:#?}", a);
                                        }
                                        x => { println!("Unsupport query body: {}", x) }
                                    }
                                }
                                x => { println!("Unsupport statement: {}", x) }
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        

    
    }
}

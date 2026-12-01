#[cfg(test)]
mod tests {

    pub enum Statement {
        AlterDatabase
    }

    

    #[test]
    fn test_alter_database(){
        let sql = "ALTER     DATABASE CLOSE NORMAL";

        
        for token in sql.split_ascii_whitespace() {
            println!("token: {}", token);
        }

        // let dialect = OracleDialect {};
        // let ast = Parser::parse_sql(&dialect, sql).unwrap();
        // println!("ast: {:#?}", ast);
    }
}
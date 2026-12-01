use thiserror::Error;

/// Result type alias using our Error type
pub type Result<T> = std::result::Result<T, Error>;

/// Main error type for the Oracle driver
#[derive(Error, Debug)]
#[allow(missing_docs)]
pub enum Error {

    // 致命错误，退出程序：00001 - 00599
    // =============================================
    /// 00001 无效的配置文件
    #[error("err-00001: invalid aella.toml configuration file path: {0}")] 
    FatalErrCommonConfig(String),

    /// 00002 无效的log4rs配置文件
    #[error("err-00002: invalid log4rs.toml configuration file path: {0}")] 
    FatalErrLog4rsConfig(String),

    #[error("AERR-00001: invalid database type: {0}")]
    UnknownDatabaseFlags(u8),

    // 服务角色错误：10000 - 19999
    // =============================================

    // 客户角色错误：20000 - 29999
    // =============================================

}


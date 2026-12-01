use thiserror::Error;

pub type Result<T, E = Error> = core::result::Result<T, E>;

impl From<oracle_common::error::Error> for Error {
    fn from(e: oracle_common::error::Error) -> Self {
        Self::NativeError(e)
    }
}



#[derive(Debug, Error)]
pub enum Error {
    // 00001-10000 Use list:
    //   00001-00099: Aella Server errors
    //   00100-00199: Parameter errors
    //   00200-10000: reserved.
    
    // ======================================
    // Aella Server errors
    // ======================================
    // ALA-00001: {} is already running.
    // ALA-00002: The config file is not set
    // ALA-00003: The config file {} is not exists
    // ALA-00004: Pid file is not set
    // ALA-00005: The log4rs file is not set
    // ALA-00006: The log4rs file {} is not exists
    #[allow(unused)]
    #[error("ALA-00007: password file {0} not found")]
    PasswordFileNotFound(String),

    #[error(
        "ALA-00008: invalid password file size for password file '{file}': expected {expected:?}, got {actual:?}"
    )]
    InvalidPasswordFileSize {
        file: String,
        expected: usize,
        actual: usize,
    },

    #[error("ALA-00009: password file '{file}' too large, size {size}")]
    PasswordFileTooLarge { file: String, size: u64 },

    #[error("ALA-00010: ais file '{file}' too large, size {size}")]
    AellaInstanceStatusFileTooLarge { file: String, size: u64 },

    #[error("ALA-00011: FAL file '{file}' too large, size {size}")]
    FetchArchiveLogFileTooLarge { file: String, size: u64 },

    #[allow(unused)]
    #[error("ALA-00012: unknown parameter {0}")]
    UnknownParameterName(String),

    #[error("ALA-00013: invalid value a for parameter {0}, {1}")]
    InvalidParameterValue(String, String),

    /// Packet too short to contain valid header
    #[error("ALA-10012: packet too short: expected at least {expected} bytes, got {actual}")]
    PacketTooShort { expected: usize, actual: usize },

    #[error("ALA-00014: Failed to parse TNS string: {0}")]
    TNSConnectDescriptorParseFailed(String),

    #[error(
        "ALA-00015: listener {port} does not currently know of service {service_name:?} requested in connect descriptor"
    )]
    UnknownService { service_name: String, port: u16 },

    #[error("ALA-00016: violated protocol: expected {expected}, got {actual}")]
    ViolatedProtocolError { expected: String, actual: String },

    #[error("ALA-00017: Logoff")]
    Logoff,

    #[error("ALA-00018: Eof")]
    Eof,

    #[allow(unused)]
    #[error("ALA-00019: Interrupt")]
    Interrupt,

    #[error("ALA-00020: {0}")]
    NativeError(oracle_common::error::Error),

    #[error("ALA-00021: decrypt error: {0}")]
    DecryptError(String),

    #[error("ALA-00022: violated protocol")]
    ProtocolError,

    #[error("ALA-00023: FAL file format error")]
    FALFileFormatError,

    #[error("ALA-00024: Connection buffer overflow (> {0}MB), dropping connection")]
    ConnectionBufferOverflowError(usize),

    #[allow(unused)]
    #[error("ALA-00025: {0}")]
    SQLParserError(String),

    #[error("ALA-00026: encrypt error: {0}")]
    EncryptError(String),

    // #[error("ALA-00027: invalid password: {0}")]
    // InvalidPassword(String),


    // #[error("ALA-00017: unexpected message: phase={phase}, message={message}")]
    // UnexpectedMessage {
    //     phase: ConnectionLifecycle,
    //     message: Message,
    // },

    #[allow(unused)]
    #[error("ALA-80001: parse error: {0} not supported")]
    NotSupported(String),

    #[allow(unused)]
    #[error("ALA-80002: RFS mode {0} not supported")]
    NotSupportedRFSMode(String),

    #[allow(unused)]
    #[error("ALA-80003: invalid data: {0}")]
    InvalidDataOnRFS(String),

    // Auth...
    #[error("ALA-20001: password hash decode error: {0}")]
    PasswordHashHexDecodeError(String),

    #[error("ALA-20002: session key encrypt error: {0}")]
    SessionKeyEncryptError(String),

    #[allow(unused)]
    #[error("ALA-20003: missing {0} on AuthPhaseTwo")]
    MissKeyOnAuthPhaseTwo(String),

    #[error("ALA-20003: decode {0} error on AuthPhaseTwo: {1}")]
    DecodeKeyHexOnAuthPhaseTwo(String, String),

    /// Authentication failed
    #[error("ALA-20004: authentication failed: {0}")]
    #[allow(unused)]
    AuthenticationFailed(String),

    /// Invalid credentials
    #[error("ALA-20005: invalid username or password")]
    InvalidCredentials,

    #[error("ALA-20006: invalid password salt: length = {0}")]
    InvalidPasswordSaltLength(usize),

    #[error("ALA-20007: invalid password hash: length = {0}")]
    InvalidPasswordHashLength(usize),

    #[error("ALA-20008: No idle sid on 1 .. 4294967295")]
    NoIdleSIDError,

    #[error("ALA-20009: Aella initialization or shutdown in progress")]
    ShutdownInProgress,

    // ORA-01031
    #[allow(unused)]
    #[error("ALA-20010: insufficient privileges")]
    InsufficientPrivileges,

    // ======================================
    //
    // ======================================
    #[error("ALA-90001: DGID mismatch between destination setting and target database")]
    InvalidDGID(u32),


    #[error("ALA-90003: decompress error: {0}")]
    CodecDecompressError(String),

    // ======================================
    // IO | Network
    // ======================================
    #[error("ALA-90004: net write error: {0}")]
    NetworkWriteError(String),

    #[error("ALA-90005: net read error: {0}")]
    NetworkReadError(String),

    #[error("ALA-90006: The connection was aborted by client")]
    ConnectionAborted,

    #[error("ALA-90007: net read timeout: Idle time exceeds {0} seconds")]
    NetworkReadTimeout(u64),

    #[allow(dead_code)]
    #[error("ALA-92001: invalid block size: {0}")]
    InvalidBlockSize(u32),

    #[allow(dead_code)]
    #[error("ALA-93001: invalid {0}: {1}")]
    RedoParseError(String, String),

    // ======================================
    // Date
    // ======================================
    #[allow(dead_code)]
    #[error("ALA-94001: invalid date: {0}")]
    InvalidDate(String),

    #[error("ALA-94002: invalid timezone: {0}")]
    InvalidTimezone(String),

    // ======================================
    // File
    // ======================================
    #[allow(dead_code)]
    #[error("ALA-95001: file metadata failed: {0}: {1}")]
    FileMetadataError(String, anyhow::Error),
    #[error("ALA-95002: file remove failed: {0}: {1}")]
    FileRemoveError(String, anyhow::Error),
    #[error("ALA-95003: file open failed: {0}: {1}")]
    FileOpenError(String, anyhow::Error),
    #[error("ALA-95004: file read failed: {0}: {1}")]
    FileReadError(String, anyhow::Error),
    #[error("ALA-95005: file write failed: {0}: {1}")]
    FileWriteError(String, anyhow::Error),
    #[error("ALA-95006: file seek failed: {0}: {1}")]
    FileSeekError(String, anyhow::Error),
    #[error("ALA-95007: dir create failed: {0}: {1}")]
    DirCreateError(String, anyhow::Error),
    #[error("ALA-95008: file rename failed: {0}: {1}")]
    FileRenameError(String, anyhow::Error),
}

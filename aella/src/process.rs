#[allow(non_camel_case_types)]
#[repr(u8)]
#[derive(Debug, Clone, Eq, PartialEq, Hash, Default)]
pub enum ProcessCommand {
    #[default]
    Init,
    Daemon,
    SlaveIO(Option<String>),
    Query,
    Sleep,
    BinlogDump,
    BinlogDumpGTID,
}

impl ToString for ProcessCommand {
    fn to_string(&self) -> String {
        match self {
            ProcessCommand::BinlogDump => "Binlog Dump".to_owned(),
            ProcessCommand::BinlogDumpGTID => "Binlog Dump GTID".to_owned(),
            ProcessCommand::SlaveIO(ch) => match ch {
                Some(ch) => format!("Slave IO ({})", ch),
                None => "Slave IO".to_owned(),
            },
            x => format!("{:?}", x),
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct Process {
    pid: u32,
    user: String,
    host: String,
    command: ProcessCommand,
    time: u32,
    state: String,
    info: String,
}

#[allow(unused)]
impl Process {

    pub fn new(pid: u32, user: String, host: String) -> Self {
        Self { pid, user, host, command: ProcessCommand::Sleep, time: 0, state: "".to_owned(), info: "".to_owned() }
    }

    pub fn pid(&self) -> u32 {
        self.pid
    }

    pub fn user(&self) -> &String {
        &self.user
    }

    pub fn host(&self) -> &String {
        &self.host
    }

    pub fn command(&self) -> &ProcessCommand {
        &self.command
    }

    pub fn state(&self) -> &String {
        &self.state
    }

    pub fn info(&self) -> &String {
        &self.info
    }

    pub fn time(&self) -> u32 {
        self.time
    }

    pub fn with_pid(mut self, pid: u32) -> Self {
        self.pid = pid;
        self
    }

    pub fn with_user(mut self, user: &str) -> Self {
        self.user = user.to_string();
        self
    }

    pub fn with_host(mut self, host: &str) -> Self {
        self.host = host.to_string();
        self
    }

    pub fn with_command(mut self, command: ProcessCommand) -> Self {
        self.command = command;
        self
    }

    pub fn with_state(mut self, state: &str) -> Self {
        self.state = state.to_string();
        self
    }

    pub fn with_info(mut self, info: &str) -> Self {
        self.info = info.to_string();
        self
    }

    pub fn with_time(mut self, time: u32) -> Self {
        self.time = time;
        self
    }
}

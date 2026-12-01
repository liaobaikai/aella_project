//! Native Windows service support.
//!
//! aella is both the service and the tool that installs it:
//!
//!   aella service install -c <file> -l <file> -P <file>   run elevated
//!   aella service status | start | stop | uninstall
//!   aella service run -c <file> -l <file> -P <file>       started by the SCM
//!
//! "service run" speaks the service control protocol inside this process, so
//! no wrapper such as nssm or winsw is needed.

#![cfg(windows)]

use std::{
    env,
    ffi::{OsStr, c_void},
    fs, io,
    os::windows::ffi::OsStrExt,
    path::{self, PathBuf},
    process, ptr,
    sync::{
        OnceLock,
        atomic::{AtomicIsize, Ordering},
    },
};

use anyhow::{Context, Result, bail};
use fslock::LockFile;

use crate::{BUILD_MODE, ServiceAction, ServiceFiles, get_enabled_features};

// ---------------------------------------------------------------------------
// advapi32
//
// The service control API is a dozen calls, so they are declared here instead
// of pulling in another crate. The access masks and states are the values from
// winsvc.h.
// ---------------------------------------------------------------------------

#[repr(C)]
struct ServiceStatus {
    service_type: u32,
    current_state: u32,
    controls_accepted: u32,
    win32_exit_code: u32,
    service_specific_exit_code: u32,
    checkpoint: u32,
    wait_hint: u32,
}

impl ServiceStatus {
    fn new(state: u32, accepted: u32, exit_code: u32, wait_hint: u32) -> Self {
        Self {
            service_type: SERVICE_WIN32_OWN_PROCESS,
            current_state: state,
            controls_accepted: accepted,
            win32_exit_code: exit_code,
            service_specific_exit_code: 0,
            checkpoint: 0,
            wait_hint,
        }
    }

    fn empty() -> Self {
        Self::new(0, 0, 0, 0)
    }
}

#[repr(C)]
struct ServiceTableEntry {
    name: *const u16,
    procedure: Option<extern "system" fn(u32, *mut *mut u16)>,
}

#[repr(C)]
struct ServiceDescription {
    description: *const u16,
}

type ControlHandler = Option<extern "system" fn(u32, u32, *const c_void, *const c_void) -> u32>;

#[link(name = "advapi32")]
unsafe extern "system" {
    fn OpenSCManagerW(machine: *const u16, database: *const u16, access: u32) -> isize;
    fn CreateServiceW(
        scm: isize,
        name: *const u16,
        display_name: *const u16,
        access: u32,
        service_type: u32,
        start_type: u32,
        error_control: u32,
        bin_path: *const u16,
        load_order_group: *const u16,
        tag_id: *const u32,
        dependencies: *const u16,
        account: *const u16,
        password: *const u16,
    ) -> isize;
    fn OpenServiceW(scm: isize, name: *const u16, access: u32) -> isize;
    fn DeleteService(service: isize) -> i32;
    fn StartServiceW(service: isize, num_args: u32, args: *const *const u16) -> i32;
    fn ControlService(service: isize, control: u32, status: *mut ServiceStatus) -> i32;
    fn QueryServiceStatus(service: isize, status: *mut ServiceStatus) -> i32;
    fn CloseServiceHandle(handle: isize) -> i32;
    fn ChangeServiceConfig2W(service: isize, level: u32, info: *const c_void) -> i32;
    fn RegisterServiceCtrlHandlerExW(
        name: *const u16,
        handler: ControlHandler,
        context: *const c_void,
    ) -> isize;
    fn SetServiceStatus(handle: isize, status: *const ServiceStatus) -> i32;
    fn StartServiceCtrlDispatcherW(table: *const ServiceTableEntry) -> i32;
}

const SC_MANAGER_CONNECT: u32 = 0x0001;
const SC_MANAGER_CREATE_SERVICE: u32 = 0x0002;

const SERVICE_ALL_ACCESS: u32 = 0x000F_01FF;
const SERVICE_QUERY_STATUS: u32 = 0x0004;
const SERVICE_START: u32 = 0x0010;
const SERVICE_STOP: u32 = 0x0020;
const DELETE: u32 = 0x0001_0000;

const SERVICE_WIN32_OWN_PROCESS: u32 = 0x0010;
const SERVICE_AUTO_START: u32 = 0x0002;
const SERVICE_DEMAND_START: u32 = 0x0003;
const SERVICE_DISABLED: u32 = 0x0004;
const SERVICE_ERROR_NORMAL: u32 = 0x0001;

const SERVICE_STOPPED: u32 = 0x0001;
const SERVICE_START_PENDING: u32 = 0x0002;
const SERVICE_STOP_PENDING: u32 = 0x0003;
const SERVICE_RUNNING: u32 = 0x0004;
const SERVICE_CONTINUE_PENDING: u32 = 0x0005;
const SERVICE_PAUSE_PENDING: u32 = 0x0006;
const SERVICE_PAUSED: u32 = 0x0007;

const SERVICE_ACCEPT_STOP: u32 = 0x0001;
const SERVICE_ACCEPT_SHUTDOWN: u32 = 0x0004;

const SERVICE_CONTROL_STOP: u32 = 0x0001;
const SERVICE_CONTROL_INTERROGATE: u32 = 0x0004;
const SERVICE_CONTROL_SHUTDOWN: u32 = 0x0005;

const SERVICE_CONFIG_DESCRIPTION: u32 = 1;

const NO_ERROR: u32 = 0;
const ERROR_ACCESS_DENIED: i32 = 5;
const ERROR_CALL_NOT_IMPLEMENTED: u32 = 120;
const ERROR_SERVICE_ALREADY_RUNNING: i32 = 1056;
const ERROR_SERVICE_DOES_NOT_EXIST: i32 = 1060;
const ERROR_SERVICE_NOT_ACTIVE: i32 = 1062;
const ERROR_SERVICE_EXISTS: i32 = 1073;

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

fn wide(text: &str) -> Vec<u16> {
    OsStr::new(text).encode_wide().chain(Some(0)).collect()
}

fn last_error() -> io::Error {
    io::Error::last_os_error()
}

fn absolute(value: Option<PathBuf>, what: &str) -> Result<PathBuf> {
    let Some(value) = value else {
        bail!("the {what} is not set");
    };
    Ok(std::path::absolute(&value)?)
}

fn files(files: ServiceFiles) -> Result<(PathBuf, PathBuf, PathBuf)> {
    Ok((
        absolute(files.config_file, "config file")?,
        absolute(files.log4rs_file, "log4rs file")?,
        absolute(files.pid_file, "pid file")?,
    ))
}

fn open_scm(access: u32) -> Result<isize> {
    let scm = unsafe { OpenSCManagerW(ptr::null(), ptr::null(), access) };
    if scm == 0 {
        let error = last_error();
        if error.raw_os_error() == Some(ERROR_ACCESS_DENIED) {
            bail!("access denied, run this from an elevated shell");
        }
        return Err(error).context("cannot open the service control manager");
    }
    Ok(scm)
}

fn open_service(scm: isize, name: &str, access: u32) -> Result<isize> {
    let name_w = wide(name);
    let service = unsafe { OpenServiceW(scm, name_w.as_ptr(), access) };
    if service == 0 {
        let error = last_error();
        if error.raw_os_error() == Some(ERROR_SERVICE_DOES_NOT_EXIST) {
            bail!("the service {name} is not installed");
        }
        return Err(error).context(format!("cannot open the service {name}"));
    }
    Ok(service)
}

// ---------------------------------------------------------------------------
// command line entry point
// ---------------------------------------------------------------------------

pub fn handle(action: ServiceAction) -> Result<()> {
    match action {
        ServiceAction::Install {
            name,
            display_name,
            start_type,
            files: service_files,
        } => install(&name, &display_name, &start_type, service_files),
        ServiceAction::Uninstall { name } => uninstall(&name),
        ServiceAction::Start { name } => start(&name),
        ServiceAction::Stop { name } => stop(&name),
        ServiceAction::Status { name } => status(&name),
        ServiceAction::Run {
            name,
            files: service_files,
        } => run(&name, service_files),
    }
}

fn install(
    name: &str,
    display_name: &str,
    start_type: &str,
    service_files: ServiceFiles,
) -> Result<()> {
    let exe = env::current_exe().context("cannot locate the running aella executable")?;
    let (config_file, log4rs_file, pid_file) = files(service_files)?;

    for path in [&config_file, &log4rs_file] {
        if !path.is_file() {
            bail!("{} does not exist", path.display());
        }
    }
    if let Some(parent) = pid_file.parent() {
        if !parent.is_dir() {
            bail!("the directory {} does not exist", parent.display());
        }
    }

    let start_type = match start_type.to_ascii_lowercase().as_str() {
        "auto" | "automatic" => SERVICE_AUTO_START,
        "manual" | "demand" => SERVICE_DEMAND_START,
        "disabled" => SERVICE_DISABLED,
        other => bail!("unknown start type {other:?}, use auto, manual or disabled"),
    };

    // The SCM stores this as the service image path. Everything has to be
    // absolute here: a service does not start in the directory it was
    // installed from.
    let image_path = format!(
        "\"{}\" service run --name \"{}\" -c \"{}\" -l \"{}\" -P \"{}\"",
        exe.display(),
        name,
        config_file.display(),
        log4rs_file.display(),
        pid_file.display()
    );

    let name_w = wide(name);
    let display_w = wide(display_name);
    let image_w = wide(&image_path);

    let scm =
        open_scm(SC_MANAGER_CONNECT | SC_MANAGER_CREATE_SERVICE).map_err(|e| anyhow::anyhow!(e))?;
    let service = unsafe {
        CreateServiceW(
            scm,
            name_w.as_ptr(),
            display_w.as_ptr(),
            SERVICE_ALL_ACCESS,
            SERVICE_WIN32_OWN_PROCESS,
            start_type,
            SERVICE_ERROR_NORMAL,
            image_w.as_ptr(),
            ptr::null(),
            ptr::null(),
            ptr::null(),
            ptr::null(),
            ptr::null(),
        )
    };

    if service == 0 {
        let error = last_error();
        unsafe {
            CloseServiceHandle(scm);
        }
        if error.raw_os_error() == Some(ERROR_SERVICE_EXISTS) {
            bail!("the service {name} already exists, run aella service uninstall first");
        }
        return Err(error).context(format!("cannot install the service {name}"));
    }

    let description_w = wide(&format!("{display_name} ({name})"));
    let description = ServiceDescription {
        description: description_w.as_ptr(),
    };
    let described = unsafe {
        ChangeServiceConfig2W(
            service,
            SERVICE_CONFIG_DESCRIPTION,
            (&description as *const ServiceDescription).cast::<c_void>(),
        )
    };

    // Restart the server when it dies, the same thing nssm or systemd would do
    let _ = process::Command::new("sc.exe")
        .args([
            "failure",
            name,
            "reset=",
            "86400",
            "actions=",
            "restart/60000/restart/120000/restart/300000",
        ])
        .status();
    let _ = process::Command::new("sc.exe")
        .args(["failureflag", name, "1"])
        .status();

    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(scm);
    }

    println!("Service {name} installed.");
    if described == 0 {
        println!("  warning: could not set the description");
    }
    println!("  image    : {image_path}");
    println!(
        "  start    : {}",
        match start_type {
            SERVICE_AUTO_START => "auto",
            SERVICE_DEMAND_START => "manual",
            _ => "disabled",
        }
    );
    println!("  account  : LocalSystem");
    println!("Start it with: aella service start --name {name}");
    println!("The server keeps its logs and pid file where the config says:");
    println!("  config   : {}", config_file.display());
    println!("  log4rs   : {}", log4rs_file.display());
    println!("  pid file : {}", pid_file.display());
    Ok(())
}

fn uninstall(name: &str) -> Result<()> {
    let scm = open_scm(SC_MANAGER_CONNECT)?;
    let service = match open_service(scm, name, DELETE | SERVICE_STOP | SERVICE_QUERY_STATUS) {
        Ok(service) => service,
        Err(e) => {
            unsafe {
                CloseServiceHandle(scm);
            }
            return Err(e);
        }
    };

    // ask it to stop first, it does not matter when it is not running
    let mut status = ServiceStatus::empty();
    unsafe {
        ControlService(service, SERVICE_CONTROL_STOP, &mut status);
    }

    let deleted = unsafe { DeleteService(service) };
    let error = last_error();
    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(scm);
    }
    if deleted == 0 {
        return Err(error).context(format!("cannot remove the service {name}"));
    }

    println!("Service {name} removed.");
    Ok(())
}

fn start(name: &str) -> Result<()> {
    let scm = open_scm(SC_MANAGER_CONNECT)?;
    let service = match open_service(scm, name, SERVICE_START | SERVICE_QUERY_STATUS) {
        Ok(service) => service,
        Err(e) => {
            unsafe {
                CloseServiceHandle(scm);
            }
            return Err(e);
        }
    };

    let started = unsafe { StartServiceW(service, 0, ptr::null()) };
    let error = last_error();
    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(scm);
    }
    if started == 0 {
        if error.raw_os_error() == Some(ERROR_SERVICE_ALREADY_RUNNING) {
            println!("Service {name} is already running.");
            return Ok(());
        }
        return Err(error).context(format!("cannot start the service {name}"));
    }

    println!("Service {name} started.");
    println!("Check it with: aella service status --name {name}");
    Ok(())
}

fn stop(name: &str) -> Result<()> {
    let scm = open_scm(SC_MANAGER_CONNECT)?;
    let service = match open_service(scm, name, SERVICE_STOP | SERVICE_QUERY_STATUS) {
        Ok(service) => service,
        Err(e) => {
            unsafe {
                CloseServiceHandle(scm);
            }
            return Err(e);
        }
    };

    let mut status = ServiceStatus::empty();
    let stopped = unsafe { ControlService(service, SERVICE_CONTROL_STOP, &mut status) };
    let error = last_error();
    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(scm);
    }
    if stopped == 0 {
        if error.raw_os_error() == Some(ERROR_SERVICE_NOT_ACTIVE) {
            println!("Service {name} is not running.");
            return Ok(());
        }
        return Err(error).context(format!("cannot stop the service {name}"));
    }

    println!("Service {name} is stopping.");
    Ok(())
}

fn status(name: &str) -> Result<()> {
    let scm = open_scm(SC_MANAGER_CONNECT)?;
    let service = match open_service(scm, name, SERVICE_QUERY_STATUS) {
        Ok(service) => service,
        Err(e) => {
            unsafe {
                CloseServiceHandle(scm);
            }
            return Err(e);
        }
    };

    let mut status = ServiceStatus::empty();
    let queried = unsafe { QueryServiceStatus(service, &mut status) };
    let error = last_error();
    unsafe {
        CloseServiceHandle(service);
        CloseServiceHandle(scm);
    }
    if queried == 0 {
        return Err(error).context(format!("cannot query the service {name}"));
    }

    let state = match status.current_state {
        SERVICE_STOPPED => "stopped",
        SERVICE_START_PENDING => "start pending",
        SERVICE_STOP_PENDING => "stop pending",
        SERVICE_RUNNING => "running",
        SERVICE_CONTINUE_PENDING => "continue pending",
        SERVICE_PAUSE_PENDING => "pause pending",
        SERVICE_PAUSED => "paused",
        _ => "unknown",
    };

    println!("Service {name} is {state}.");
    Ok(())
}

// ---------------------------------------------------------------------------
// the service itself
// ---------------------------------------------------------------------------

static SERVICE_NAME: OnceLock<Vec<u16>> = OnceLock::new();
static SERVICE_FILES: OnceLock<(PathBuf, PathBuf, PathBuf)> = OnceLock::new();
static STATUS_HANDLE: AtomicIsize = AtomicIsize::new(0);

fn run(name: &str, service_files: ServiceFiles) -> Result<()> {
    let (config_file, log4rs_file, pid_file) = files(service_files)?;
    let _ = SERVICE_NAME.set(wide(name));
    let _ = SERVICE_FILES.set((config_file, log4rs_file, pid_file));

    // A service inherits the machine environment, not the shell one, while the
    // config file and the log4rs file both expand ${basedir}: derive it the
    // same way the startup scripts do, from the directory above the binary.
    if let Some(basedir) = env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().and_then(|bin| bin.parent()).map(PathBuf::from))
    {
        if basedir.is_dir() {
            unsafe {
                env::set_var("basedir", &basedir);
            }
        }
    }

    let name_w = SERVICE_NAME.get().context("the service name is not set")?;
    let table = [
        ServiceTableEntry {
            name: name_w.as_ptr(),
            procedure: Some(service_main),
        },
        ServiceTableEntry {
            name: ptr::null(),
            procedure: None,
        },
    ];

    let dispatched = unsafe { StartServiceCtrlDispatcherW(table.as_ptr()) };
    if dispatched == 0 {
        return Err(last_error()).context(
            "cannot connect to the service control manager, this command is started by the service",
        );
    }
    Ok(())
}

fn report(state: u32, accepted: u32, exit_code: u32, wait_hint: u32) -> Result<()> {
    let handle = STATUS_HANDLE.load(Ordering::SeqCst);
    if handle == 0 {
        return Ok(());
    }
    let status = ServiceStatus::new(state, accepted, exit_code, wait_hint);
    let reported = unsafe { SetServiceStatus(handle, &status) };
    if reported == 0 {
        return Err(last_error()).context("cannot report the service status");
    }
    Ok(())
}

extern "system" fn control_handler(
    control: u32,
    _event_type: u32,
    _event_data: *const c_void,
    _context: *const c_void,
) -> u32 {
    match control {
        SERVICE_CONTROL_STOP | SERVICE_CONTROL_SHUTDOWN => {
            let _ = report(SERVICE_STOP_PENDING, 0, 0, 10_000);
            log::info!("Aella Server is stopping.");
            // aella has no graceful shutdown path, the shell scripts stop the
            // server by killing the pid: do the same here. The kernel releases
            // the pid file lock when the process goes away.
            process::exit(0);
        }
        SERVICE_CONTROL_INTERROGATE => NO_ERROR,
        _ => ERROR_CALL_NOT_IMPLEMENTED,
    }
}

extern "system" fn service_main(_argc: u32, _argv: *mut *mut u16) {
    let result = service_main_impl();
    let code = match result {
        Ok(()) => 0,
        Err(ref e) => {
            // a service has no console, this line only helps when the entry
            // point is exercised from a console while debugging
            eprintln!("{e:?}");
            1
        }
    };
    report(SERVICE_STOPPED, 0, code as u32, 0).ok();
    process::exit(code);
}

fn service_main_impl() -> Result<()> {
    let name_w = SERVICE_NAME.get().context("the service name is not set")?;
    let handle = unsafe {
        RegisterServiceCtrlHandlerExW(name_w.as_ptr(), Some(control_handler), ptr::null())
    };
    if handle == 0 {
        return Err(last_error()).context("cannot register the service control handler");
    }
    STATUS_HANDLE.store(handle, Ordering::SeqCst);

    let accepted = SERVICE_ACCEPT_STOP | SERVICE_ACCEPT_SHUTDOWN;
    report(SERVICE_START_PENDING, 0, 0, 3_000)?;
    report(SERVICE_RUNNING, accepted, 0, 0)?;

    let (config_file, log4rs_file, pid_file) = SERVICE_FILES
        .get()
        .context("the service files are not set")?
        .clone();

    // The same start up the server subcommand performs, see main.rs. It is
    // written out here because the service has to keep the server inside this
    // very process: the service control manager watches this process and
    // nothing else.
    if !log4rs_file.exists() {
        bail!(
            "ALA-00006: The log4rs file {} is not exists",
            log4rs_file.display()
        );
    }
    let _ = log4rs::init_file(&log4rs_file, Default::default())?;
    let (git_commit_short_version, _) = env!("GIT_COMMIT").split_at(8);
    log::info!("{}:", env!("CARGO_PKG_DESCRIPTION"));
    log::info!(" Version:         \t{} oracle {}", env!("CARGO_PKG_VERSION"), oracle_common::version());
    log::info!(" Rustc version:   \t{}", env!("RUSTC_VERSION"));
    log::info!(" Cargo version:   \t{}", env!("CARGO_VERSION"));
    log::info!(" Git commit:      \t{}", git_commit_short_version);
    log::info!(" Built:           \t{}, {}", BUILD_MODE, env!("BUILD_TIME"));
    log::info!(
        " OS/Arch:         \t{}/{}",
        env::consts::OS,
        env::consts::ARCH
    );
    log::info!(" OS product name: \t{}", env!("OS_PRODUCT_NAME"));
    log::info!(" Features:        \t{}", get_enabled_features().join(","));
    log::info!(
        "Using log4rs file {:?}",
        path::absolute(&log4rs_file)?.display()
    );

    if !config_file.exists() {
        bail!(
            "ALA-00003: The config file {} is not exists",
            config_file.display()
        );
    }

    let port = {
        use crate::orad::param::{init_global_sysvars, sysvars};
        init_global_sysvars(config_file)?;
        sysvars().port()
    };

    let mut pid_lock = LockFile::open(&pid_file)?;
    if !pid_lock.try_lock_with_pid()? {
        // 锁文件失败
        let pid = fs::read_to_string(&pid_file)?;
        bail!(
            "ALA-00001: {} is already running. [pid {}]\nBye.",
            env!("CARGO_PKG_DESCRIPTION"),
            pid.trim_end_matches("\n")
        );
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    if let Err(e) = runtime.block_on(crate::orad::init_server(port)) {
        log::error!("{} startup failed, {e}", env!("CARGO_PKG_DESCRIPTION"));
        pid_lock.unlock()?;
        bail!("{} startup failed, {e}", env!("CARGO_PKG_DESCRIPTION"));
    }

    pid_lock.unlock()?;
    Ok(())
}

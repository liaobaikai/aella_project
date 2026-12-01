#[cfg(not(feature = "dev"))]
use std::ffi::{CStr, CString};
#[cfg(not(feature = "dev"))]
use std::ops::Div;
#[cfg(not(feature = "dev"))]
use std::os::raw::{c_char, c_int, c_longlong, c_ulonglong, c_void};
use std::time::Duration;
#[cfg(not(feature = "dev"))]
use std::{io, ptr};

#[cfg(not(feature = "dev"))]
use anyhow::anyhow;
#[cfg(not(feature = "dev"))]
use chrono::{Local, Timelike};
#[cfg(not(feature = "dev"))]
use libc::{O_RDONLY, O_RDWR};
use num_enum::TryFromPrimitive;

#[cfg(not(feature = "dev"))]
use crate::grapi::common::{
    __gr_instance_handle, ERR_GR_CALL_SERVER_FAILED, ERR_GR_DIR_CREATE_DUPLICATED,
    ERR_GR_FILE_SYSTEM_ERROR, GR_SUCCESS, gr_create_inst_only_primary, gr_delete_inst,
    gr_file_close, gr_file_create, gr_file_delete, gr_file_exist, gr_file_handle, gr_file_open,
    gr_file_postpone, gr_file_pread, gr_file_pwrite, gr_file_stat, gr_get_disk_usage, gr_get_error,
    gr_get_inst_status, gr_init, gr_instance_handle, gr_vfs_create, gr_vfs_handle, gr_vfs_mount,
    gr_vfs_unmount, st_gr_param,
};

#[cfg(not(feature = "dev"))]
use crate::io::{str_to_timestamp, u8_slice_to_i8_array};

#[allow(
    dead_code,
    non_camel_case_types,
    non_snake_case,
    non_upper_case_globals
)]
#[cfg(not(feature = "dev"))]
mod common {

    #[cfg(all(feature = "openEuler", target_arch = "x86_64"))]
    include!("../bindings/x86_64/openEuler.rs");

    #[cfg(all(feature = "openEuler", target_arch = "aarch64"))]
    include!("../bindings/aarch64/openEuler.rs");

    #[cfg(all(feature = "macOS", target_arch = "x86_64"))]
    include!("../bindings/x86_64/macOS.rs");
}

pub mod version {

    #[cfg(all(feature = "openEuler", target_arch = "x86_64"))]
    include!("../bindings/x86_64/openEuler_version.rs");

    #[cfg(all(feature = "openEuler", target_arch = "aarch64"))]
    include!("../bindings/aarch64/openEuler_version.rs");

    #[cfg(all(feature = "macOS", target_arch = "x86_64"))]
    include!("../bindings/x86_64/macOS_version.rs");
}

// include!("../bindings/os.rs");
#[cfg(not(feature = "dev"))]
pub(crate) fn gr_error_msg(code: i32) -> anyhow::Error {
    let (_code, err) = gr_error_code_msg(code);
    err
}

#[cfg(not(feature = "dev"))]
pub(crate) fn gr_error_code_msg(mut code: i32) -> (i32, anyhow::Error) {
    let mut errormsg: *const c_char = std::ptr::null_mut();
    let result = unsafe { gr_get_error(&mut code, &mut errormsg) };
    let mut msg = unsafe { CStr::from_ptr(errormsg) }
        .to_str()
        .unwrap_or_default()
        .lines()
        .last()
        .unwrap_or_default();
    log::debug!("gr_get_error => {}, error code: {}", result, code);

    if msg.starts_with("ERR-") {
        if let Ok(code_value) = msg[0..9].trim_start_matches("ERR-").parse::<i32>() {
            code = code_value;
            msg = &msg[9..];
        }
    }

    if code == ERR_GR_CALL_SERVER_FAILED as i32 {
        // 连接异常
        return (
            code,
            anyhow!(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                format!("OGR-{:0>5}: {}", code, msg.trim_start_matches(", "))
            )),
        );
    }

    (
        code,
        anyhow!("OGR-{:0>5}: {}", code, msg.trim_start_matches(", ")),
    )
}

// 文件的元数据
// 文件大小
// 过期时间
// 文件状态
#[derive(Debug, Clone)]
pub struct HWoGRecorderMetadata {
    // 文件大小
    pub(crate) filesize: u64,
    // 状态
    pub(crate) mode: HWoGRecorderFileMode,
    // 过期时间，时间戳，只针对HWoGRecorderFileMode::Expired有用
    // 文件未被使用过，且即将过期，则需要延期，否则文件可以被删除
    pub(crate) expired_time: i64,
    // pub(crate) expired_time_str: String,
}

impl HWoGRecorderMetadata {
    pub fn new() -> Self {
        Self {
            filesize: 0,
            mode: HWoGRecorderFileMode::Default,
            expired_time: 0,
            // expired_time_str: String::new(),
        }
    }

    pub fn filesize(&self) -> u64 {
        self.filesize
    }
}

#[derive(Debug)]
pub struct HWoGRecorderFile {
    #[cfg(not(feature = "dev"))]
    pub(crate) vfs_handle: gr_vfs_handle,

    // 文件句柄
    #[cfg(not(feature = "dev"))]
    pub(crate) handle: gr_file_handle,

    #[cfg(feature = "dev")]
    pub(crate) handle: std::fs::File,

    // 文件偏移量
    pub(crate) r_offset: i64,
    pub(crate) w_offset: i64,
    // 文件的元数据
    pub(crate) metadata: HWoGRecorderMetadata,
    // 写入的数据是否完整
    // 或者说是否达到上锁的条件
    #[cfg(not(feature = "dev"))]
    locked: bool,
    // 存储文件名指针
    pub(crate) filename: String,
    // 是否通过append写入数据
    append: bool,

    // 写文件的IO等待
    pub(crate) w_io_wait: Duration,
}

// 文件有初始态、锁定态、追加态、过期态四种状态，
// 返回0代表文件处于初始态，1代表文件处于锁定态，2代表文件处于追加态，3代表文件处于过期态
#[derive(Clone, Copy, Eq, PartialEq, Debug, TryFromPrimitive)]
#[repr(i32)]
pub enum HWoGRecorderFileMode {
    Default = 0,
    Locked,
    Append,
    Expired,
}

impl HWoGRecorderFile {
    #[cfg(not(feature = "dev"))]
    const READ_BUFFER_SIZE: usize = 1048576;

    #[cfg(not(feature = "dev"))]
    pub fn new(vfs_handle: gr_vfs_handle, filename: String, append: bool) -> Self {
        use std::time::Instant;

        Self {
            vfs_handle,
            handle: gr_file_handle {
                fd: 0,
                file_name: [0; 64],
                hash: [0u8; 32],
            },
            r_offset: 0,
            w_offset: 0,
            metadata: HWoGRecorderMetadata::new(),
            locked: false,
            filename,
            append,
            w_io_wait: Instant::now().elapsed(),
        }
    }

    #[cfg(feature = "dev")]
    pub fn new(filename: String, create: bool, append: bool) -> Self {
        use std::{fs, path::Path};
        let path = Path::new("/Users/lbk/9527").join(&filename);
        fs::create_dir_all("/Users/lbk/9527").unwrap();
        log::trace!("HWoGRecorderFile::new:: {:?}", path.display());
        let mut metadata = HWoGRecorderMetadata::new();
        metadata.filesize = path.metadata().unwrap().len();
        metadata.mode = HWoGRecorderFileMode::Default;
        metadata.expired_time = 17694802411;

        let handle = std::fs::File::options().create(create).write(create).read(true).append(create & append).open(&path).unwrap();
        
        log::trace!("metadata: {:?}", metadata);
        Self {
            handle,
            r_offset: 0,
            w_offset: 0,
            metadata,
            filename,
            append,
        }
    }

    #[cfg(not(feature = "dev"))]
    pub fn file_handle_mut(&mut self) -> &mut gr_file_handle {
        &mut self.handle
    }

    // pub fn vfs_handle_mut(&mut self) -> &mut gr_vfs_handle {
    //     &mut self.vfs_handle
    // }

    #[cfg(not(feature = "dev"))]
    pub fn file_handle(&self) -> &gr_file_handle {
        &self.handle
    }

    pub fn filename(&self) -> &String {
        &self.filename
    }

    #[cfg(not(feature = "dev"))]
    pub fn metadata(&self) -> Result<HWoGRecorderMetadata, anyhow::Error> {
        log::debug!("enter file::metadata, file={}", &self.filename);
        let new_filename = CString::new(self.filename.as_str()).unwrap_or_default();
        // 获取文件属性
        let mut _offset: c_longlong = 0;
        let mut filesize: c_ulonglong = 0;
        let mut mode: c_int = 0;
        let mut expired_time: *mut c_char = ptr::null_mut();

        let code = unsafe {
            gr_file_stat(
                self.vfs_handle,
                new_filename.as_ptr(),
                &mut _offset,
                &mut filesize,
                &mut mode,
                &mut expired_time,
            )
        };

        let expired_time = unsafe { CStr::from_ptr(expired_time) }
            .to_str()
            .unwrap_or_default();

        let mut meta = HWoGRecorderMetadata::new();
        meta.filesize = filesize;
        if let Ok(mode_value) = HWoGRecorderFileMode::try_from(mode) {
            meta.mode = mode_value;
        }

        let s = expired_time.trim();
        // meta.expired_time_str = s.to_owned();
        meta.expired_time = str_to_timestamp(s);
        log::debug!(
            "leave file::metadata, expired_time: {:?}",
            expired_time.trim()
        );

        log::debug!("gr_file_stat: {}", code);
        if code != GR_SUCCESS as i32 {
            return Err(gr_error_msg(code));
        }

        Ok(meta)
    }

    pub fn with_metadata(&mut self, metadata: HWoGRecorderMetadata) {
        self.metadata = metadata;
    }

    // 文件大小
    pub fn with_filesize(&mut self, filesize: u64) {
        self.metadata.filesize = filesize;
    }

    // 文件模式
    pub fn with_mode(&mut self, mode: HWoGRecorderFileMode) {
        self.metadata.mode = mode;
    }

    pub fn with_roffset(&mut self, offset: i64) {
        self.r_offset = offset;
    }

    pub fn with_woffset(&mut self, offset: i64) {
        self.w_offset = offset;
    }

    #[cfg(not(feature = "dev"))]
    pub fn lock(&mut self) -> Result<(), anyhow::Error> {
        self.locked = true;
        // 再次获取文件大小，并比较，如果不一致，则报错
        let meta = self.metadata()?;
        if meta.filesize != self.w_offset as u64 {
            Err(anyhow!(io::Error::new(
                io::ErrorKind::WriteZero,
                format!(
                    "The file {} size {} does not match the expected size {}",
                    &self.filename, meta.filesize, self.w_offset
                )
            )))
        } else {
            Ok(())
        }
    }

    // 将所有数据写入，并前移偏移量
    #[cfg(not(feature = "dev"))]
    pub fn write_buf(&mut self, buf: &[u8]) -> Result<(u64, u64), anyhow::Error> {
        use std::time::Instant;

        let buffer_size = buf.len() as c_ulonglong;
        log::trace!("{}, w_offset0: {}", self.filename, self.w_offset);

        // 是否通过append写入数据
        let offset = if self.w_offset == 0 {
            if self.append {
                self.metadata.filesize as i64
            } else {
                0
            }
        } else {
            self.w_offset
        };

        log::trace!("{}, w_offset1: {}", self.filename, offset);

        // let vfs_handle = self.vfs_handle;
        // let mut handle = self.handle;
        // let mut data = Vec::with_capacity(buf.len());
        // data.extend_from_slice(&buf);
        // let write_bytes = WORKERS
        //     .spawn_blocking(move || -> i64 {
        //         let buf = data.as_ptr() as *const c_void;
        //         let bytes =
        //             unsafe { gr_file_pwrite(vfs_handle, &mut handle, buf, buffer_size, offset) };
        //         log::trace!("gr_file_pwrite, bytes: {}", bytes);
        //         bytes
        //     })
        //     .await?;
        let now = Instant::now();
        let buf = buf.as_ptr() as *const c_void;
        let write_bytes = unsafe {
            gr_file_pwrite(self.vfs_handle, &mut self.handle, buf, buffer_size, offset)
        };
        log::trace!("gr_file_pwrite, bytes: {}", write_bytes);
        // 统计写IO时间
        self.w_io_wait += now.elapsed();

        // 成功返回实际写入的字节数，失败返回负值错误码。
        if write_bytes < GR_SUCCESS as i64 {
            return Err(gr_error_msg(write_bytes as i32));
        }

        self.w_offset = offset + buffer_size as i64;

        log::trace!("{}, w_offset2: {}", self.filename, self.w_offset);

        Ok((write_bytes as u64, self.metadata.filesize))
    }


    #[cfg(feature = "dev")]
    pub fn write_buf(&mut self, buf: &[u8]) -> Result<(u64, u64), anyhow::Error> {
        use std::io::Write;

        // let vfs_handle = self.vfs_handle;
        // let mut handle = self.handle;
        // let mut data = Vec::with_capacity(buf.len());
        // data.extend_from_slice(&buf);
        // let write_bytes = WORKERS
        //     .spawn_blocking(move || -> i64 {
        //         let buf = data.as_ptr() as *const c_void;
        //         let bytes =
        //             unsafe { gr_file_pwrite(vfs_handle, &mut handle, buf, buffer_size, offset) };
        //         log::trace!("gr_file_pwrite, bytes: {}", bytes);
        //         bytes
        //     })
        //     .await?;
        
        self.handle.write_all(buf)?;
        let write_bytes = buf.len();

        log::trace!("{}, w_offset2: {}", self.filename, self.w_offset);

        Ok((write_bytes as u64, self.metadata.filesize))
    }

    // 读取内容并转成字符串
    #[cfg(not(feature = "dev"))]
    pub fn read_to_end(&mut self, buf: &mut Vec<u8>) -> Result<u64, anyhow::Error> {
        let mut chunk: Vec<u8> = Vec::new();
        // 刷新元数据
        // 避免写入后马上去读文件

        self.metadata = self.metadata()?;

        // 读取到文件末尾
        let mut size: u64 = 0;
        loop {
            match self.read_buf(&mut chunk) {
                Ok(bytes) => {
                    size += bytes;
                    if bytes == 0 {
                        break;
                    }
                    let len = bytes as usize;
                    buf.extend_from_slice(&chunk[..len]);
                }
                Err(e) => {
                    log::error!("file read failed: {}", e);
                }
            }
        }
        Ok(size)
    }

    #[cfg(not(feature = "dev"))]
    pub fn read_to_string(&mut self) -> Result<String, anyhow::Error> {
        let mut buf = Vec::new();
        self.read_to_end(&mut buf)?;
        Ok(String::from_utf8_lossy(&buf).to_string())
    }

    #[cfg(not(feature = "dev"))]
    pub fn read_exact(&mut self, buf: &mut [u8]) -> Result<u64, anyhow::Error> {
        // 分配原则
        // 读取对应的块后，offset前移，直到最后
        let filesize = self.metadata.filesize as i64;

        if self.r_offset >= filesize {
            return Ok(0);
        }

        log::trace!("{}, r_offset1: {}", self.filename, self.r_offset);

        // 如果读取后的offset已经大于文件大小
        let buf_len = buf.len();
        let fin_offset = self.r_offset + buf_len as i64;
        // 长度超过文件大小，返回异常
        if fin_offset > filesize {
            return Err(anyhow!(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer before gr_file_pread"
            )));
        }

        let r_offset = self.r_offset;
        let buf_len_u64 = buf_len as u64;

        let read_bytes = unsafe {
            gr_file_pread(
                self.vfs_handle,
                self.handle,
                buf.as_mut_ptr() as *mut c_void,
                buf_len_u64,
                r_offset,
            )
        };

        // 成功返回实际读取的字节数，失败返回负值错误码。
        if read_bytes < GR_SUCCESS as i64 {
            return Err(gr_error_msg(read_bytes as i32));
        }

        if read_bytes < buf_len as i64 {
            //
            return Err(anyhow!(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "failed to fill whole buffer"
            )));
        }

        self.r_offset = fin_offset;

        log::trace!("{}, r_offset2: {}", self.filename, self.r_offset);

        Ok(read_bytes as u64)
    }

    #[cfg(not(feature = "dev"))]
    pub fn seek(&mut self, sf: std::io::SeekFrom) -> Result<(), anyhow::Error> {
        match sf {
            std::io::SeekFrom::Start(offset) => {
                self.r_offset = offset as i64;
            }
            std::io::SeekFrom::End(offset) => {
                self.r_offset = self.metadata.filesize as i64 + offset;
            }
            std::io::SeekFrom::Current(offset) => {
                self.r_offset += offset;
            }
        }
        Ok(())
    }

    // 将文件读取到buf中，并切换偏移量
    #[cfg(not(feature = "dev"))]
    pub fn read_buf(&mut self, buf: &mut Vec<u8>) -> Result<u64, anyhow::Error> {
        // 分配原则
        // 1，如果文件大小 大于 缓冲区大小，则以缓冲区大小为准
        // 2，如果文件大小 小于 缓冲区大小，则以文件大小为准
        // 读取对应的块后，offset前移，直到最后
        let filesize = self.metadata.filesize as i64;

        if self.r_offset >= filesize {
            return Ok(0);
        }

        log::trace!("{}, r_offset1: {}", self.filename, self.r_offset);

        // 如果读取后的offset已经大于文件大小
        let mut fin_offset = self.r_offset + Self::READ_BUFFER_SIZE as i64;
        let read_buf_size = if fin_offset > filesize {
            fin_offset = filesize;
            (filesize - self.r_offset) as c_ulonglong
        } else {
            Self::READ_BUFFER_SIZE as c_ulonglong
        };

        let mut read_buf = vec![0u8; read_buf_size as usize];
        let read_bytes = unsafe {
            gr_file_pread(
                self.vfs_handle,
                self.handle,
                read_buf.as_mut_ptr() as *mut c_void,
                read_buf_size,
                self.r_offset,
            )
        };
        // 成功返回实际读取的字节数，失败返回负值错误码。
        if read_bytes < GR_SUCCESS as i64 {
            return Err(gr_error_msg(read_bytes as i32));
        }

        unsafe {
            buf.set_len(0);
        }
        buf.extend_from_slice(&read_buf);
        self.r_offset = fin_offset;

        log::trace!("{}, r_offset2: {}", self.filename, self.r_offset);

        Ok(read_bytes as u64)
    }
}

#[cfg(not(feature = "dev"))]
impl Drop for HWoGRecorderFile {
    fn drop(&mut self) {
        if self.handle.fd <= 0 {
            // 文件未创建成功
            return;
        }

        log::debug!("file::drop::fd:: {:?}", self.handle.fd);

        // locked=true， 代表文件会被上锁，过期后 手工 删除会提示：remove write-protected regular file xxxx
        // locked=false, 代表文件不会被上锁，过期后，可直接删除，不会提示任何信息
        let code = unsafe { gr_file_close(self.vfs_handle, &mut self.handle, self.locked) };
        if code != GR_SUCCESS as i32 {
            log::error!(
                "file::drop::fd:: {}, file {} close failed, {}",
                self.handle.fd,
                self.filename,
                gr_error_msg(code)
            );
        } else {
            log::debug!(
                "file {} closed with {}",
                self.filename,
                if self.locked { "locked" } else { "no lock" }
            );
        }

        log::debug!("file {}, write io-wait: {}s", self.filename, self.w_io_wait.as_secs());

    }
}
#[cfg(not(feature = "dev"))]
unsafe impl Send for HWoGRecorderFile {}
#[cfg(not(feature = "dev"))]
unsafe impl Send for __gr_instance_handle {}
#[cfg(not(feature = "dev"))]
unsafe impl Send for gr_vfs_handle {}
#[cfg(not(feature = "dev"))]
unsafe impl Send for gr_file_handle {}
#[cfg(not(feature = "dev"))]
unsafe impl Sync for HWoGRecorderFile {}
#[cfg(not(feature = "dev"))]
unsafe impl Sync for __gr_instance_handle {}
#[cfg(not(feature = "dev"))]
unsafe impl Sync for gr_vfs_handle {}
#[cfg(not(feature = "dev"))]
unsafe impl Sync for gr_file_handle {}

// 文件删除管理
#[derive(Debug)]
pub struct HWoGRecorderRemoveFileManager {
    // 加入删除计划的文件清单
    remove_file: Option<HWoGRecorderFile>,
}

impl HWoGRecorderRemoveFileManager {
    // 计划删除的文件清单
    // 执行删除后，通过分隔符分割
    const PENDING_REMOVE_FILE_NAME: &str = "aella.pr";
    #[cfg(not(feature = "dev"))]
    const SEPARATOR: &[u8] = b"----\n";

    pub fn new() -> Self {
        Self { remove_file: None }
    }

    // 打开对应的文件
    pub fn init(&mut self, vfs: &mut HWoGRecorderVFS) -> Result<(), anyhow::Error> {
        log::trace!(
            "enter init remove file manager, file {}.",
            Self::PENDING_REMOVE_FILE_NAME
        );
        match vfs.open(true, true, Self::PENDING_REMOVE_FILE_NAME) {
            Ok(vfs_file) => {
                log::debug!("open {} ok.", Self::PENDING_REMOVE_FILE_NAME);
                self.remove_file = Some(vfs_file);
                log::trace!("leave init remove file manager.");
                Ok(())
            }
            Err(e) => {
                log::error!("open {} failed: {}", Self::PENDING_REMOVE_FILE_NAME, e);
                return Err(e);
            }
        }
    }

    // 将文件名添加到文件中
    // 加入删除计划
    // 后续会读取这个文件进行删除
    #[cfg(not(feature = "dev"))]
    pub fn add_remove_file(&mut self, filename: &str) -> Result<(), anyhow::Error> {
        log::debug!("filename: {} added to remove plan.", filename);
        if let Some(file) = &mut self.remove_file {
            file.write_buf(format!("{}\n", filename).as_bytes())?;
        }
        Ok(())
    }

    // 从文件中加载待删除名单
    #[cfg(not(feature = "dev"))]
    pub fn load_remove_file(&mut self) -> Result<String, anyhow::Error> {
        Ok(if let Some(file) = &mut self.remove_file {
            file.read_to_string()?
        } else {
            String::new()
        })
    }

    // 获取符合条件的文件
    // 文件中途使用 `----` 代表前面已经被删除过，当遇到 `----` 时，可以从内存中清掉前面的行
    // 这种情况会造成内存浪费，但每次都需要将整个文件读取出来
    #[cfg(not(feature = "dev"))]
    fn get_cond_remove_files(&mut self) -> Result<Vec<String>, anyhow::Error> {
        log::trace!("enter get_cond_remove_files");
        let mut cond_files: Vec<String> = Vec::new();
        let content = self.load_remove_file()?;
        for filename in content.lines() {
            if filename == "----" {
                cond_files.clear();
            } else {
                cond_files.push(filename.to_string());
            }
        }
        log::debug!("cond_files: {:?}", cond_files);
        log::trace!("leave get_cond_remove_files");
        Ok(cond_files)
    }

    // 删除文件
    // 1，如果已经读完，就将文件加入删除计划中。
    // 在每次读取完成后清理上一次的文件
    //
    // 流程：
    // 读取完成 --> 清理 ---> 将文件加入删除计划
    // 删除符合条件的文件，并返回删除的文件数
    #[cfg(not(feature = "dev"))]
    pub fn remove_cond_files(&mut self, vfs: &mut HWoGRecorderVFS) -> Result<usize, anyhow::Error> {
        log::trace!("enter remove_cond_files");

        let mut count = 0;
        for filename in self.get_cond_remove_files()?.iter() {
            let is_exist = vfs.exists(filename)?;
            log::trace!("file {} exist: {}", filename, is_exist);

            if is_exist {
                vfs.remove(filename)?;
                log::debug!("removed file {}", filename);
                count += 1;
            }
        }

        // 删除完成后，添加分隔符
        // if count > 0 {
        log::debug!("add separator after remove files.");

        if let Some(file) = &mut self.remove_file {
            file.write_buf(Self::SEPARATOR)?;
        }
        // }

        log::trace!("leave remove_cond_files, count: {}", count);
        Ok(count)
    }

    //
}

#[derive(Debug, Clone)]
pub struct HWoGRecorderVFS {
    #[cfg(not(feature = "dev"))]
    handle: gr_vfs_handle,
}

impl HWoGRecorderVFS {
    #[cfg(not(feature = "dev"))]
    pub fn new() -> Self {
        Self {
            handle: gr_vfs_handle {
                handle: ptr::null_mut(),
                dir_handle: 0,
                vfs_name: [0; 64],
            },
            // pending_remove_files: Vec::new(),
        }
    }

    #[cfg(feature = "dev")]
    pub fn new() -> Self {
        Self {}
    }

    #[cfg(not(feature = "dev"))]
    pub fn handle_mut(&mut self) -> &mut gr_vfs_handle {
        &mut self.handle
    }

    #[cfg(not(feature = "dev"))]
    pub fn handle(&mut self) -> &gr_vfs_handle {
        &self.handle
    }

    //
    // 没有加入删除计划的文件，如果文件已临期，需要延期（即没有被告知可以删除的文件，需要调用接口延期）
    // -- 防止删除，导致日志找不到?
    // -- 防止被其他方式删除？
    pub fn pin_files(&mut self) {
        // 读取index文件（按月拆分），防止文件膨胀,  .index_202512
        // index 只记录每一个拆分后的 index文件，比如 .index_202512
        // 读取删除计划的文件（按月拆分），即文件名是：.del_history_202512
    }

    #[cfg(not(feature = "dev"))]
    pub fn metadata_only(&self, filename: &str) -> Result<HWoGRecorderMetadata, anyhow::Error> {
        let file = HWoGRecorderFile::new(self.handle, filename.to_owned(), false);
        if !self.exists(filename)? {
            return Err(anyhow!(io::Error::new(io::ErrorKind::NotFound, format!("stat: cannot statx '{}': No such file", filename))));
        }
        file.metadata()
    }

    #[cfg(feature = "dev")]
    pub fn metadata_only(&self, filename: &str) -> Result<HWoGRecorderMetadata, anyhow::Error> {
        use std::path::Path;

        let mut metadata = HWoGRecorderMetadata::new();
        metadata.filesize = Path::new(&filename).metadata()?.len();
        metadata.expired_time = 1769480245;
        metadata.mode = HWoGRecorderFileMode::Default;
        Ok(metadata)
    }

    // 打开文件，如果文件不存在，则创建文件
    // 如果文件存在，则直接打开
    #[cfg(not(feature = "dev"))]
    pub fn open(
        &self,
        create: bool,
        append: bool,
        filename: &str,
    ) -> Result<HWoGRecorderFile, anyhow::Error> {
        log::debug!("enter file open");
        // 如果文件是普通状态
        // 打开文件
        let c_filename = CString::new(filename).unwrap_or_default();
        if !self.exists(filename)? {
            if !create {
                // 针对文件读取
                return Err(anyhow!("open: {}: No such file", filename));
            }
            self.create(filename)?;
        }
        log::debug!("enter gr_file_open");
        let s_filename = filename.to_owned();
        // 接口内部实现会自动加O_APPEND的
        // oGRecorder/src/common/gr_filesystem.c: gr_filesystem_open
        let mut file = HWoGRecorderFile::new(self.handle, s_filename, append);
        let code = unsafe {
            gr_file_open(
                self.handle,
                c_filename.as_ptr(),
                if create { O_RDWR } else { O_RDONLY },
                file.file_handle_mut(),
            )
        };

        log::debug!("open::file::fd:: {:?}", file.file_handle().fd);
        log::debug!("leave gr_file_open, code={}", code);

        // 查询文件状态
        file.metadata = file.metadata()?;
        log::debug!("{}, metadata: {:?}", filename, file.metadata);
        if code != GR_SUCCESS as i32 {
            let (fin_code, err) = gr_error_code_msg(code);
            if fin_code == ERR_GR_FILE_SYSTEM_ERROR as i32 {
                // 这个错误码是否仅仅是Permission denied.的唯一标识？
                log::debug!("Permission denied?");
            }
            log::debug!("file mode: {:?}", file.metadata.mode);
            return Err(err);
        }

        log::debug!("leave file open");

        Ok(file)
    }

    #[cfg(feature = "dev")]
    pub fn open(
        &self,
        create: bool,
        append: bool,
        filename: &str,
    ) -> Result<HWoGRecorderFile, anyhow::Error> {
        log::debug!("enter file open");
        // 如果文件是普通状态
        // 打开文件

        // use std::path::Path;

        let file = HWoGRecorderFile::new(filename.to_owned(), create, append);
        // let mut metadata = HWoGRecorderMetadata::new();
        // metadata.filesize = Path::new("9527").join(filename).metadata()?.len();
        // metadata.expired_time = 1769480245;
        // metadata.mode = HWoGRecorderFileMode::Default;
        // file.metadata = metadata;

        Ok(file)
    }

    // 创建文件
    #[cfg(not(feature = "dev"))]
    pub fn create(&self, filename: &str) -> Result<(), anyhow::Error> {
        log::debug!("enter file create");
        // https://docs.opengauss.org/zh/docs/latest/tool_and_commandreference/ogrecorder/black_box_api_instroduction.html
        // param：文件参数（当前版本固定为 NULL）。
        let c_filename = CString::new(filename).unwrap_or_default();
        let code = unsafe { gr_file_create(self.handle, c_filename.as_ptr(), ptr::null_mut()) };

        if code != GR_SUCCESS as i32 {
            return Err(gr_error_msg(code));
        }
        log::debug!("leave file create");
        Ok(())
    }

    // 判断文件是否存在
    pub fn exists(&self, filename: &str) -> Result<bool, anyhow::Error> {
        log::debug!("enter file exists");

        #[cfg(not(feature = "dev"))]
        let is_exists = {
            let mut is_exists = false;
            let c_filename = CString::new(filename).unwrap_or_default();
            let code = unsafe { gr_file_exist(self.handle, c_filename.as_ptr(), &mut is_exists) };
            if code != GR_SUCCESS as i32 {
                return Err(gr_error_msg(code));
            }
            is_exists
        };

        #[cfg(feature = "dev")]
        let is_exists = {
            std::path::Path::new("/Users/lbk/9527").join(filename).exists()
        };

        log::debug!("leave file exists: {}", is_exists);
        Ok(is_exists)
    }

    // 删除文件
    #[cfg(not(feature = "dev"))]
    pub fn remove(&self, filename: &str) -> Result<bool, anyhow::Error> {
        log::debug!("enter file remove");
        let c_filename = CString::new(filename).unwrap_or_default();

        let code = unsafe { gr_file_delete(self.handle, c_filename.as_ptr(), 0) };

        if code != GR_SUCCESS as i32 {
            return Err(gr_error_msg(code));
        }

        log::debug!("leave file remove");
        Ok(true)
    }

    #[cfg(feature = "dev")]
    pub fn remove(&self, filename: &str) -> Result<(), anyhow::Error> {
        use std::fs;

        log::debug!("enter file remove");
        fs::remove_file(std::path::Path::new("/Users/lbk/9527").join(filename))?;
        log::debug!("leave file remove");
        Ok(())
    }

    // 文件延期
    // --1 检查文件是否在待删除名单中
    // --2 检查文件是否存在
    // --3 延期 30分钟（可配置）
    #[cfg(not(feature = "dev"))]
    pub fn change_expire_time(&mut self, filename: &str) -> Result<bool, anyhow::Error> {
        // for pending_remove_file in self.pending_remove_files.iter() {
        //     if filename == pending_remove_file {
        //         // 文件即将删除，无需延期
        //         return Ok(false);
        //     }
        // }
        if !self.exists(filename)? {
            // 文件不存在
            return Ok(false);
        }

        let c_filename = CString::new(filename).unwrap_or_default();
        let c_time = CString::new(
            Local::now()
                .with_second(1800)
                .unwrap()
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
        )
        .unwrap_or_default();

        let code = unsafe { gr_file_postpone(self.handle, c_filename.as_ptr(), c_time.as_ptr()) };

        if code != GR_SUCCESS as i32 {
            log::error!("gr_file_postpone failed: {}", gr_error_msg(code));
        } else {
            log::debug!("gr_file_postpone ok.")
        }
        Ok(true)
    }

    // 文件延期
    // --1 检查文件是否在待删除名单中
    // --2 检查文件是否存在
    // --3 延期 30分钟（可配置）
    // pub fn change_all_expire_time(&mut self) {
    //     // 加载文件
    //     self.load_remove_file();

    //     // 获取index文件

    //     loop {}
    // }
}

#[cfg(not(feature = "dev"))]
impl Drop for HWoGRecorderVFS {
    fn drop(&mut self) {
        if self.handle.handle.is_null() {
            return;
        }
        let code = unsafe { gr_vfs_unmount(&mut self.handle) };
        if code != GR_SUCCESS as i32 {
            log::error!("vfs umount failed");
        } else {
            log::debug!("vfs umounted.")
        }
    }
}

unsafe impl Send for HWoGRecorderVFS {}
unsafe impl Sync for HWoGRecorderVFS {}

#[derive(Debug, Clone)]
pub struct HWoGRecorder {
    // 客户端实例
    #[cfg(not(feature = "dev"))]
    handle: gr_instance_handle,

    // 对日志做一个标记
    flags: String,
}

impl HWoGRecorder {
    #[cfg(not(feature = "dev"))]
    pub fn new_dummy() -> Self {
        Self {
            handle: ptr::null_mut(),
            flags: String::new(),
        }
    }

    #[cfg(feature = "dev")]
    pub fn new_dummy() -> Self {
        Self {}
    }

    // 1, 初始化日志
    // 2, 创建实例
    #[cfg(not(feature = "dev"))]
    pub fn new(log_home: &str, addr: &str, flags: &str) -> Result<Self, anyhow::Error> {
        let flags = format!("[{}] ", flags);
        let param = st_gr_param {
            log_home: u8_slice_to_i8_array(log_home.as_bytes()),
            log_level: 255,
            log_backup_file_count: 100,
            log_max_file_size: 1024 * 1024 * 1024,
        };

        let code = { unsafe { gr_init(param) } };
        // let code = unsafe { gr_init(param) };
        if code != GR_SUCCESS as i32 {
            return Err(gr_error_msg(code));
        }

        // log::info!("Using OGR library version {}", unsafe {
        //     gr_get_lib_version()
        // });

        // 创建实例并查询磁盘使用（都在 blocking 线程中完成，避免裸指针跨 await）
        let server_addr = CString::new(addr).unwrap_or_default();
        log::info!("{}Connecting to oGRecorder Server {}...", flags, addr);

        let mut g_inst_handle: gr_instance_handle = ptr::null_mut();
        let code = unsafe { gr_create_inst_only_primary(server_addr.as_ptr(), &mut g_inst_handle) };
        log::debug!("{}gr_create_inst_only_primary, code: {}", flags, code);
        let mut total_bytes: i64 = 0;
        let mut used_bytes: i64 = 0;
        let mut available_bytes: i64 = 0;
        if code == GR_SUCCESS as i32 {
            unsafe {
                gr_get_disk_usage(
                    g_inst_handle,
                    &mut total_bytes,
                    &mut used_bytes,
                    &mut available_bytes,
                )
            };
        } else {
            let e = gr_error_msg(code);
            log::error!("{}{}", flags, e);
            return Err(e.into());
        }

        log::info!(
            "{}Connected to {}, oGRecorder Server disk info: [ size={}, used={}, avail={}, use%={:.2} ]",
            flags,
            addr,
            total_bytes,
            used_bytes,
            available_bytes,
            (used_bytes as f64).div(total_bytes as f64) * 100.0
        );

        Ok(Self {
            handle: g_inst_handle,
            flags,
        })
    }

    #[cfg(feature = "dev")]
    pub fn new(_log_home: &str, _addr: &str) -> Result<Self, anyhow::Error> {
        Ok(Self {})
    }

    // 心跳检测
    pub fn heartbeat(&self) -> Result<(), anyhow::Error> {
        #[cfg(not(feature = "dev"))]
        {
            let mut instance_status_id = 0;
            let mut server_status_id = 0;
            let mut local_instance_id = 0;
            let mut master_id = 0;

            let code = unsafe {
                gr_get_inst_status(
                    self.handle,
                    &mut instance_status_id,
                    &mut server_status_id,
                    &mut local_instance_id,
                    &mut master_id,
                )
            };

            if code != GR_SUCCESS as i32 {
                return Err(gr_error_msg(code));
            }
            // log::debug!(
            //     "OGR Heartbeat: instance_status={}, server_status={}...",
            //     instance_status_id,
            //     server_status_id
            // );
        }

        Ok(())
    }

    // 获取dir handle
    #[cfg(not(feature = "dev"))]
    pub fn init_vfs(&mut self, alias: &str) -> Result<HWoGRecorderVFS, anyhow::Error> {
        log::debug!("enter init_vfs");

        let name = CString::new(alias).unwrap_or_default();

        // !!!!!如果目录不存在，则创建目录

        // 目前缺失目录检查接口
        if !self.exists(alias)? {
            self.create(alias)?;
        }

        let mut vfs_handle = HWoGRecorderVFS::new();
        let code = unsafe { gr_vfs_mount(self.handle, name.as_ptr(), vfs_handle.handle_mut()) };

        if code != GR_SUCCESS as i32 {
            return Err(gr_error_msg(code));
        }
        log::debug!("leave init_vfs");

        Ok(vfs_handle)
    }

    #[cfg(feature = "dev")]
    pub fn init_vfs(&mut self, _alias: &str) -> Result<HWoGRecorderVFS, anyhow::Error> {
        let vfs_handle = HWoGRecorderVFS::new();
        Ok(vfs_handle)
    }

    // 创建目录
    #[cfg(not(feature = "dev"))]
    pub fn create(&self, alias: &str) -> Result<(), anyhow::Error> {
        log::debug!("enter vfs create");
        let name = CString::new(alias).unwrap_or_default();
        // https://docs.opengauss.org/zh/docs/latest/tool_and_commandreference/ogrecorder/black_box_api_instroduction.html
        // param：文件参数（当前版本固定为 NULL）。
        // 目前缺失目录检查接口
        let code = unsafe { gr_vfs_create(self.handle, name.as_ptr(), 0) };

        if code != GR_SUCCESS as i32 {
            let (fin_code, err) = gr_error_code_msg(code);
            if fin_code as u32 != ERR_GR_DIR_CREATE_DUPLICATED {
                return Err(err);
            } else {
                // 忽略错误，目前无接口
                log::trace!(
                    "Ignored <ERR_GR_DIR_CREATE_DUPLICATED> error: {}",
                    ERR_GR_DIR_CREATE_DUPLICATED
                );
            }
        }
        log::debug!("leave vfs create");
        Ok(())
    }

    #[cfg(feature = "dev")]
    pub fn create(&self, alias: &str) -> Result<(), anyhow::Error> {
        use std::fs;
        log::debug!("enter vfs create");
        fs::create_dir_all(alias)?;
        log::debug!("leave vfs create");
        Ok(())
    }

    // 判断目录是否存在
    // 未实现
    pub fn exists(&self, alias: &str) -> Result<bool, anyhow::Error> {
        log::debug!("enter vfs exists");

        #[cfg(not(feature = "dev"))]
        let _name = CString::new(alias).unwrap_or_default();

        let is_exists = false;
        log::debug!("leave vfs exists: {}", is_exists);
        Ok(is_exists)
    }
}

#[cfg(not(feature = "dev"))]
impl Drop for HWoGRecorder {
    fn drop(&mut self) {
        let code = unsafe { gr_delete_inst(self.handle) };
        if code != GR_SUCCESS as i32 {
            log::error!("{}Disconnectting with oGRecorder Server failed", self.flags);
        } else {
            log::info!("{}Disconnected with oGRecorder Server", self.flags);
        }
    }
}

unsafe impl Send for HWoGRecorder {}
unsafe impl Sync for HWoGRecorder {}

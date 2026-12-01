use std::path::Path;

use chrono::Utc;
use oracle_common::io::{MyDeserialize, MySerialize, ParseBuf};
use tokio::{
    fs::{self, File, OpenOptions},
    io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
};

use crate::{
    error::{Error, Result},
    info,
    orad::{inst::AellaStatus, param::sysvars},
};

const CHECKPOINT_FILENAME: &'static str = "aella.dat";

// Aella Instance Status
// 读取文件 ais 并转成 AellaStatus
pub async fn read_ais_file() -> Result<Option<AellaStatus>> {
    let ais = Path::new(sysvars().datadir()).join(CHECKPOINT_FILENAME);
    if ais.exists() {
        let file = File::open(&ais)
            .await
            .map_err(|e| Error::FileOpenError(ais.display().to_string(), e.into()))?;
        // 超过20K的文件应该是不存在的。
        let file_size = file
            .metadata()
            .await
            .map_err(|e| Error::FileMetadataError(ais.display().to_string(), e.into()))?
            .len();
        if file_size > 20480 {
            return Err(Error::AellaInstanceStatusFileTooLarge {
                file: ais.display().to_string(),
                size: file_size,
            }
            .into());
        }
        log::debug!("Open CKPT from {:?}", ais.display());

        // 读取文件内容
        let mut buf_reader = BufReader::new(file);
        let mut buf = Vec::with_capacity(file_size as usize);
        buf_reader
            .read_to_end(&mut buf)
            .await
            .map_err(|e| Error::FileReadError(ais.display().to_string(), e.into()))?;

        let ais = AellaStatus::deserialize((), &mut ParseBuf(&buf))?;
        log::debug!("ais: {:?}", ais);
        return Ok(Some(ais));
    }
    Ok(None)
}

// Aella Instance Status
// 读取文件 ais 并转成 AellaStatus
pub async fn write_ais_file(from: &str, aella_status: AellaStatus) -> Result<()> {
    let ais = Path::new(sysvars().datadir()).join(CHECKPOINT_FILENAME);
    log::debug!("{}, flush CKPT to {}", from, ais.display());
    let file = OpenOptions::new()
        .truncate(true)
        .write(true)
        .create(true)
        .open(&ais)
        .await
        .map_err(|e| Error::FileOpenError(ais.display().to_string(), e.into()))?;
    let mut buf_write = BufWriter::new(file);
    let mut src: Vec<u8> = Vec::new();
    aella_status.serialize(&mut src);
    buf_write
        .write_all(&src)
        .await
        .map_err(|e| Error::FileWriteError(ais.display().to_string(), e.into()))?;
    buf_write
        .flush()
        .await
        .map_err(|e| Error::FileWriteError(ais.display().to_string(), e.into()))?;
    Ok(())
}

// 该函数只支持10G
// 读取文件 pwd<ORACLE_SID> 并转成 数组
pub async fn read_pwd_file_for_10g(sid: u32, service_name: &str) -> Result<Option<String>> {
    let orapw = Path::new(sysvars().datadir()).join(format!("pwd{}", service_name));
    if orapw.exists() {
        let file = File::open(&orapw)
            .await
            .map_err(|e| Error::FileOpenError(orapw.to_string_lossy().to_string(), e.into()))?;
        // 超过10K的文件应该是不存在的。
        let file_size = file
            .metadata()
            .await
            .map_err(|e| Error::FileMetadataError(orapw.display().to_string(), e.into()))?
            .len();
        if file_size > 18 {
            return Err(Error::PasswordFileTooLarge {
                file: orapw.display().to_string(),
                size: file_size,
            }
            .into());
        }

        info!(sid, "Authentication via password file: '{}'", orapw.display());

        // 读取文件内容
        let mut buf_reader = BufReader::new(file);
        let mut buf = Vec::with_capacity(file_size as usize);
        buf_reader
            .read_to_end(&mut buf)
            .await
            .map_err(|e| Error::FileReadError(orapw.display().to_string(), e.into()))?;
        if buf.trim_ascii_end().len() != 16 {
            return Err(Error::InvalidPasswordFileSize {
                file: orapw.display().to_string(),
                expected: 16,
                actual: buf.trim_ascii_end().len(),
            }
            .into());
        }
        return Ok(Some(String::from_utf8_lossy(&buf).to_string()));
    }
    Ok(None)
}

// 读取文件 orapw<ORACLE_SID> 并转成 数组
pub async fn read_remote_pwd_file(sid: u32, service_name: &str) -> Result<Option<Vec<u8>>> {
    let orapw = Path::new(sysvars().datadir()).join(format!("orapw{}", service_name));
    if orapw.exists() {
        let file = File::open(&orapw)
            .await
            .map_err(|e| Error::FileOpenError(orapw.display().to_string(), e.into()))?;
        // 超过10K的文件应该是不存在的。
        let file_size = file
            .metadata()
            .await
            .map_err(|e| Error::FileMetadataError(orapw.display().to_string(), e.into()))?
            .len();
        if file_size > 10240 {
            return Err(Error::PasswordFileTooLarge {
                file: orapw.display().to_string(),
                size: file_size,
            }
            .into());
        }

        info!(sid, "Authentication via password file: '{}'", orapw.display());

        // 读取文件内容
        let mut buf_reader = BufReader::new(file);
        let mut buf = Vec::with_capacity(file_size as usize);
        buf_reader
            .read_to_end(&mut buf)
            .await
            .map_err(|e| Error::FileReadError(orapw.display().to_string(), e.into()))?;
        return Ok(Some(buf));
    }
    Ok(None)
}

// 读取文件 dbs/fal<ORACLE_SID> 并转成 Interval
pub async fn read_fal_file<F>(
    service_name: &str,
    source_dbi: u32,
    file_name: &mut String,
    renamed_file_name: &mut String,
    callback: F,
) -> Result<(Option<u32>, Option<u32>), Error>
where
    F: Fn(Vec<u8>) -> Result<(Option<u32>, Option<u32>), Error>,
{
    let standby_archive_dest = sysvars().standby_archive_dest(source_dbi);
    let path = Path::new(&standby_archive_dest);
    if !path.exists() {
        fs::create_dir_all(&path)
            .await
            .map_err(|e| Error::DirCreateError(path.display().to_string(), e.into()))?;
    }
    let file_path = path.join(format!("fal{}", service_name));

    // 如果有文件，则读文件，读完后备份
    if file_path.exists() {
        let file = File::open(&file_path)
            .await
            .map_err(|e| Error::FileOpenError(file_path.display().to_string(), e.into()))?;
        // 超过1K，则代表异常
        let file_size = file
            .metadata()
            .await
            .map_err(|e| Error::FileMetadataError(file_path.display().to_string(), e.into()))?
            .len();
        if file_size > 1024 {
            return Err(Error::FetchArchiveLogFileTooLarge {
                file: file_path.display().to_string(),
                size: file_size,
            }
            .into());
        }

        let mut content_buf = Vec::with_capacity(
            file.metadata()
                .await
                .map_err(|e| Error::FileMetadataError(file_path.display().to_string(), e.into()))?
                .len() as usize,
        );
        let mut buf_reader = BufReader::new(file);
        buf_reader
            .read_to_end(&mut content_buf)
            .await
            .map_err(|e| Error::FileOpenError(file_path.display().to_string(), e.into()))?;
        let intv = callback(content_buf)?;
        let backup = file_path.with_extension(Utc::now().timestamp().to_string());
        fs::rename(&file_path, &backup)
            .await
            .map_err(|e| Error::FileRenameError(file_path.display().to_string(), e.into()))?;
        file_name.push_str(&file_path.display().to_string());
        renamed_file_name.push_str(&backup.display().to_string());
        return Ok(intv);
    }
    Ok((None, None))
}

use std::{net::SocketAddr, process::exit, sync::Arc, time::Duration};

use anyhow::anyhow;
use bytes::BytesMut;

use oracle_common::{
    io::ParseBuf,
    packets::data::function::rfs::RFSMod,
    raw::{
        RawInt,
        int::{BeU16, BeU32},
    },
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, ReadHalf},
    net::TcpListener,
    select,
    sync::mpsc,
    time::{Instant, sleep},
};
use tokio_util::sync::CancellationToken;

use crate::{
    ABNORMAL_EXIT_CODE, err,
    error::{Error, Result},
    guard::{ActiveSidGuard, ip::IpGuard},
    info, init_mdc,
    orad::{
        conn::Connection,
        global_locks::{ACTIVE_SID, AELLA_CONNECTION_TOKEN, AELLA_STATUS, PENDING_SHUTDOWN_USER_SID, next_connection_id},
        inst::AellaStatus,
        io::common::{read_ais_file, write_ais_file},
        param::{sys_inst_vars, sysvars},
    },
    trace,
};

pub mod conn;
pub mod global_locks;
pub mod handle;
pub mod inst;
pub mod io;
pub mod param;
pub mod sess;

#[cfg(debug_assertions)]
pub const BANNER: &'static str = concat!(
    env!("CARGO_PKG_DESCRIPTION"),
    " Debug ",
    env!("CARGO_PKG_VERSION"),
    " - ",
    env!("CARGO_CFG_TARGET_POINTER_WIDTH"),
    "bit Production"
);

#[cfg(not(debug_assertions))]
pub const BANNER: &'static str = concat!(
    env!("CARGO_PKG_DESCRIPTION"),
    " Release ",
    env!("CARGO_PKG_VERSION"),
    " - ",
    env!("CARGO_CFG_TARGET_POINTER_WIDTH"),
    "bit Production"
);

pub fn percentage(a: f64, b: f64) -> f64 {
    let p = (a / b) * 100.0;
    if p > 100.0 { 100.0 } else { p }
}

pub fn abnormal_exit() {
    log::info!("Bye.");
    exit(ABNORMAL_EXIT_CODE);
}

pub async fn init_server(port: u16) -> Result<(), anyhow::Error> {
    /*
    // Create a TCP listener bound to two addresses.
    let socket = Socket::new(Domain::IPV6, Type::STREAM, None)?;

    socket.set_only_v6(false)?;
    let addr = SocketAddr::from_str(&format!("[::]:{}", port))?;
    socket.bind(&addr.into())?;
    socket.listen(128)?;
    // socket.set_reuse_address(true)?;

    let std_listener: std::net::TcpListener = socket.into();
    std_listener.set_nonblocking(true)?;

    let listener: TcpListener = TcpListener::from_std(std_listener)?;
     */
    let addr = ("0.0.0.0", port);
    let listener = TcpListener::bind(addr).await?;
    log::info!("{} listen on {}:{}...", env!("CARGO_PKG_DESCRIPTION"), addr.0, addr.1);

    if let Some(db_unique_names) = sysvars().db_unique_names() {
        for name in db_unique_names {
            if sysvars().dgid(name) == 0 {
                match sys_inst_vars(name).and_then(|var| var.dgid()) {
                    Some(dgid) => {
                        log::warn!(
                            "Extended Service {} ID {}, non built-in services. Unable to check ID validity",
                            name,
                            dgid
                        );
                    }
                    None => {
                        log::error!("Service \"{}\", status UNKNOWN, Options: {:?}...", name, db_unique_names);
                        abnormal_exit();
                    }
                }
            }

            log::info!("Service \"{}\" has 1 instance(s).", name);
            log::info!("Instance \"{}\", status READY, has 1 handler(s) for this service...", name);
        }
    }

    // 加载检查点
    if let Some(ais) = &mut read_ais_file().await? {
        for (_dgid, status) in ais.inst.iter_mut() {
            let mut s = String::with_capacity(128);
            for its in status.its.iter_mut() {
                s.push_str(" #");
                s.push_str(&*its.thrd.to_string());
                s.push_str(": {");
                s.push_str("lsq=");
                // 通过配置文件重置
                let mut lsq_is_unset = false;
                match sys_inst_vars(&status.gdbn).and_then(|inst_var| inst_var.lsq_with_thrd2(*its.thrd)) {
                    Some(v) => {
                        its.lsq = RawInt::new(v);
                        its.lsq_value = v;
                        s.push_str(&*v.to_string());
                    }
                    None => {
                        // 设置为0
                        lsq_is_unset = true;
                        its.lsq = RawInt::new(0);
                        its.lsq_value = 0;
                        s.push_str("<UNSET>");
                    }
                }

                s.push_str(", hsq=");
                // 如果是通过参数文件设置hsq的话，需要设置为0，否则下次进来的话，就不会获取其他的间隙日志。
                match sys_inst_vars(&status.gdbn).and_then(|inst_var| inst_var.hsq_with_thrd2(*its.thrd)) {
                    Some(v) => {
                        its.hsq_value = v;
                        s.push_str(&*v.to_string());
                    }
                    None => {
                        // 设置为0
                        its.hsq = RawInt::new(0);
                        its.hsq_value = 0;
                        s.push_str(if lsq_is_unset { "<UNSET>" } else { "<AUTO>" });
                    }
                }
                s.push_str(", intervals={");
                let mut i = 0;
                for it in &its.arch_intervals {
                    if i > 0 {
                        s.push_str(",");
                    }
                    s.push_str("[");
                    s.push_str(&it.start().to_string());
                    s.push_str(",");
                    s.push_str(&it.end().to_string());
                    s.push_str(")");
                    i += 1;
                }
                s.push_str("}};");
            }
            log::info!(
                "Instance {:?}, Source Database {:?}, DBID {}, branch {}, {}",
                status.gdbn,
                status.pgdbn,
                *status.dbid,
                *status.branch,
                s.trim_end_matches(";")
            );
        }
        log::debug!("after::ais: {:?}", ais);

        let mut global_lock = AELLA_STATUS.write();
        *global_lock = ais.inst.clone();
    }

    // let mut dgid = 0;
    let net_read_timeout = sysvars().net_read_timeout() as u64;
    let conn_buf_init_size = sysvars().conn_buf_init_size() as usize;
    let max_connections = sysvars().max_connections() as usize;

    let ip_guard = IpGuard::new(sysvars().ip_rule_limits());

    // Reserved Build-in sid: 1-99
    {
        let mut sid = ACTIVE_SID.write();
        for i in 1..100 {
            sid.insert(i, false);
        }
    }

    loop {
        let shutdown_user_id = { *PENDING_SHUTDOWN_USER_SID.read() };
        if shutdown_user_id != 0 {
            // 延时500毫秒停止
            let _ = sleep(Duration::from_millis(500)).await;
            log::info!("{} shut down.", env!("CARGO_PKG_DESCRIPTION"));
            log::info!("Bye.");
            exit(0);
        }

        let sid = next_connection_id()?;
        let (socket, addr) = listener.accept().await?;
        if !ip_guard.do_guard(sid, &addr)? {
            continue;
        }

        // 专门传输数据的消息队列
        // let (data_bucket_tx, data_bucket_rx) = mpsc::unbounded_channel::<BytesMut>();
        let (data_bucket_tx, data_bucket_rx) = mpsc::channel::<(Duration, BytesMut)>(4096);
        let _from_addr = addr.clone();
        // 非SSL连接
        //
        let (mut read_half, write_half) = tokio::io::split(socket);

        // 取消句柄
        let token = CancellationToken::new();
        let write_token = token.clone();
        let read_token = token.clone();

        let Some(guard) = ActiveSidGuard::try_acquire(sid, max_connections) else {
            log::error!(
                "Can not connect to {}. Too many connections ({})",
                env!("CARGO_PKG_DESCRIPTION"),
                max_connections
            );
            continue;
        };
        let guard = Arc::new(guard);
        let read_guard = Arc::clone(&guard);
        let write_guard = Arc::clone(&guard);

        // 读线程
        tokio::spawn(async move {
            init_mdc();
            // 记录Token，用于批量关闭会话
            {
                AELLA_CONNECTION_TOKEN.write().insert(sid, token);
            }

            // 开始进入等待
            net_read(net_read_timeout, sid, addr, &mut read_half, data_bucket_tx, read_token).await;
            drop(read_guard);

            // 只在读线程移除
            AELLA_CONNECTION_TOKEN.write().remove(&sid);
        });

        // 写线程
        tokio::spawn(async move {
            init_mdc();
            handle_net_write(conn_buf_init_size, sid, addr, data_bucket_rx, write_half, write_token).await;
            drop(write_guard);
        });
        drop(guard);
        
    }

    // Ok(())
}

async fn net_read<T>(
    net_read_timeout: u64,
    sid: u32,
    _addr: SocketAddr,
    read_half: &mut ReadHalf<T>,
    data_bucket_tx: mpsc::Sender<(Duration, BytesMut)>,
    canceller: CancellationToken,
) where
    T: AsyncRead,
{
    let mut read_seq = 1;
    let mut buffer = BytesMut::with_capacity(0xFFFF);
    // 单次统计 Net Read
    let mut net_once_read_duration = Duration::ZERO;
    // 是否为正常退出的会话
    // 判断规则：buffer[4]==6 && buffer[9]==64
    let mut is_normal_close = false;
    loop {
        select! {
            _ = canceller.cancelled() => {
                break;
            },
            data = net_read_raw(sid, net_read_timeout, read_half, &mut buffer, &mut read_seq, &mut net_once_read_duration) => {
                match data {
                    Err(e) => {
                        if !is_normal_close {
                            err!(sid, "{}", e);
                        } else {
                            // 为了避免主库发送 [0, 10, 0, 0, 6, 0, 0, 0, 0, 64] 马上断开，这样就收不到
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            info!(sid, "recv EOF packet");
                        }
                        canceller.cancel();
                        break;
                    }
                    Ok(n) => {
                        if n == 10 {
                            is_normal_close = buffer[4] == 6 && buffer[9] == 64;
                        }
                        let Ok(raw) = split_to(&mut buffer, n) else {
                            err!(sid, "after net_read_raw split_to error: buf_len:{} n:{}", buffer.len(), n);
                            canceller.cancel();
                            break;
                        };
                        if let Err(e) = data_bucket_tx.send((net_once_read_duration, raw)).await {
                            err!(sid, "data_bucket_tx send error and drop data: {:?}", e);
                            canceller.cancel();
                            break;
                        }
                    }
                }
            }
        }
    }

    info!(sid, "reader exit.");
}

pub fn split_to(buf: &mut BytesMut, n: usize) -> anyhow::Result<BytesMut> {
    let len = buf.len();
    if len < n {
        return Err(anyhow!("at {} > len {}", n, len));
    }
    Ok(buf.split_to(n))
}

// 获取包头的长度
// 单字节的不在里面处理
pub fn get_packet_len(large_sdu: bool, buf: &BytesMut) -> Result<usize> {
    if buf.len() < 8 {
        // 需要等待下一个数据包的到来，再合并数据包
        return Err(Error::PacketTooShort {
            expected: 8,
            actual: buf.len(),
        }
        .into());
    }

    let buf = &mut ParseBuf(buf);
    if !large_sdu {
        // oracle 11g
        // 2B
        return Ok(*buf.parse_checked::<RawInt<BeU16>>(())? as usize);
    }

    // oracle 12c+
    // 4B
    Ok(*buf.parse_checked::<RawInt<BeU32>>(())? as usize)
}

// 刷新缓存
async fn flush_if_need(sid: u32, rfs_mode: Option<RFSMod>) {
    if let Some(RFSMod::Write) = rfs_mode {
        let s = { AELLA_STATUS.read().clone() };
        let ais = AellaStatus::new(s);
        if let Err(e) = write_ais_file("flush_if_need", ais).await {
            err!(sid, "{e}");
        } else {
            info!(sid, "checkpoint done.");
        }
    }
}

// dgid:
// 如果和主库配置的 log_archive_dest_N DB_UNIQUE_NAME 属性不一致，会导致如下报错
// ORA-16047: DGID mismatch between destination setting and target database
async fn handle_net_write<T>(
    conn_buf_init_size: usize,
    sid: u32,
    addr: SocketAddr,
    mut data_bucket_rx: mpsc::Receiver<(Duration, BytesMut)>,
    write_half: T,
    canceller: CancellationToken,
) where
    T: AsyncWrite + Unpin,
{
    let mut conn = Connection::new(conn_buf_init_size, sid, addr, write_half);

    'outer: loop {
        select! {
            _ = canceller.cancelled() => {
                flush_if_need(sid, conn.rfs_mode).await;
                break 'outer;
            }
            Some((net_once_read_duration, raw)) = data_bucket_rx.recv() => {

                if log::log_enabled!(log::Level::Trace) {
                    trace!(sid, "loop: log buffer len:{}...", raw.len());
                }

                match conn.read(raw, net_once_read_duration).await {
                    // Ok(false) => {
                    //     break
                    // }
                    Ok(()) => { /*continue*/ }
                    Err(Error::Eof | Error::Logoff) => {
                        canceller.cancel();
                        break;
                    }
                    Err(e) => {
                        canceller.cancel();
                        err!(sid, "{e}");
                        break
                    }
                }
            }
        }
    }

    info!(sid, "writer exit.");
}

// 从流中读取数据
// 300秒超时
pub async fn net_read_raw<T>(
    sid: u32,
    net_read_timeout: u64,
    stream: &mut T,
    buf: &mut BytesMut,
    seq: &mut usize,
    net_once_read_duration: &mut Duration,
) -> anyhow::Result<usize>
where
    T: AsyncRead + Unpin,
{
    // RAC环境，节点2可能会等很久才有数据，这个超时限制设置可能会有问题
    // 缓冲区大小
    let start = Instant::now();
    let size = match tokio::time::timeout(Duration::from_secs(net_read_timeout), stream.read_buf(buf)).await {
        Err(_elapsed) => {
            return Err(Error::NetworkReadTimeout(net_read_timeout).into());
        }
        Ok(Ok(0)) => return Err(Error::ConnectionAborted.into()),
        Ok(Ok(n)) => n,
        Ok(Err(e)) => return Err(Error::NetworkReadError(e.to_string()).into()),
    };

    if log::log_enabled!(log::Level::Trace) {
        trace!(sid, "len:{} net_read_raw...", size);
    }

    *seq += 1;
    *net_once_read_duration = start.elapsed();
    Ok(size)
}

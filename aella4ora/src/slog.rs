// ============= SID ========================
#[macro_export]
macro_rules! debug {
    ($sid:expr, $($arg:tt)*) => {
        log::debug!("SID:{:<2} {}", $sid, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! info {
    ($sid:expr, $($arg:tt)*) => {
        log::info!("SID:{:<2} {}", $sid, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! err {
    ($sid:expr, $($arg:tt)*) => {
        log::error!("SID:{:<2} {}", $sid, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! trace {
    ($sid:expr, $($arg:tt)*) => {
        log::trace!("SID:{:<2} {}", $sid, format_args!($($arg)*))
    };
}
#[macro_export]
macro_rules! warn {
    ($sid:expr, $($arg:tt)*) => {
        log::warn!("SID:{:<2} {}", $sid, format_args!($($arg)*))
    };
}

// ============= SID ========================
#[macro_export]
macro_rules! debug_with_all {
    ($sid:expr, $cpid:expr, $arc:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::debug!("SID:{:<2} SEQ:{}_{} CPID:{} ARC:{} {}", $sid, $thrd, $seq, $cpid, $arc, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! info_with_all {
    ($sid:expr, $cpid:expr, $arc:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::info!("SID:{:<2} SEQ:{}_{} CPID:{} ARC:{} {}", $sid, $thrd, $seq, $cpid, $arc, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! trace_with_all {
    ($sid:expr, $cpid:expr, $arc:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::trace!("SID:{:<2} SEQ:{}_{} CPID:{} ARC:{} {}", $sid, $thrd, $seq, $cpid, $arc, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! error_with_all {
    ($sid:expr, $cpid:expr, $arc:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::error!("SID:{:<2} SEQ:{}_{} CPID:{} ARC:{} {}", $sid, $thrd, $seq, $cpid, $arc, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! warn_with_all {
    ($sid:expr, $cpid:expr, $arc:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::warn!("SID:{:<2} SEQ:{}_{} CPID:{} ARC:{} {}", $sid, $thrd, $seq, $cpid, $arc, format_args!($($arg)*))
    };
}


#[macro_export]
macro_rules! debug_with_ss {
    ($sid:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::debug!("SID:{:<2} SEQ:{}_{} {}", $sid, $thrd, $seq, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! info_with_ss {
    ($sid:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::info!("SID:{:<2} SEQ:{}_{} {}", $sid, $thrd, $seq, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! trace_with_ss {
    ($sid:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::trace!("SID:{:<2} SEQ:{}_{} {}", $sid, $thrd, $seq, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! error_with_ss {
    ($sid:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::error!("SID:{:<2} SEQ:{}_{} {}", $sid, $thrd, $seq, format_args!($($arg)*))
    };
}

#[macro_export]
macro_rules! warn_with_ss {
    ($sid:expr, $thrd:expr, $seq:expr, $($arg:tt)*) => {
        log::warn!("SID:{:<2} SEQ:{}_{} {}", $sid, $thrd, $seq, format_args!($($arg)*))
    };
}
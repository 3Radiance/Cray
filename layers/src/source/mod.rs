pub mod freedom;
pub mod tcp;
pub mod tun;
pub mod udp;
pub mod unix;

use anyhow::{Result, anyhow, bail};
use libc::c_void;
use std::os::fd::AsRawFd;
use std::os::fd::BorrowedFd;
use std::sync::Arc;
use std::sync::Mutex;

pub static PROTECT: Mutex<Option<Arc<dyn SocketProtect>>> = Mutex::new(None);

pub fn set_protect<T: SocketProtect + 'static>(protect: T) {
    *PROTECT.lock().unwrap() = Some(Arc::new(protect));
}

pub fn get_protect() -> Option<Arc<dyn SocketProtect>> {
    PROTECT.lock().unwrap().clone()
}

pub fn clear_protect() {
    *PROTECT.lock().unwrap() = None
}

pub trait SocketProtect: Send + Sync {
    fn protect(&self, fd: BorrowedFd<'_>) -> Result<()>;
}

pub(crate) fn setup_protect(mode: Option<&str>, mark: Option<u32>) -> Result<()> {
    match mode {
        #[cfg(not(target_os = "android"))]
        Some("Create") => {
            let mark = mark.ok_or_else(|| anyhow!("failed protect mode need mark"))?;
            set_protect(TunProtect::new(mark));
        }
        Some("Fd") => {}
        #[cfg(target_os = "android")]
        Some(m) => bail!("protect mode {m} is not available on Android"),
        #[cfg(not(target_os = "android"))]
        Some(m) => bail!("unknown protect mode: {m}"),
        None => bail!("protect mode need 'Create' or 'Fd'"),
    }
    Ok(())
}

pub struct TunProtect {
    pub mark: u32,
}

impl TunProtect {
    pub fn new(mark: u32) -> Self {
        Self { mark }
    }

    pub fn set_mark(&self, fd: BorrowedFd<'_>) -> Result<()> {
        let ret = unsafe {
            libc::setsockopt(
                fd.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_MARK,
                &self.mark as *const u32 as *const c_void,
                std::mem::size_of::<u32>() as libc::socklen_t,
            )
        };
        if ret == -1 {
            return Err(anyhow!("Failed to set mark"));
        }
        Ok(())
    }
}

impl SocketProtect for TunProtect {
    fn protect(&self, fd: BorrowedFd<'_>) -> Result<()> {
        self.set_mark(fd)?;
        Ok(())
    }
}

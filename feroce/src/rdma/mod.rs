use crate::FeroceError;

pub mod buffer_pool;
pub mod cq;
pub mod device;
mod ffi;
#[cfg(feature = "gpu")]
pub mod gpu;
pub mod memory;
pub mod qp;
#[cfg(all(test, any(feature = "rdma-test", feature = "gpu")))]
pub(crate) mod test_utils;

pub use ffi::ibv_access_flags;
pub use ffi::ibv_mtu;
pub use ffi::ibv_qp_type;
pub use ffi::ibv_recv_wr;
pub use ffi::ibv_send_wr;
pub use ffi::ibv_sge;
pub use ffi::ibv_wc;
pub use ffi::ibv_wc_flags;
pub use ffi::ibv_wc_status;

pub const IBV_SEND_SIGNALED: u32 = ffi::ibv_send_flags::IBV_SEND_SIGNALED.0;

fn rdma_err(call: &'static str) -> FeroceError {
    FeroceError::Rdma {
        call,
        errno: std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
    }
}

fn rdma_err_code(call: &'static str, errno: i32) -> FeroceError {
    FeroceError::Rdma { call, errno }
}

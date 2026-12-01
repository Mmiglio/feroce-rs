use log::{debug, error};

use super::ffi;
use super::rdma_err;
use crate::FeroceError;
use std::sync::Arc;

use super::cq::CompletionQueue;
use super::device::{Device, LocalLink};
use super::qp::QpBuilder;

pub struct ProtectionDomain {
    pub(super) pd: *mut ffi::ibv_pd,
    pub(super) _device: Arc<Device>,
}

unsafe impl Send for ProtectionDomain {}
unsafe impl Sync for ProtectionDomain {}

impl ProtectionDomain {
    pub fn raw(&self) -> *mut ffi::ibv_pd {
        self.pd
    }

    // start building a QP on this protection domain, creates a QpBuilder
    pub fn create_qp(
        self: &Arc<Self>,
        send_cq: &Arc<CompletionQueue>,
        recv_cq: &Arc<CompletionQueue>,
        qp_type: ffi::ibv_qp_type,
        link: LocalLink,
    ) -> QpBuilder {
        QpBuilder::new(
            Arc::clone(self),
            Arc::clone(send_cq),
            Arc::clone(recv_cq),
            qp_type,
            link,
        )
    }
}

impl Drop for ProtectionDomain {
    fn drop(&mut self) {
        let ret = unsafe { ffi::ibv_dealloc_pd(self.pd) };
        if ret != 0 {
            error!("ibv_dealloc_pd failed: errno={}", ret);
        }
    }
}

pub struct MemoryRegion<S> {
    mr: *mut ffi::ibv_mr,
    _pd: Arc<ProtectionDomain>,
    storage: S,
}

unsafe impl<S: Send> Send for MemoryRegion<S> {}

impl MemoryRegion<Vec<u8>> {
    pub fn register(
        pd: &Arc<ProtectionDomain>,
        mut storage: Vec<u8>,
        access: ffi::ibv_access_flags,
    ) -> Result<Self, FeroceError> {
        let mr = unsafe {
            ffi::ibv_reg_mr(
                pd.raw(),
                storage.as_mut_ptr() as *mut std::ffi::c_void,
                storage.len(),
                access.0 as i32,
            )
        };

        if mr.is_null() {
            Err(rdma_err("ibv_reg_mr"))
        } else {
            debug!(
                "Registered MR: addr={:#x}, len={}",
                unsafe { (*mr).addr as u64 },
                unsafe { (*mr).length as u32 }
            );
            Ok(MemoryRegion {
                mr,
                _pd: Arc::clone(pd),
                storage,
            })
        }
    }
}

impl<S> MemoryRegion<S> {
    #[cfg(feature = "gpu")]
    pub fn register_dmabuf(
        pd: &Arc<ProtectionDomain>,
        offset: u64,
        length: usize,
        iova: u64,
        dmabuf_fd: i32,
        access: ffi::ibv_access_flags,
        storage: S,
    ) -> Result<Self, FeroceError> {
        let mr = unsafe {
            ffi::ibv_reg_dmabuf_mr(pd.raw(), offset, length, iova, dmabuf_fd, access.0 as i32)
        };

        if mr.is_null() {
            Err(rdma_err("ibv_reg_dmabuf_mr"))
        } else {
            debug!(
                "Registered DMA BUF MR: addr={:#x}, len={}",
                unsafe { (*mr).addr as u64 },
                unsafe { (*mr).length as u32 }
            );
            Ok(MemoryRegion {
                mr,
                _pd: Arc::clone(pd),
                storage,
            })
        }
    }

    pub fn addr(&self) -> u64 {
        unsafe { (*self.mr).addr as u64 }
    }

    pub fn length(&self) -> u32 {
        unsafe { (*self.mr).length as u32 }
    }

    pub fn lkey(&self) -> u32 {
        unsafe { (*self.mr).lkey }
    }

    pub fn rkey(&self) -> u32 {
        unsafe { (*self.mr).rkey }
    }

    // Shared access to the owned backing storage.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    // Mutable access to the owned backing storage.
    pub fn storage_mut(&mut self) -> &mut S {
        &mut self.storage
    }
}

impl<S> Drop for MemoryRegion<S> {
    fn drop(&mut self) {
        // the registration must go before storage frees the memory
        let ret = unsafe { ffi::ibv_dereg_mr(self.mr) };
        if ret != 0 {
            error!("ibv_dereg_mr failed: errno={}", ret);
        }
    }
}

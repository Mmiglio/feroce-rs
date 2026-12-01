use log::error;

use super::ffi;
use super::{rdma_err, rdma_err_code};
use crate::FeroceError;
use std::sync::Arc;

use super::device::Device;

pub struct CompletionChannel {
    pub(super) channel: *mut ffi::ibv_comp_channel,
    pub(super) _device: Arc<Device>,
}

unsafe impl Send for CompletionChannel {}
unsafe impl Sync for CompletionChannel {}

impl CompletionChannel {
    pub fn create(device: &Arc<Device>) -> Result<Self, FeroceError> {
        let ch = unsafe { ffi::ibv_create_comp_channel(device.context) };
        if ch.is_null() {
            Err(rdma_err("ibv_create_comp_channel"))
        } else {
            Ok(CompletionChannel {
                channel: ch,
                _device: Arc::clone(device),
            })
        }
    }

    // blocks; dropping the returned guard acks the event
    pub fn get_cq_event(&self) -> Result<CqEvent, FeroceError> {
        let mut cq: *mut ffi::ibv_cq = std::ptr::null_mut();
        let mut cq_ctx: *mut std::ffi::c_void = std::ptr::null_mut();

        let ret = unsafe { ffi::ibv_get_cq_event(self.channel, &mut cq, &mut cq_ctx) };

        if ret != 0 {
            Err(rdma_err_code("ibv_get_cq_event", ret))
        } else {
            Ok(CqEvent { cq })
        }
    }

    // poll() the channel fd first, so get_cq_event never blocks
    pub fn try_get_cq_event(&self, timeout_ms: i32) -> Result<Option<CqEvent>, FeroceError> {
        let fd = unsafe { (*self.channel).fd };

        // we want to monitor only the comp channel fd
        let mut pfd = libc::pollfd {
            fd,
            events: libc::POLLIN,
            revents: 0,
        };

        // check if there is an event (pollin) in the fd
        let ret = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
        match ret {
            -1 => {
                let err = std::io::Error::last_os_error();
                if err.kind() == std::io::ErrorKind::Interrupted {
                    // interrupted by a signal
                    return Ok(None);
                }
                return Err(rdma_err("poll"));
            }
            0 => return Ok(None), // timeout
            _ => {}               // proceed, data are available
        }

        // now get_cq_event won't block since poll flagged that there are data
        Ok(Some(self.get_cq_event()?))
    }
}

// consumed completion-channel event that acks itself when dropped
pub struct CqEvent {
    cq: *mut ffi::ibv_cq,
}

impl Drop for CqEvent {
    fn drop(&mut self) {
        unsafe { ffi::ibv_ack_cq_events(self.cq, 1) };
    }
}

impl Drop for CompletionChannel {
    fn drop(&mut self) {
        let ret = unsafe { ffi::ibv_destroy_comp_channel(self.channel) };
        if ret != 0 {
            error!("ibv_destroy_comp_channel failed: errno={}", ret);
        }
    }
}

pub struct CompletionQueue {
    pub(super) cq: *mut ffi::ibv_cq,
    pub(super) _device: Arc<Device>,
    pub(super) _channel: Option<Arc<CompletionChannel>>,
}

unsafe impl Send for CompletionQueue {}
unsafe impl Sync for CompletionQueue {}

impl CompletionQueue {
    pub fn raw(&self) -> *mut ffi::ibv_cq {
        self.cq
    }

    pub fn poll(&self, completions: &mut [ffi::ibv_wc]) -> Result<usize, FeroceError> {
        let ctx = unsafe { (*self.cq).context };
        let poll_fn = unsafe { (*ctx).ops.poll_cq.unwrap() };
        let num_completions =
            unsafe { poll_fn(self.cq, completions.len() as i32, completions.as_mut_ptr()) };

        if num_completions < 0 {
            Err(rdma_err_code("ibv_poll_cq", num_completions))
        } else {
            Ok(num_completions as usize)
        }
    }

    pub fn req_notify_cq(&self, solicited: bool) -> Result<(), FeroceError> {
        let ctx = unsafe { (*self.cq).context };
        let req_notify_cq_fn = unsafe { (*ctx).ops.req_notify_cq.unwrap() };
        let ret = unsafe { req_notify_cq_fn(self.cq, solicited as i32) };

        if ret != 0 {
            Err(rdma_err_code("ibv_req_notify_cq", ret))
        } else {
            Ok(())
        }
    }
}

impl Drop for CompletionQueue {
    fn drop(&mut self) {
        let ret = unsafe { ffi::ibv_destroy_cq(self.cq) };
        if ret != 0 {
            error!("ibv_destroy_cq failed: errno={}", ret);
        }
    }
}

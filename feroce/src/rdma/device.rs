use log::{debug, error, info};

use super::cq::{CompletionChannel, CompletionQueue};
use super::ffi;
use super::memory::ProtectionDomain;
use super::{rdma_err, rdma_err_code};
use crate::FeroceError;
use std::sync::Arc;

pub struct DeviceList {
    list: *mut *mut ffi::ibv_device,
    count: i32,
}

impl DeviceList {
    pub fn new() -> Result<Self, FeroceError> {
        let mut count: i32 = 0;
        let list = unsafe { ffi::ibv_get_device_list(&mut count) };

        if list.is_null() {
            Err(rdma_err("ibv_get_device_list"))
        } else {
            debug!("Found {} rdma devices", count);
            Ok(DeviceList { list, count })
        }
    }

    pub fn len(&self) -> usize {
        self.count as usize
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn raw_device(&self, i: usize) -> Option<*mut ffi::ibv_device> {
        if i >= self.len() {
            return None;
        }
        unsafe { Some(*self.list.add(i)) }
    }

    // get the name for device at index i
    pub fn device_name(&self, i: usize) -> Option<&str> {
        if i >= self.len() {
            return None;
        }
        unsafe {
            let device = *self.list.add(i);
            let name_ptr = ffi::ibv_get_device_name(device);
            if name_ptr.is_null() {
                return None;
            }
            std::ffi::CStr::from_ptr(name_ptr).to_str().ok()
        }
    }
}

impl Drop for DeviceList {
    fn drop(&mut self) {
        unsafe {
            ffi::ibv_free_device_list(self.list);
        }
    }
}

pub struct Device {
    pub(super) context: *mut ffi::ibv_context,
}

unsafe impl Send for Device {}
unsafe impl Sync for Device {}

impl Device {
    pub fn open(name: &str) -> Result<Self, FeroceError> {
        let devices = DeviceList::new()?;

        for i in 0..devices.len() {
            if devices.device_name(i) == Some(name) {
                let device_ptr = devices
                    .raw_device(i)
                    .ok_or(FeroceError::InvalidArg("unable to get device".to_string()))?;
                let context = unsafe { ffi::ibv_open_device(device_ptr) };
                if context.is_null() {
                    return Err(rdma_err("ibv_open_device"));
                } else {
                    debug!("Opened device {}", name);
                    return Ok(Device { context });
                }
            }
        }
        Err(FeroceError::InvalidArg(format!(
            "device '{}' not found",
            name
        )))
    }

    pub fn alloc_pd(self: &Arc<Self>) -> Result<ProtectionDomain, FeroceError> {
        let pd = unsafe { ffi::ibv_alloc_pd(self.context) };
        if pd.is_null() {
            Err(rdma_err("ibv_alloc_pd"))
        } else {
            Ok(ProtectionDomain {
                pd,
                _device: Arc::clone(self),
            })
        }
    }

    pub fn create_cq(self: &Arc<Self>, cqe: i32) -> Result<CompletionQueue, FeroceError> {
        let cq = unsafe {
            ffi::ibv_create_cq(
                self.context,
                cqe,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                0,
            )
        };

        if cq.is_null() {
            Err(rdma_err("ibv_create_cq"))
        } else {
            Ok(CompletionQueue {
                cq,
                _device: Arc::clone(self),
                _channel: None,
            })
        }
    }

    pub fn create_cq_with_channel(
        self: &Arc<Self>,
        cqe: i32,
        comp_channel: &Arc<CompletionChannel>,
    ) -> Result<CompletionQueue, FeroceError> {
        let cq = unsafe {
            ffi::ibv_create_cq(
                self.context,
                cqe,
                std::ptr::null_mut(),
                comp_channel.channel,
                0,
            )
        };

        if cq.is_null() {
            Err(rdma_err("ibv_create_cq"))
        } else {
            Ok(CompletionQueue {
                cq,
                _device: Arc::clone(self),
                _channel: Some(Arc::clone(comp_channel)),
            })
        }
    }

    pub fn query_gid(&self, port_num: u8, gid_index: i32) -> Result<ffi::ibv_gid, FeroceError> {
        let mut gid = ffi::ibv_gid::default();
        let ret = unsafe { ffi::ibv_query_gid(self.context, port_num, gid_index, &mut gid) };

        if ret != 0 {
            Err(rdma_err_code("ibv_query_gid", ret))
        } else {
            Ok(gid)
        }
    }

    pub fn query_port(&self, port_num: u8) -> Result<ffi::ibv_port_attr, FeroceError> {
        let mut attr = ffi::ibv_port_attr::default();

        let ret = unsafe { ffi::ibv_query_port_compact(self.context, port_num, &mut attr) };

        if ret != 0 {
            Err(rdma_err_code("ibv_query_port_compact", ret))
        } else {
            Ok(attr)
        }
    }

    pub fn query_gid_table(&self) -> Result<Vec<ffi::ibv_gid_entry>, FeroceError> {
        let max_entries = 64;
        let mut entries = Vec::with_capacity(max_entries);
        let ret = unsafe {
            ffi::_ibv_query_gid_table(
                self.context,
                entries.as_mut_ptr(),
                max_entries,
                0,
                std::mem::size_of::<ffi::ibv_gid_entry>(),
            )
        };

        if ret < 0 {
            Err(rdma_err_code("ibv_query_gid_table", ret as i32))
        } else {
            unsafe {
                entries.set_len(ret as usize);
                Ok(entries)
            }
        }
    }

    pub fn probe_link(
        &self,
        port_num: u8,
        gid_index: u8,
    ) -> Result<Option<LocalLink>, FeroceError> {
        let port_attr = self.query_port(port_num)?;
        let gid_entries = self.query_gid_table()?;

        for entry in &gid_entries {
            if entry.port_num == port_num as u32
                && entry.gid_index == gid_index as u32
                && entry.gid_type == ffi::ibv_gid_type::IBV_GID_TYPE_ROCE_V2 as u32
                && entry.gid.raw.iter().any(|&b| b != 0)
                && entry.gid.raw[10] == 0xff // look for ipv4-mapped GIDs
                && entry.gid.raw[11] == 0xff
                && port_attr.link_layer == ffi::IBV_LINK_LAYER_ETHERNET as u8
                && matches!(port_attr.state, ffi::ibv_port_state::IBV_PORT_ACTIVE)
            {
                return Ok(Some(LocalLink {
                    port_num,
                    gid_index,
                    mtu: port_attr.active_mtu,
                }));
            }
        }

        Ok(None)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct LocalLink {
    pub port_num: u8,
    pub gid_index: u8,
    pub mtu: ffi::ibv_mtu,
}

impl Drop for Device {
    fn drop(&mut self) {
        let ret = unsafe { ffi::ibv_close_device(self.context) };
        if ret != 0 {
            error!("ibv_close_device failed: errno={}", ret);
        }
    }
}

pub fn find_roce_device() -> Option<(String, Arc<Device>, LocalLink)> {
    let devices = DeviceList::new().ok()?;
    for i in 0..devices.len() {
        // skip to the next device on failure
        let Some(name) = devices.device_name(i) else {
            continue;
        };
        let Ok(device) = Device::open(name) else {
            continue;
        };
        let Ok(entries) = device.query_gid_table() else {
            continue;
        };

        for entry in &entries {
            let (port, gid_index) = (entry.port_num as u8, entry.gid_index as u8);
            if let Ok(Some(link)) = device.probe_link(port, gid_index) {
                info!(
                    "Discovery: device={}, port={}, gid_index={}, mtu={:?}",
                    name, port, gid_index, link.mtu as u32
                );
                return Some((name.to_string(), Arc::new(device), link));
            }
        }
    }
    None
}

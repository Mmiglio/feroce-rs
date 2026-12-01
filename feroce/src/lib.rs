pub mod connection;
pub mod error;
pub mod protocol;
pub mod rdma;
pub mod runtime;

pub use connection::{CmEvent, ConnectionManager};
pub use error::FeroceError;
pub use rdma::buffer_pool::{BufferHandle, BufferPool};
pub use rdma::cq::CompletionChannel;
pub use rdma::device::{Device, LocalLink};
pub use rdma::memory::ProtectionDomain;
pub use rdma::qp::{PreparedQueuePair, QpBuilder, QueuePair};
pub use runtime::{
    ConnectedRdmaEndpoint, PreparedRdmaEndpoint, RdmaConfig, RdmaEndpoint, connect_endpoint,
    setup_endpoint,
};

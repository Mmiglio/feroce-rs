use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::{Duration, Instant},
};

use feroce::rdma::{self, buffer_pool::BufferAllocator, device::LocalLink};
use feroce::{
    CmEvent, ConnectedRdmaEndpoint, ConnectionManager, Device, FeroceError, PreparedRdmaEndpoint,
    QueuePair, RdmaConfig, connect_endpoint, protocol::QpConnectionInfo, setup_endpoint,
};
use log::{error, info, warn};

use crate::metrics::{GroupSample, StreamMetrics};

#[derive(Clone)]
pub struct StreamSpec {
    pub name: String,
    pub remote: SocketAddr,
    // 0 = any
    pub remote_qpn: u32,
}

pub enum Peers {
    Active(Vec<StreamSpec>),
    Passive(u32),
}

impl Peers {
    pub fn num_streams(&self) -> u32 {
        match self {
            Peers::Active(streams) => streams.len() as u32,
            Peers::Passive(n) => *n,
        }
    }
}

pub struct SessionConfig {
    pub bind_addr: IpAddr,
    pub cm_port: u16,
    pub peers: Peers,

    pub rdma_device: String,
    pub port_num: u8,
    pub gid_index: u8,
    pub rdma: RdmaConfig,
}

struct QpContext {
    qp: Arc<QueuePair>,
    poller_handle: JoinHandle<()>,
    metrics: StreamMetrics,
}

// an endpoint waiting for its peer to answer our OpenQp
struct Opening<A: BufferAllocator> {
    prepared: PreparedRdmaEndpoint<A>,
    name: String,
    stream_id: u32,
}

const CLOSE_ACK_WAIT: Duration = Duration::from_millis(500);
const OPEN_ACK_WAIT: Duration = Duration::from_secs(2);
const OPEN_RETRIES: u8 = 2;

// called per monitoring tick; returning true asks the event loop to shut down
pub type Monitor = Box<dyn FnMut(&[GroupSample], Duration) -> bool>;

// Called once per stream after its poller is joined.
pub type OnStreamClosed = Box<dyn FnMut(&StreamMetrics)>;

pub fn run_session<A, F>(
    cfg: SessionConfig,
    allocator: A,
    spawn_poller: F,
    monitor: Monitor,
    on_stream_closed: OnStreamClosed,
    shutdown: Arc<AtomicBool>,
) -> Result<(), Box<dyn std::error::Error>>
where
    A: BufferAllocator,
    F: FnMut(ConnectedRdmaEndpoint<A>, u32, StreamMetrics) -> JoinHandle<()>,
{
    let streams = match &cfg.peers {
        Peers::Active(streams) => Some(streams.clone()),
        Peers::Passive(_) => None,
    };

    let mut runner = SessionRunner::new(
        cfg,
        allocator,
        spawn_poller,
        monitor,
        on_stream_closed,
        shutdown,
    )?;

    match streams {
        Some(streams) => runner.connect_and_run(&streams)?,
        None => runner.listen_and_run()?,
    }

    Ok(())
}

pub struct SessionRunner<F, A>
where
    A: BufferAllocator,
    F: FnMut(ConnectedRdmaEndpoint<A>, u32, StreamMetrics) -> JoinHandle<()>,
{
    cfg: SessionConfig,
    device: Arc<rdma::device::Device>,
    link: LocalLink,
    allocator: A,

    cm: ConnectionManager,
    qps: HashMap<u32, QpContext>,
    opening: HashMap<u32, Opening<A>>,

    spawn_poller: F,
    shutdown: Arc<AtomicBool>,

    // temporary, ideally we should get it from somewhere else
    next_stream_id: u32,

    monitor: Monitor,
    on_stream_closed: OnStreamClosed,
}

impl<F, A> SessionRunner<F, A>
where
    A: BufferAllocator,
    F: FnMut(ConnectedRdmaEndpoint<A>, u32, StreamMetrics) -> JoinHandle<()>,
{
    pub fn new(
        cfg: SessionConfig,
        allocator: A,
        spawn_poller: F,
        monitor: Monitor,
        on_stream_closed: OnStreamClosed,
        shutdown: Arc<AtomicBool>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let device = Arc::new(Device::open(&cfg.rdma_device)?);
        let link = device
            .probe_link(cfg.port_num, cfg.gid_index)?
            .ok_or(format!(
                "{} GID index {} is not an active RoCE v2 endpoint",
                cfg.rdma_device, cfg.gid_index
            ))?;

        let cm = ConnectionManager::new(cfg.bind_addr, cfg.cm_port)?;

        Ok(SessionRunner {
            cfg,
            device,
            link,
            allocator,
            cm,
            qps: HashMap::new(),
            opening: HashMap::new(),
            spawn_poller,
            shutdown,
            next_stream_id: 0,
            monitor,
            on_stream_closed,
        })
    }

    // active side: every OpenQp goes out before the loop starts, so a silent peer
    // delays only its own stream and ctrl-c still lands
    pub fn connect_and_run(
        &mut self,
        streams: &[StreamSpec],
    ) -> Result<(), Box<dyn std::error::Error>> {
        for spec in streams {
            let prepared =
                setup_endpoint(&self.device, self.link, &self.cfg.rdma, &self.allocator)?;
            let local_qpn = prepared.local_info.qp_num;

            self.cm.request_open(
                spec.remote,
                &prepared.local_info,
                spec.remote_qpn,
                OPEN_ACK_WAIT,
                OPEN_RETRIES,
            )?;

            // the id is the stream's position in the map, never its ack's arrival order
            let stream_id = self.next_stream_id;
            self.next_stream_id += 1;
            self.opening.insert(
                local_qpn,
                Opening {
                    prepared,
                    name: spec.name.clone(),
                    stream_id,
                },
            );
        }

        self.event_loop()
    }

    // passive side, wait for incoming connections
    pub fn listen_and_run(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        self.event_loop()
    }

    fn event_loop(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        // set cm read timeout to avoid blocking the loop
        self.cm.set_read_timeout(Duration::from_millis(100))?;

        // monitor
        let mut last_print = Instant::now();
        let monitoring_interval = Duration::from_secs(1);

        loop {
            if let Some(event) = self.cm.try_process_next()? {
                // we have an actual CM event (open/close QP), handle it
                self.handle_cm_event(event)?;
            }

            // close the streams that are finished (mainly for the sender)
            self.close_finished_streams()?;

            // monitoring, signal interrupts etc
            if self.shutdown.load(Ordering::Relaxed) {
                info!("Shutdown signal received, shutting down...");
                break;
            }

            // every QP opened and then closed again: the run is over
            if self.next_stream_id > 0 && self.qps.is_empty() && self.opening.is_empty() {
                break;
            }

            if last_print.elapsed() >= monitoring_interval {
                let interval = last_print.elapsed();
                let samples: Vec<GroupSample> = self
                    .qps
                    .values()
                    .map(|ctx| ctx.metrics.group.sample(interval))
                    .collect();
                let quit = (self.monitor)(&samples, interval);
                last_print = Instant::now();
                if quit {
                    info!("Quit requested, shutting down...");
                    break;
                }
            }
        }

        // event loop has been interrupted, clean up remaining resources
        for (qpn, ctx) in std::mem::take(&mut self.qps) {
            self.close_stream(qpn, ctx);
        }

        Ok(())
    }

    fn handle_cm_event(&mut self, event: CmEvent) -> Result<(), Box<dyn std::error::Error>> {
        match event {
            CmEvent::NewConnection {
                peer_ip,
                remote_qpn,
                remote_info,
            } => self.accept_stream(peer_ip, remote_qpn, &remote_info),
            CmEvent::Opened {
                peer_ip,
                local_qpn,
                remote_info,
            } => self.open_stream(peer_ip, local_qpn, &remote_info),
            CmEvent::OpenRefused { local_qpn, why } => {
                let name = self
                    .opening
                    .remove(&local_qpn)
                    .map(|open| open.name)
                    .unwrap_or_else(|| format!("QP {local_qpn}"));
                Err(Box::new(FeroceError::Protocol(format!("{name}: {why}"))))
            }
            CmEvent::CloseQp {
                peer_ip: _,
                local_qpn,
                remote_qpn: _,
            } => {
                // get the qp from the list
                let Some(qp_ctx) = self.qps.remove(&local_qpn) else {
                    return Err(Box::new(FeroceError::Protocol(
                        "Error! the QP is not present in the list".to_string(),
                    )));
                };

                qp_ctx.qp.modify_to_error()?;

                if let Err(e) = qp_ctx.poller_handle.join() {
                    error!("Poller thread panicked: {:?}", e);
                }

                self.cm.ack_close_qp(local_qpn)?;

                (self.on_stream_closed)(&qp_ctx.metrics);

                Ok(())
            }
        }
    }

    // the peer dialled us: make the QP it asked for, then tell it our side
    fn accept_stream(
        &mut self,
        peer_ip: IpAddr,
        remote_qpn: u32,
        remote_info: &QpConnectionInfo,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let prepared = setup_endpoint(&self.device, self.link, &self.cfg.rdma, &self.allocator)?;

        // RTS before the ack: the peer may post WRs the moment it lands
        let connected = connect_endpoint(prepared, remote_info)?;
        self.cm
            .set_local_info(peer_ip, remote_qpn, &connected.local_info)?;

        let stream_id = self.next_stream_id;
        self.next_stream_id += 1;
        let name = format!("stream-{stream_id}");
        self.start_stream(connected, stream_id, &name, remote_qpn, peer_ip);
        Ok(())
    }

    // our own OpenQp was answered: the endpoint has been waiting since request_open
    fn open_stream(
        &mut self,
        peer_ip: IpAddr,
        local_qpn: u32,
        remote_info: &QpConnectionInfo,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let Some(open) = self.opening.remove(&local_qpn) else {
            return Err(Box::new(FeroceError::Protocol(format!(
                "QP {local_qpn} was opened but nothing was waiting for it"
            ))));
        };
        let connected = connect_endpoint(open.prepared, remote_info)?;
        self.start_stream(
            connected,
            open.stream_id,
            &open.name,
            remote_info.qp_num,
            peer_ip,
        );
        Ok(())
    }

    fn start_stream(
        &mut self,
        connected: ConnectedRdmaEndpoint<A>,
        stream_id: u32,
        name: &str,
        remote_qpn: u32,
        peer_ip: IpAddr,
    ) {
        // keep a reference, connected moves to the poller thread
        let qp = Arc::clone(&connected.qp);
        let metrics = StreamMetrics::new(name, stream_id, qp.qp_num(), remote_qpn, peer_ip);
        let poller_handle = (self.spawn_poller)(connected, stream_id, metrics.clone());
        self.qps.insert(
            qp.qp_num(),
            QpContext {
                qp,
                poller_handle,
                metrics,
            },
        );
    }

    fn close_finished_streams(&mut self) -> Result<(), Box<dyn std::error::Error>> {
        let finished: Vec<u32> = self
            .qps
            .iter()
            .filter(|(_, ctx)| ctx.poller_handle.is_finished())
            .map(|(qpn, _)| *qpn)
            .collect();

        for qpn in finished {
            let ctx = self.qps.remove(&qpn).unwrap();
            self.close_stream(qpn, ctx);
        }

        Ok(())
    }

    // best-effort: one failing stream must not stop the others being cleaned up
    fn close_stream(&mut self, qpn: u32, ctx: QpContext) {
        if let Err(e) = ctx.qp.modify_to_error() {
            warn!("Failed to transition QP {qpn} to error: {e}");
        }
        let _ = ctx.poller_handle.join();
        (self.on_stream_closed)(&ctx.metrics);
        if let Err(e) = self.cm.close_qp(qpn, CLOSE_ACK_WAIT, 2) {
            info!("QP {qpn} closed without the peer's ack: {e}");
        }
    }
}

impl<F, A> Drop for SessionRunner<F, A>
where
    A: BufferAllocator,
    F: FnMut(ConnectedRdmaEndpoint<A>, u32, StreamMetrics) -> JoinHandle<()>,
{
    fn drop(&mut self) {
        if self.qps.is_empty() {
            return;
        }
        info!("Cleaning up {} open QP(s) on shutdown", self.qps.len());
        for (qpn, qp_ctx) in self.qps.drain() {
            if let Err(e) = qp_ctx.qp.modify_to_error() {
                warn!("Failed to transition QP {qpn} to error: {e}");
            }
            let _ = qp_ctx.poller_handle.join();
            if let Err(e) = self.cm.close_qp(qpn, CLOSE_ACK_WAIT, 1) {
                info!("QP {qpn} closed without the peer's ack: {e}");
            }
        }
    }
}

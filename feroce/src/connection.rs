use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use log::{debug, info, warn};

use crate::protocol::{
    AckType, QP_MESSAGE_SIZE, QpConnectionInfo, QpFlags, QpMessage, RequestType, gid_from_ipv4,
    ipv4_from_gid,
};

use crate::FeroceError;

// throttle re-ACKs, so a peer retrying OpenQp cannot cause a storm
const REACK_INTERVAL: Duration = Duration::from_millis(100);

// a peer cannot grow what a blocking wait sets aside
const MAX_QUEUED: usize = 256;

struct Pending {
    remote_info: QpConnectionInfo,
    reply_addr: SocketAddr,
}

struct Qp {
    peer_addr: SocketAddr,
    local_info: QpConnectionInfo,
    remote_info: QpConnectionInfo,
    closing: bool,
    last_ack_sent: Instant,
}

impl Qp {
    fn new(
        peer_addr: SocketAddr,
        local_info: QpConnectionInfo,
        remote_info: QpConnectionInfo,
    ) -> Self {
        Qp {
            peer_addr,
            local_info,
            remote_info,
            closing: false,
            last_ack_sent: Instant::now(),
        }
    }

    fn begin_closing(&mut self) -> Result<(), FeroceError> {
        if self.closing {
            return Err(FeroceError::Protocol("QP is already closing".into()));
        }
        self.closing = true;
        Ok(())
    }
}

#[derive(Debug)]
pub enum CmEvent {
    // the application must create a QP and call set_local_info
    NewConnection {
        peer_ip: IpAddr,
        remote_qpn: u32,
        remote_info: QpConnectionInfo,
    },
    // close the local QP, then ack the peer
    CloseQp {
        peer_ip: IpAddr,
        local_qpn: u32,
        remote_qpn: u32,
    },
    // the peer answered our OpenQp: finish the local QP with this remote info
    Opened {
        peer_ip: IpAddr,
        local_qpn: u32,
        remote_info: QpConnectionInfo,
    },
    OpenRefused {
        local_qpn: u32,
        why: String,
    },
}

// an OpenQp we sent and have not been answered yet
struct Opening {
    msg: QpMessage,
    dest: SocketAddr,
    local_info: QpConnectionInfo,
    want_qpn: u32,
    next_try: Instant,
    tries_left: u8,
    every: Duration,
}

// a peer answers a request by echoing our QPN and IP in the remote fields
struct Expect {
    request: RequestType,
    peer: IpAddr,
    local_qpn: u32,
    local_ip: u32,
}

impl Expect {
    fn new(request: RequestType, peer: IpAddr, local_info: &QpConnectionInfo) -> Self {
        Expect {
            request,
            peer,
            local_qpn: local_info.qp_num,
            local_ip: ipv4_from_gid(&local_info.gid),
        }
    }

    fn mine(&self, msg: &QpMessage, from: IpAddr) -> bool {
        from == self.peer && msg.rem_qpn == self.local_qpn && msg.rem_ip == self.local_ip
    }
}

enum Pumped {
    Reply(QpMessage),
    Event(CmEvent),
    // discarded, or answered without the application needing to know
    Idle,
}

pub struct ConnectionManager {
    socket: UdpSocket,
    pending: HashMap<(IpAddr, u32), Pending>,
    qps: HashMap<u32, Qp>,
    opening: HashMap<u32, Opening>,
    // events that arrived while a blocking wait held the socket
    queued: VecDeque<CmEvent>,
}

impl ConnectionManager {
    pub fn new(bind_addr: IpAddr, port: u16) -> Result<Self, FeroceError> {
        let socket = UdpSocket::bind(SocketAddr::new(bind_addr, port))?;
        info!("Binding Connection Manager to {}:{}", bind_addr, port);
        Ok(ConnectionManager {
            socket,
            pending: HashMap::new(),
            qps: HashMap::new(),
            opening: HashMap::new(),
            queued: VecDeque::new(),
        })
    }

    pub fn cm_port(&self) -> Result<u16, io::Error> {
        Ok(self.socket.local_addr()?.port())
    }

    pub fn set_read_timeout(&mut self, timeout: Duration) -> Result<(), FeroceError> {
        self.socket.set_read_timeout(Some(timeout))?;
        Ok(())
    }

    fn recv_message(socket: &UdpSocket) -> Result<(QpMessage, SocketAddr), FeroceError> {
        let mut buf = [0u8; QP_MESSAGE_SIZE];
        let (msg_size, src_addr) = socket.recv_from(&mut buf).map_err(|e| {
            if e.kind() == io::ErrorKind::TimedOut
                || e.kind() == io::ErrorKind::WouldBlock
                || e.kind() == io::ErrorKind::Interrupted
            {
                FeroceError::Timeout
            } else {
                FeroceError::Io(e)
            }
        })?;

        if msg_size != QP_MESSAGE_SIZE {
            return Err(FeroceError::Protocol(format!(
                "expected {} bytes, received {}",
                QP_MESSAGE_SIZE, msg_size
            )));
        }

        Ok((QpMessage::unpack(&buf)?, src_addr))
    }

    // the only reader of the socket, so every caller classifies a datagram alike
    fn pump(&mut self, want: Option<&Expect>) -> Result<Pumped, FeroceError> {
        let (msg, from) = match Self::recv_message(&self.socket) {
            Ok(v) => v,
            Err(FeroceError::Protocol(e)) => {
                warn!("Discarding malformed CM packet: {e}");
                return Ok(Pumped::Idle);
            }
            Err(e) => return Err(e),
        };

        if msg.flags.ack_valid() {
            if let Some(expect) = want
                && expect.mine(&msg, from.ip())
            {
                return Ok(Pumped::Reply(msg));
            }
            if let Some(event) = self.answer_open(&msg, from)? {
                return Ok(Pumped::Event(event));
            }
            debug!("Discarding a reply nobody is waiting for, from {from}: {msg}");
            return Ok(Pumped::Idle);
        }

        let request = match msg.flags.request_type() {
            Ok(request) => request,
            Err(val) => {
                warn!("Discarding CM packet from {from} with unknown request type {val}");
                return Ok(Pumped::Idle);
            }
        };

        if let Some(expect) = want
            && expect.request == RequestType::CloseQp
            && request == RequestType::CloseQp
            && expect.mine(&msg, from.ip())
        {
            info!("Peer is closing QP {} too, close agreed", expect.local_qpn);
            return Ok(Pumped::Reply(msg));
        }

        let event = match request {
            RequestType::OpenQp => self.handle_open_qp(&msg, from)?,
            RequestType::CloseQp => self.handle_close_qp(&msg, from)?,
            other => {
                warn!("Discarding CM packet from {from} with unexpected request type {other:?}");
                None
            }
        };

        Ok(event.map_or(Pumped::Idle, Pumped::Event))
    }

    pub fn process_next(&mut self) -> Result<CmEvent, FeroceError> {
        loop {
            if let Some(event) = self.queued.pop_front() {
                return Ok(event);
            }
            if let Some(event) = self.drive_opens() {
                return Ok(event);
            }
            if let Pumped::Event(event) = self.pump(None)? {
                return Ok(event);
            }
        }
    }

    pub fn try_process_next(&mut self) -> Result<Option<CmEvent>, FeroceError> {
        match self.process_next() {
            Ok(event) => Ok(Some(event)),
            Err(FeroceError::Timeout) => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn request(
        &mut self,
        msg: &QpMessage,
        dest: SocketAddr,
        expect: &Expect,
        timeout: Duration,
        max_retries: u8,
    ) -> Result<QpMessage, FeroceError> {
        let previous = self.socket.read_timeout()?;
        self.socket.set_read_timeout(Some(timeout))?;
        let reply = self.send_until_answered(msg, dest, expect, timeout, max_retries);
        self.socket.set_read_timeout(previous)?;
        reply
    }

    fn send_until_answered(
        &mut self,
        msg: &QpMessage,
        dest: SocketAddr,
        expect: &Expect,
        timeout: Duration,
        max_retries: u8,
    ) -> Result<QpMessage, FeroceError> {
        for left in (0..max_retries.max(1)).rev() {
            if let Err(e) = self.socket.send_to(&msg.pack(), dest) {
                warn!("Sending {:?} to {dest} failed: {e}", expect.request);
                continue;
            }

            let until = Instant::now() + timeout;
            while Instant::now() < until {
                let reply = match self.pump(Some(expect)) {
                    Ok(Pumped::Reply(reply)) => reply,
                    Ok(Pumped::Event(event)) => {
                        self.queue(event);
                        continue;
                    }
                    Ok(Pumped::Idle) => continue,
                    Err(FeroceError::Timeout) => break,
                    Err(e) => return Err(e),
                };

                // the peer's own close request, taken as agreement
                if !reply.flags.ack_valid() {
                    return Ok(reply);
                }

                match reply.flags.ack_type() {
                    Ok(AckType::NoQp) => {
                        warn!("Peer has no QP resources available, reply: {reply}");
                        return Err(FeroceError::PeerNoResources);
                    }
                    Ok(AckType::AckError) => {
                        warn!("Peer replied with error ack, reply: {reply}");
                        return Err(FeroceError::PeerAckError);
                    }
                    Ok(AckType::Ack) if reply.flags.request_type() == Ok(expect.request) => {
                        return Ok(reply);
                    }
                    _ => warn!("Peer refused {:?}, reply: {reply}", expect.request),
                }
            }

            if left > 0 {
                warn!("No ack for {:?}, {left} retries left", expect.request);
            }
        }

        Err(FeroceError::Timeout)
    }

    fn queue(&mut self, event: CmEvent) {
        if self.queued.len() < MAX_QUEUED {
            self.queued.push_back(event);
        } else {
            warn!("Set-aside CM events are full, dropping one");
        }
    }

    fn handle_open_qp(
        &mut self,
        msg: &QpMessage,
        from: SocketAddr,
    ) -> Result<Option<CmEvent>, FeroceError> {
        let remote_info = QpConnectionInfo {
            qp_num: msg.loc_qpn,
            psn: msg.loc_psn,
            rkey: msg.loc_rkey,
            addr: msg.loc_base_addr,
            gid: gid_from_ipv4(msg.loc_ip),
        };
        let reply_addr = SocketAddr::new(from.ip(), msg.udp_port);

        info!(
            "Received OpenQP request from {}, remote QPN={}",
            from, remote_info.qp_num
        );

        let known = self.qps.values_mut().find(|qp| {
            qp.remote_info.qp_num == msg.loc_qpn && ipv4_from_gid(&qp.remote_info.gid) == msg.loc_ip
        });

        if let Some(qp) = known {
            if qp.last_ack_sent.elapsed() < REACK_INTERVAL {
                debug!(
                    "Suppressing duplicate OpenQP for remote QPN {} from {from} (rate-limited)",
                    msg.loc_qpn
                );
                return Ok(None);
            }

            warn!(
                "Remote QPN {} from {from} already connected. Sending new ACK",
                msg.loc_qpn
            );
            Self::send_reply(
                &self.socket,
                &qp.local_info,
                &qp.remote_info,
                QpFlags::new(RequestType::OpenQp, AckType::Ack, true),
                reply_addr,
            )?;
            qp.last_ack_sent = Instant::now();
            return Ok(None);
        }

        let pending = Pending {
            remote_info,
            reply_addr,
        };
        if self
            .pending
            .insert((from.ip(), msg.loc_qpn), pending)
            .is_some()
        {
            warn!(
                "Duplicated connection request: peer addr={}, local qpn={}",
                from.ip(),
                msg.loc_qpn
            );
        }

        Ok(Some(CmEvent::NewConnection {
            peer_ip: from.ip(),
            remote_qpn: msg.loc_qpn,
            remote_info,
        }))
    }

    pub fn set_local_info(
        &mut self,
        peer_ip: IpAddr,
        remote_qpn: u32,
        local_info: &QpConnectionInfo,
    ) -> Result<(), FeroceError> {
        let pending = self.pending.remove(&(peer_ip, remote_qpn)).ok_or_else(|| {
            FeroceError::Protocol(format!(
                "Connection request ({}, {}) not found in pending",
                peer_ip, remote_qpn
            ))
        })?;

        info!(
            "Completing connection handshake with {}. Remote QPN={}, local QPN={}",
            peer_ip, remote_qpn, local_info.qp_num
        );

        Self::send_reply(
            &self.socket,
            local_info,
            &pending.remote_info,
            QpFlags::new(RequestType::OpenQp, AckType::Ack, true),
            pending.reply_addr,
        )?;

        self.qps.insert(
            local_info.qp_num,
            Qp::new(pending.reply_addr, *local_info, pending.remote_info),
        );

        Ok(())
    }

    fn handle_close_qp(
        &mut self,
        msg: &QpMessage,
        from: SocketAddr,
    ) -> Result<Option<CmEvent>, FeroceError> {
        let local_qpn = msg.rem_qpn;
        let remote_qpn = msg.loc_qpn;
        let reply_addr = SocketAddr::new(from.ip(), msg.udp_port);

        info!(
            "Received CloseQP request from {}. Remote QPN={}, local QPN={}",
            from, remote_qpn, local_qpn
        );

        // only the QP's own peer may close it, and only by naming the right remote QPN
        let refusal = match self.qps.get(&local_qpn) {
            None => Some((
                AckType::NoQp,
                format!("local QPN {local_qpn} does not exist"),
            )),
            Some(qp) if qp.peer_addr.ip() != from.ip() => Some((
                AckType::NAck,
                format!(
                    "it came from {}, not from its peer {}",
                    from.ip(),
                    qp.peer_addr.ip()
                ),
            )),
            Some(qp) if qp.remote_info.qp_num != remote_qpn => Some((
                AckType::NAck,
                format!(
                    "remote QPN {remote_qpn} is not the expected {}",
                    qp.remote_info.qp_num
                ),
            )),
            Some(_) => None,
        };

        if let Some((ack, why)) = refusal {
            warn!("Refusing CloseQp for local QPN {local_qpn}: {why}");
            let (local_info, remote_info) = match self.qps.get(&local_qpn) {
                Some(qp) => (qp.local_info, qp.remote_info),
                None => Self::infos_from(msg),
            };
            Self::send_reply(
                &self.socket,
                &local_info,
                &remote_info,
                QpFlags::new(RequestType::CloseQp, ack, true),
                reply_addr,
            )?;
            return Ok(None);
        }

        let qp = self.qps.get_mut(&local_qpn).expect("refusal covers None");
        if qp.begin_closing().is_err() {
            warn!("QPN {local_qpn} already closing, duplicate close. Ignoring.");
            return Ok(None);
        }

        Ok(Some(CmEvent::CloseQp {
            peer_ip: qp.peer_addr.ip(),
            local_qpn,
            remote_qpn,
        }))
    }

    // the application calls this after closing its local QP
    pub fn ack_close_qp(&mut self, local_qpn: u32) -> Result<(), FeroceError> {
        let Some(qp) = self.qps.get(&local_qpn) else {
            return Err(FeroceError::Protocol(
                "requested close QP ack, but the QP doesn't exist".to_string(),
            ));
        };

        if !qp.closing {
            return Err(FeroceError::Protocol(
                "requested to ack close QP, but it is not in Closing state".to_string(),
            ));
        }

        Self::send_reply(
            &self.socket,
            &qp.local_info,
            &qp.remote_info,
            QpFlags::new(RequestType::CloseQp, AckType::Ack, true),
            qp.peer_addr,
        )?;
        self.qps.remove(&local_qpn);

        Ok(())
    }

    fn send_reply(
        socket: &UdpSocket,
        local_info: &QpConnectionInfo,
        remote_info: &QpConnectionInfo,
        qp_flags: QpFlags,
        dest: SocketAddr,
    ) -> Result<(), FeroceError> {
        let port = socket.local_addr()?.port();
        let reply = build_qp_message(qp_flags, local_info, remote_info, port);
        socket.send_to(&reply.pack(), dest)?;
        Ok(())
    }

    // send an OpenQp and return; the ack arrives as CmEvent::Opened
    pub fn request_open(
        &mut self,
        remote_addr: SocketAddr,
        local_info: &QpConnectionInfo,
        remote_qpn: u32,
        every: Duration,
        max_retries: u8,
    ) -> Result<(), FeroceError> {
        let msg = QpMessage {
            flags: QpFlags::new(RequestType::OpenQp, AckType::Null, false),
            loc_qpn: local_info.qp_num,
            loc_psn: local_info.psn,
            loc_rkey: local_info.rkey,
            loc_base_addr: local_info.addr,
            loc_ip: ipv4_from_gid(&local_info.gid),
            rem_qpn: remote_qpn,
            udp_port: self.cm_port()?,
            ..Default::default()
        };

        // drive_opens only runs between reads, so a read must not outlast the retry
        if self.socket.read_timeout()?.is_none_or(|t| t > every) {
            self.socket.set_read_timeout(Some(every))?;
        }

        info!(
            "Sending OpenQP to {}, local QPN={}, requested remote QPN={}",
            remote_addr, local_info.qp_num, remote_qpn
        );
        if let Err(e) = self.socket.send_to(&msg.pack(), remote_addr) {
            warn!("Sending OpenQp to {remote_addr} failed: {e}");
        }

        self.opening.insert(
            local_info.qp_num,
            Opening {
                msg,
                dest: remote_addr,
                local_info: *local_info,
                want_qpn: remote_qpn,
                next_try: Instant::now() + every,
                tries_left: max_retries,
                every,
            },
        );
        Ok(())
    }

    fn answer_open(
        &mut self,
        reply: &QpMessage,
        from: SocketAddr,
    ) -> Result<Option<CmEvent>, FeroceError> {
        let local_qpn = reply.rem_qpn;
        let Some(open) = self.opening.get(&local_qpn) else {
            return Ok(None);
        };
        if from.ip() != open.dest.ip() || reply.rem_ip != ipv4_from_gid(&open.local_info.gid) {
            return Ok(None);
        }

        let why = match reply.flags.ack_type() {
            Ok(AckType::Ack) if reply.flags.request_type() == Ok(RequestType::OpenQp) => None,
            Ok(AckType::NoQp) => Some("the peer has no QP resources available".to_string()),
            Ok(AckType::AckError) => Some("the peer replied with an error ack".to_string()),
            _ => return Ok(None),
        };
        if let Some(why) = why {
            self.opening.remove(&local_qpn);
            return Ok(Some(CmEvent::OpenRefused { local_qpn, why }));
        }

        let open = self.opening.remove(&local_qpn).expect("just borrowed");
        let remote_info = QpConnectionInfo {
            qp_num: reply.loc_qpn,
            psn: reply.loc_psn,
            rkey: reply.loc_rkey,
            addr: reply.loc_base_addr,
            gid: gid_from_ipv4(reply.loc_ip),
        };
        self.qps
            .insert(local_qpn, Qp::new(open.dest, open.local_info, remote_info));
        info!(
            "Local QP {} connected to remote QP {}",
            local_qpn, remote_info.qp_num
        );

        // the peer already counts the QP as open, so close it before refusing
        if open.want_qpn != 0 && remote_info.qp_num != open.want_qpn {
            let why = format!(
                "requested remote QP {} but peer gave QP {}",
                open.want_qpn, remote_info.qp_num
            );
            if let Err(e) = self.close_qp(local_qpn, open.every, open.tries_left.max(1)) {
                warn!(
                    "Failed to close unrequested remote QP {}: {e}",
                    remote_info.qp_num
                );
            }
            return Ok(Some(CmEvent::OpenRefused { local_qpn, why }));
        }

        Ok(Some(CmEvent::Opened {
            peer_ip: open.dest.ip(),
            local_qpn,
            remote_info,
        }))
    }

    // resend an OpenQp whose answer is overdue, and give up once the retries run out
    fn drive_opens(&mut self) -> Option<CmEvent> {
        let now = Instant::now();
        let due: Vec<u32> = self
            .opening
            .iter()
            .filter(|(_, open)| open.next_try <= now)
            .map(|(qpn, _)| *qpn)
            .collect();

        for local_qpn in due {
            let open = self.opening.get_mut(&local_qpn).expect("just listed");
            if open.tries_left == 0 {
                self.opening.remove(&local_qpn);
                return Some(CmEvent::OpenRefused {
                    local_qpn,
                    why: "no ack for OpenQp".to_string(),
                });
            }
            open.tries_left -= 1;
            open.next_try = now + open.every;
            warn!(
                "No ack for OpenQp on local QPN {local_qpn}, {} retries left",
                open.tries_left
            );
            let (msg, dest) = (open.msg, open.dest);
            if let Err(e) = self.socket.send_to(&msg.pack(), dest) {
                warn!("Resending OpenQp to {dest} failed: {e}");
            }
        }
        None
    }

    pub fn close_qp(
        &mut self,
        local_qpn: u32,
        request_timeout: Duration,
        max_retries: u8,
    ) -> Result<(), FeroceError> {
        info!("Requested to close local QPN {local_qpn}");

        let qp = self.qps.get_mut(&local_qpn).ok_or_else(|| {
            FeroceError::Protocol("requested to close QP, but it doesn't exist".into())
        })?;
        qp.begin_closing()?;

        let local_info = qp.local_info;
        let remote_info = qp.remote_info;
        let peer_addr = qp.peer_addr;

        let close_qp_msg = build_qp_message(
            QpFlags::new(RequestType::CloseQp, AckType::Null, false),
            &local_info,
            &remote_info,
            self.cm_port()?,
        );

        info!(
            "Sending closeQP to {}, local QPN={}, remote QPN={}",
            peer_addr, local_info.qp_num, remote_info.qp_num
        );

        let expect = Expect::new(RequestType::CloseQp, peer_addr.ip(), &local_info);
        let outcome = self.request(
            &close_qp_msg,
            peer_addr,
            &expect,
            request_timeout,
            max_retries,
        );

        // the caller destroys the QP either way, and a kept entry only NAKs the peer later
        self.qps.remove(&local_qpn);

        match outcome {
            Ok(_) => {}
            Err(FeroceError::PeerNoResources) => {
                info!(
                    "Peer reports no QP for local QPN={}; treating as already-closed",
                    local_qpn
                );
            }
            Err(e) => return Err(e),
        }

        info!("Closed remote QPN={}", remote_info.qp_num);

        Ok(())
    }

    // a message about a QP we do not have: its remote fields name us
    fn infos_from(msg: &QpMessage) -> (QpConnectionInfo, QpConnectionInfo) {
        let local_info = QpConnectionInfo {
            qp_num: msg.rem_qpn,
            psn: msg.rem_psn,
            rkey: msg.rem_rkey,
            addr: msg.rem_base_addr,
            gid: gid_from_ipv4(msg.rem_ip),
        };
        let remote_info = QpConnectionInfo {
            qp_num: msg.loc_qpn,
            psn: msg.loc_psn,
            rkey: msg.loc_rkey,
            addr: msg.loc_base_addr,
            gid: gid_from_ipv4(msg.loc_ip),
        };
        (local_info, remote_info)
    }
}

impl Drop for ConnectionManager {
    fn drop(&mut self) {
        if self.qps.is_empty() {
            return;
        }
        info!(
            "Dropping ConnectionManager with {} active QP(s); sending best-effort CloseQp",
            self.qps.len()
        );
        let port = self.socket.local_addr().map(|a| a.port()).unwrap_or(0);
        for (local_qpn, qp) in self.qps.iter() {
            let msg = build_qp_message(
                QpFlags::new(RequestType::CloseQp, AckType::Null, false),
                &qp.local_info,
                &qp.remote_info,
                port,
            );
            if let Err(e) = self.socket.send_to(&msg.pack(), qp.peer_addr) {
                debug!("Best-effort CloseQp for local QPN={local_qpn} failed: {e}");
            }
        }
    }
}

pub fn build_qp_message(
    qp_flags: QpFlags,
    local_info: &QpConnectionInfo,
    remote_info: &QpConnectionInfo,
    udp_port: u16,
) -> QpMessage {
    QpMessage {
        flags: qp_flags,
        loc_qpn: local_info.qp_num,
        loc_psn: local_info.psn,
        loc_rkey: local_info.rkey,
        loc_base_addr: local_info.addr,
        loc_ip: ipv4_from_gid(&local_info.gid),
        rem_qpn: remote_info.qp_num,
        rem_psn: remote_info.psn,
        rem_rkey: remote_info.rkey,
        rem_base_addr: remote_info.addr,
        rem_ip: ipv4_from_gid(&remote_info.gid),
        udp_port,
        ..Default::default()
    }
}

#[cfg(test)]
#[allow(clippy::cognitive_complexity)]
mod test {
    use super::*;
    use crate::protocol::*;
    use std::thread;
    use std::time::Duration;

    fn make_test_infos() -> (QpConnectionInfo, QpConnectionInfo) {
        let sender_info = QpConnectionInfo {
            qp_num: 256,
            psn: 0,
            rkey: 0xDEAD,
            addr: 0xDEADBEEF,
            gid: gid_from_ipv4(0x7F000001),
        };

        let receiver_info = QpConnectionInfo {
            qp_num: 42,
            psn: 1234,
            rkey: 0xABCD,
            addr: 0x1234ABCD,
            gid: gid_from_ipv4(0x7F000001),
        };

        (sender_info, receiver_info)
    }

    fn send_open_qp(cm_port: u16, qpn: u32, psn: u32) -> UdpSocket {
        let (sender_info, _) = make_test_infos();
        let sender_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let msg = QpMessage {
            flags: QpFlags::new(RequestType::OpenQp, AckType::Null, false),
            loc_qpn: qpn,
            loc_psn: psn,
            loc_rkey: sender_info.rkey,
            loc_base_addr: sender_info.addr,
            loc_ip: ipv4_from_gid(&sender_info.gid),
            udp_port: sender_socket.local_addr().unwrap().port(),
            ..Default::default()
        };
        sender_socket
            .send_to(&msg.pack(), format!("127.0.0.1:{}", cm_port))
            .unwrap();
        sender_socket
    }

    fn cm_pair_with_qps(n: u32) -> (ConnectionManager, ConnectionManager) {
        let mut a = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let mut b = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let a_addr = SocketAddr::new("127.0.0.1".parse().unwrap(), a.cm_port().unwrap());
        let b_addr = SocketAddr::new("127.0.0.1".parse().unwrap(), b.cm_port().unwrap());

        for i in 0..n {
            let (mut a_info, mut b_info) = make_test_infos();
            a_info.qp_num += i;
            b_info.qp_num += i;
            a.qps.insert(a_info.qp_num, Qp::new(b_addr, a_info, b_info));
            b.qps.insert(b_info.qp_num, Qp::new(a_addr, b_info, a_info));
        }
        (a, b)
    }

    fn close_request(cm: &ConnectionManager, local_qpn: u32) -> (QpMessage, SocketAddr) {
        let aqp = cm.qps.get(&local_qpn).expect("no such qp");
        let msg = build_qp_message(
            QpFlags::new(RequestType::CloseQp, AckType::Null, false),
            &aqp.local_info,
            &aqp.remote_info,
            cm.cm_port().unwrap(),
        );
        (msg, aqp.peer_addr)
    }

    fn validate_qp_connection_info(a: &QpConnectionInfo, b: &QpConnectionInfo) {
        assert_eq!(a.qp_num, b.qp_num);
        assert_eq!(a.psn, b.psn);
        assert_eq!(a.rkey, b.rkey);
        assert_eq!(a.addr, b.addr);
        assert_eq!(a.gid, b.gid);
    }

    #[test]
    fn drop_closes_qps() {
        let (sender_info, receiver_info) = make_test_infos();

        let peer_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        peer_socket
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        let peer_addr = peer_socket.local_addr().unwrap();

        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        cm.qps.insert(
            sender_info.qp_num,
            Qp::new(peer_addr, sender_info, receiver_info),
        );

        drop(cm);

        let mut buf = [0u8; QP_MESSAGE_SIZE];
        let (n, _src) = peer_socket
            .recv_from(&mut buf)
            .expect("peer should receive CloseQp on drop");
        assert_eq!(n, QP_MESSAGE_SIZE);

        let msg = QpMessage::unpack(&buf).unwrap();
        assert_eq!(msg.flags.request_type(), Ok(RequestType::CloseQp));
        assert_eq!(msg.loc_qpn, sender_info.qp_num);
        assert_eq!(msg.rem_qpn, receiver_info.qp_num);
    }

    #[test]
    fn peer_has_no_qp() {
        let (sender_info, receiver_info) = make_test_infos();

        let peer_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer_addr = peer_socket.local_addr().unwrap();

        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        cm.qps.insert(
            sender_info.qp_num,
            Qp::new(peer_addr, sender_info, receiver_info),
        );

        // peer: respond to the first incoming CloseQp with a NoQp code
        let peer_handle = thread::spawn(move || {
            let mut buf = [0u8; QP_MESSAGE_SIZE];
            let (_n, src) = peer_socket.recv_from(&mut buf).unwrap();
            let req = QpMessage::unpack(&buf).unwrap();
            let reply = QpMessage {
                flags: QpFlags::new(RequestType::CloseQp, AckType::NoQp, true),
                rem_qpn: req.loc_qpn,
                rem_ip: req.loc_ip,
                ..Default::default()
            };
            peer_socket.send_to(&reply.pack(), src).unwrap();
        });

        let res = cm.close_qp(sender_info.qp_num, Duration::from_millis(500), 1);
        peer_handle.join().unwrap();

        assert!(
            res.is_ok(),
            "close_qp should succeed when peer reports NoQp; got {:?}",
            res
        );
        assert!(
            cm.qps.is_empty(),
            "local entry should be removed after a successful close"
        );
    }

    // process_next hands back the socket on a read timeout, so a test loops
    fn next_event(cm: &mut ConnectionManager) -> CmEvent {
        loop {
            match cm.process_next() {
                Ok(event) => return event,
                Err(FeroceError::Timeout) => continue,
                Err(e) => panic!("{e}"),
            }
        }
    }

    #[test]
    fn connect_timeout() {
        let (sender_info, _) = make_test_infos();

        let probe = UdpSocket::bind("127.0.0.1:0").unwrap();
        let dead_port = probe.local_addr().unwrap().port();
        drop(probe);

        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let dead_addr = SocketAddr::new("127.0.0.1".parse().unwrap(), dead_port);

        cm.request_open(dead_addr, &sender_info, 0, Duration::from_millis(50), 1)
            .unwrap();
        let event = next_event(&mut cm);

        assert!(
            matches!(event, CmEvent::OpenRefused { .. }),
            "expected the open to be refused, got {:?}",
            event
        );
        assert!(
            cm.qps.is_empty(),
            "no QP should be registered after a failed connect, found {} entries",
            cm.qps.len()
        );
    }

    #[test]
    fn wrong_qpn_given() {
        let (sender_info, mut peer_info) = make_test_infos();
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer_addr = peer.local_addr().unwrap();

        // peer ignores the requested QPN, then must receive a CloseQp for the one it gave
        let peer_handle = thread::spawn(move || {
            let mut buf = [0u8; 1024];
            peer_info.qp_num = 1031;
            for (req, rem_qpn) in [(RequestType::OpenQp, 256), (RequestType::CloseQp, 1031)] {
                let (_, from) = peer.recv_from(&mut buf).unwrap();
                let msg = QpMessage::unpack(&buf).unwrap();
                assert_eq!(msg.flags.request_type(), Ok(req));
                assert_eq!(msg.rem_qpn, rem_qpn);
                let ack = build_qp_message(
                    QpFlags::new(req, AckType::Ack, true),
                    &peer_info,
                    &sender_info,
                    peer_addr.port(),
                );
                peer.send_to(&ack.pack(), from).unwrap();
            }
        });

        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        cm.set_read_timeout(Duration::from_millis(50)).unwrap();
        cm.request_open(peer_addr, &sender_info, 256, Duration::from_millis(500), 2)
            .unwrap();
        let event = next_event(&mut cm);
        peer_handle.join().unwrap();

        assert!(
            matches!(event, CmEvent::OpenRefused { .. }),
            "got {:?}",
            event
        );
        assert!(cm.qps.is_empty());
    }

    #[test]
    fn passive_handshake() {
        let (sender_info, receiver_info) = make_test_infos();

        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let cm_port = cm.cm_port().unwrap();

        // receiver thread
        let cm_handle = thread::spawn(move || {
            let event = cm.process_next().unwrap();

            match event {
                CmEvent::NewConnection {
                    peer_ip,
                    remote_qpn,
                    remote_info: _,
                } => {
                    // simulate open new QP

                    cm.set_local_info(peer_ip, remote_qpn, &receiver_info)
                        .unwrap();
                }
                _ => {
                    panic!("unexpected request");
                }
            }

            cm
        });

        thread::sleep(Duration::from_millis(50));
        let sender_socket = send_open_qp(cm_port, sender_info.qp_num, sender_info.psn);

        let mut buf = [0u8; QP_MESSAGE_SIZE];
        let (_msg_size, _src_addr) = sender_socket.recv_from(&mut buf).unwrap();

        let qp_msg = QpMessage::unpack(&buf).unwrap();

        let cm = cm_handle.join().unwrap();

        // the sender should have received an ACK
        assert_eq!(qp_msg.flags.request_type().unwrap(), RequestType::OpenQp);
        assert_eq!(qp_msg.flags.ack_type().unwrap(), AckType::Ack);
        assert!(qp_msg.flags.ack_valid());

        assert_eq!(qp_msg.loc_qpn, receiver_info.qp_num);
        assert_eq!(qp_msg.loc_psn, receiver_info.psn);
        assert_eq!(qp_msg.loc_rkey, receiver_info.rkey);
        assert_eq!(qp_msg.loc_base_addr, receiver_info.addr);
        assert_eq!(qp_msg.loc_ip, ipv4_from_gid(&receiver_info.gid));

        assert_eq!(qp_msg.rem_qpn, sender_info.qp_num);
        assert_eq!(qp_msg.rem_psn, sender_info.psn);
        assert_eq!(qp_msg.rem_rkey, sender_info.rkey);
        assert_eq!(qp_msg.rem_base_addr, sender_info.addr);
        assert_eq!(qp_msg.rem_ip, ipv4_from_gid(&sender_info.gid));

        let qp = cm
            .qps
            .get(&receiver_info.qp_num)
            .expect("QP should be open");
        assert!(!qp.closing);
        validate_qp_connection_info(&qp.local_info, &receiver_info);
        validate_qp_connection_info(&qp.remote_info, &sender_info);
    }

    #[test]
    fn no_pending_request() {
        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();

        let (sender_info, receiver_info) = make_test_infos();

        let res = cm.set_local_info(
            "127.0.0.1".parse().unwrap(),
            sender_info.qp_num,
            &receiver_info,
        );
        assert!(res.is_err());
    }

    #[test]
    fn malformed_skipped() {
        // malformed_packet_is_discarded and the next one is processed
        let (sender_info, _) = make_test_infos();

        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let cm_port = cm.cm_port().unwrap();

        let cm_handle = thread::spawn(move || cm.process_next().unwrap());

        thread::sleep(Duration::from_millis(50));

        // garbage packet
        let noise_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let garbage = [0xAAu8; QP_MESSAGE_SIZE + 7];
        noise_socket
            .send_to(&garbage, format!("127.0.0.1:{}", cm_port))
            .unwrap();

        //OpenQP from a different sender socket
        thread::sleep(Duration::from_millis(20));
        let _sender = send_open_qp(cm_port, sender_info.qp_num, sender_info.psn);

        let event = cm_handle.join().unwrap();
        match event {
            CmEvent::NewConnection {
                peer_ip,
                remote_qpn,
                remote_info,
            } => {
                assert_eq!(peer_ip.to_string(), "127.0.0.1");
                assert_eq!(remote_qpn, sender_info.qp_num);
                validate_qp_connection_info(&remote_info, &sender_info);
            }
            _ => panic!("expected NewConnection after discarding garbage packet"),
        }
    }

    #[test]
    fn close_unknown_qp() {
        let (sender_info, receiver_info) = make_test_infos();

        // create cm with connected QPs
        let (sender_cm, mut receiver_cm) = cm_pair_with_qps(1);

        let sender_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let mut close_qp_msg = build_qp_message(
            QpFlags::new(RequestType::CloseQp, AckType::Null, false),
            &sender_info,
            &receiver_info,
            sender_cm.cm_port().unwrap(),
        );
        close_qp_msg.rem_qpn = 0x1;

        let res = receiver_cm
            .handle_close_qp(&close_qp_msg, sender_socket.local_addr().unwrap())
            .expect("failed to handle close qp");
        assert!(res.is_none());
    }

    #[test]
    fn close_wrong_remote() {
        let (sender_info, receiver_info) = make_test_infos();

        let (_sender_cm, mut receiver_cm) = cm_pair_with_qps(1);

        let sender_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        sender_socket
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();

        // reply comes back to udp_port, so point it at our own socket
        let mut close_qp_msg = build_qp_message(
            QpFlags::new(RequestType::CloseQp, AckType::Null, false),
            &sender_info,
            &receiver_info,
            sender_socket.local_addr().unwrap().port(),
        );
        close_qp_msg.loc_qpn = 0x999;

        let res = receiver_cm
            .handle_close_qp(&close_qp_msg, sender_socket.local_addr().unwrap())
            .expect("failed to handle close qp");
        assert!(res.is_none(), "a mismatched close must not raise an event");
        assert!(
            receiver_cm.qps.contains_key(&receiver_info.qp_num),
            "the live QP must survive a mismatched close"
        );

        let mut buf = [0u8; QP_MESSAGE_SIZE];
        sender_socket.recv_from(&mut buf).expect("expected a NAK");
        let reply = QpMessage::unpack(&buf).unwrap();
        assert_eq!(reply.flags.request_type(), Ok(RequestType::CloseQp));
        assert_eq!(reply.flags.ack_type(), Ok(AckType::NAck));
        assert!(reply.flags.ack_valid());
    }

    #[test]
    fn handshake() {
        let (sender_info, receiver_info) = make_test_infos();

        let mut receiver_cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let receiver_cm_port = receiver_cm.cm_port().unwrap();
        let mut sender_cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();

        // receiver thread
        let receiver_cm_handle = thread::spawn(move || {
            let event = receiver_cm.process_next().unwrap();

            match event {
                CmEvent::NewConnection {
                    peer_ip,
                    remote_qpn,
                    remote_info: _,
                } => {
                    // simulate open new QP

                    receiver_cm
                        .set_local_info(peer_ip, remote_qpn, &receiver_info)
                        .unwrap();
                }
                _ => {
                    panic!("unexpected request");
                }
            }

            receiver_cm
        });

        thread::sleep(Duration::from_millis(50));

        // sender thread
        let sender_cm_handle = thread::spawn(move || {
            sender_cm
                .request_open(
                    SocketAddr::new("127.0.0.1".parse().unwrap(), receiver_cm_port),
                    &sender_info,
                    0,
                    Duration::from_millis(500),
                    2,
                )
                .unwrap();
            let event = next_event(&mut sender_cm);
            assert!(matches!(event, CmEvent::Opened { .. }), "got {event:?}");

            sender_cm
        });

        let sender_cm = sender_cm_handle.join().unwrap();
        let receiver_cm = receiver_cm_handle.join().unwrap();

        // get QP from receiver
        let receiver_qp_state = receiver_cm.qps.get(&receiver_info.qp_num);
        assert!(receiver_qp_state.is_some());

        // get QP from sender
        let sender_qp_state = sender_cm.qps.get(&sender_info.qp_num);
        assert!(sender_qp_state.is_some());

        if let (Some(recv_qp), Some(send_qp)) = (receiver_qp_state, sender_qp_state) {
            assert!(!recv_qp.closing);
            assert!(!send_qp.closing);
            assert_eq!(recv_qp.local_info, send_qp.remote_info);
            assert_eq!(send_qp.local_info, recv_qp.remote_info);
        } else {
            panic!("Expected QPs to be connected!")
        }
    }

    #[test]
    fn duplicate_close() {
        let (sender_info, receiver_info) = make_test_infos();

        // create cm with connected QPs
        let (sender_cm, mut receiver_cm) = cm_pair_with_qps(1);

        let sender_socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        // simulate a close QP message
        let close_qp_msg = build_qp_message(
            QpFlags::new(RequestType::CloseQp, AckType::Null, false),
            &sender_info,
            &receiver_info,
            sender_cm.cm_port().unwrap(),
        );

        sender_socket
            .send_to(
                &close_qp_msg.pack(),
                format!("127.0.0.1:{}", receiver_cm.cm_port().unwrap()),
            )
            .unwrap();

        let res = receiver_cm
            .handle_close_qp(&close_qp_msg, sender_socket.local_addr().unwrap())
            .expect("failed to handle first request");
        assert!(matches!(res, Some(CmEvent::CloseQp { .. })));

        // test handling of the second quest, should return none
        let res_second = receiver_cm
            .handle_close_qp(&close_qp_msg, sender_socket.local_addr().unwrap())
            .expect("failed to handle first request");
        assert!(res_second.is_none());
    }

    #[test]
    fn sibling_close() {
        let (mut cm, peer) = cm_pair_with_qps(2);
        cm.set_read_timeout(Duration::from_millis(50)).unwrap();

        // the peer asks for the second pair, then goes silent: no ack for the first
        let (msg, dest) = close_request(&peer, 43);
        peer.socket.send_to(&msg.pack(), dest).unwrap();
        thread::sleep(Duration::from_millis(20));

        let started = Instant::now();
        let res = cm.close_qp(256, Duration::from_millis(150), 1);
        assert!(
            matches!(res, Err(FeroceError::Timeout)),
            "a silent peer must time out, got {res:?}"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(150),
            "the sibling's request was charged as a lost ack: gave up after {:?}",
            started.elapsed()
        );

        match cm.try_process_next().unwrap() {
            Some(CmEvent::CloseQp { local_qpn, .. }) => assert_eq!(local_qpn, 257),
            other => panic!("the sibling's request was lost: {}", other.is_none()),
        }
    }

    // one side of a teardown: answer the peer while closing our own, as a session does
    fn teardown(mut cm: ConnectionManager, mut mine: Vec<u32>) -> (usize, Vec<FeroceError>) {
        let mut errors = Vec::new();
        cm.set_read_timeout(Duration::from_millis(20)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);

        while Instant::now() < deadline {
            while let Ok(Some(CmEvent::CloseQp { local_qpn, .. })) = cm.try_process_next() {
                let _ = cm.ack_close_qp(local_qpn);
            }
            match mine.pop() {
                Some(qpn) if cm.qps.contains_key(&qpn) => {
                    if let Err(e) = cm.close_qp(qpn, Duration::from_millis(200), 2) {
                        errors.push(e);
                    }
                }
                Some(_) => {}
                None if cm.qps.is_empty() => break,
                None => {}
            }
        }
        (cm.qps.len(), errors)
    }

    #[test]
    fn crossfire() {
        for n in [1u32, 2, 4, 8] {
            for stagger in [0u64, 7, 31] {
                let (a, b) = cm_pair_with_qps(n);
                // opposite orders, so each side's first close is the other's last pair
                let (a_qps, b_qps) = (
                    (0..n).map(|i| 256 + i).collect::<Vec<_>>(),
                    (0..n).map(|i| 42 + i).rev().collect::<Vec<_>>(),
                );

                let peer = thread::spawn(move || {
                    thread::sleep(Duration::from_millis(stagger));
                    teardown(b, b_qps)
                });
                let (a_left, a_err) = teardown(a, a_qps);
                let (b_left, b_err) = peer.join().unwrap();

                let shape = format!("{n} pairs, {stagger}ms stagger");
                assert_eq!(a_left, 0, "{shape}: A holds {a_left}, errors {a_err:?}");
                assert_eq!(b_left, 0, "{shape}: B holds {b_left}, errors {b_err:?}");
                for e in a_err.iter().chain(b_err.iter()) {
                    assert!(
                        matches!(e, FeroceError::Timeout),
                        "{shape}: a close failed with more than a missing ack: {e:?}"
                    );
                }
            }
        }
    }

    // the kernel refusing a send is a lost datagram, not a reason to abandon a teardown
    #[test]
    fn refused_send() {
        let (sender_info, receiver_info) = make_test_infos();
        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        // a broadcast address with no SO_BROADCAST: every send is refused
        cm.qps.insert(
            sender_info.qp_num,
            Qp::new(
                "255.255.255.255:9999".parse().unwrap(),
                sender_info,
                receiver_info,
            ),
        );

        let res = cm.close_qp(sender_info.qp_num, Duration::from_millis(50), 2);
        assert!(
            matches!(res, Err(FeroceError::Timeout)),
            "a refused send must read as a missing ack, got {res:?}"
        );
        assert!(cm.qps.is_empty(), "the entry outlived the close");
    }

    // a peer must not be able to grow the set-aside queue without bound
    #[test]
    fn queue_cap() {
        let (mut cm, peer) = cm_pair_with_qps(2);
        // requests for a QP we do not have: never answered, only set aside
        let (mut msg, dest) = close_request(&peer, 43);
        msg.rem_qpn = 0xBAD;

        let flood = thread::spawn(move || {
            for _ in 0..(MAX_QUEUED * 2) {
                if peer.socket.send_to(&msg.pack(), dest).is_err() {
                    break;
                }
            }
        });

        let _ = cm.close_qp(256, Duration::from_millis(300), 2);
        flood.join().unwrap();
        assert!(
            cm.queued.len() <= MAX_QUEUED,
            "the queue grew to {}",
            cm.queued.len()
        );
    }

    // a reply read as a request would tear down a live QP
    #[test]
    fn stale_ack() {
        let (mut cm, peer) = cm_pair_with_qps(1);
        cm.set_read_timeout(Duration::from_millis(100)).unwrap();

        let (mut msg, dest) = close_request(&peer, 42);
        msg.flags = QpFlags::new(RequestType::CloseQp, AckType::Ack, true);
        peer.socket.send_to(&msg.pack(), dest).unwrap();

        assert!(
            cm.try_process_next().unwrap().is_none(),
            "a reply raised an event"
        );
        assert!(cm.qps.contains_key(&256), "a stale ack closed a live QP");
    }

    // only the peer that owns a QP may ask for it to be closed
    #[test]
    fn foreign_close() {
        let (mut cm, peer) = cm_pair_with_qps(1);
        cm.set_read_timeout(Duration::from_millis(100)).unwrap();

        let (mut msg, dest) = close_request(&peer, 42);
        let impostor = UdpSocket::bind("127.0.0.2:0").unwrap();
        impostor
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        // the reply goes to the port the message carries
        msg.udp_port = impostor.local_addr().unwrap().port();
        impostor.send_to(&msg.pack(), dest).unwrap();

        assert!(
            cm.try_process_next().unwrap().is_none(),
            "a stranger raised an event"
        );
        assert!(cm.qps.contains_key(&256), "a stranger closed our QP");

        let mut buf = [0u8; QP_MESSAGE_SIZE];
        impostor.recv_from(&mut buf).expect("expected a NAK");
        let reply = QpMessage::unpack(&buf).unwrap();
        assert_eq!(reply.flags.ack_type(), Ok(AckType::NAck));
    }

    // a garbage datagram arriving mid-wait must not fail the close
    #[test]
    fn close_handshake() {
        let (sender_info, _) = make_test_infos();

        // create cm with connected QPs
        let (mut sender_cm, mut receiver_cm) = cm_pair_with_qps(1);

        // Test close QP
        let receiver_close_qp_handle = thread::spawn(move || {
            let close_qp_ev = receiver_cm
                .process_next()
                .expect("receiver cm failed to get next event");

            match close_qp_ev {
                CmEvent::CloseQp {
                    peer_ip: _,
                    local_qpn,
                    remote_qpn: _,
                } => {
                    receiver_cm
                        .ack_close_qp(local_qpn)
                        .expect("failed to send ack close qp");

                    assert!(!receiver_cm.qps.contains_key(&local_qpn));
                }
                _ => {
                    panic!("Invalid request");
                }
            }
        });

        sender_cm
            .close_qp(sender_info.qp_num, Duration::from_millis(500), 2)
            .expect("failed to send close QP message");

        assert!(!sender_cm.qps.contains_key(&sender_info.qp_num));

        receiver_close_qp_handle.join().unwrap();
    }
    #[test]
    fn duplicate_open() {
        let (_, receiver_info) = make_test_infos();
        let mut cm = ConnectionManager::new("127.0.0.1".parse().unwrap(), 0).unwrap();
        let cm_port = cm.cm_port().unwrap();

        let cm_handle = thread::spawn(move || {
            let CmEvent::NewConnection {
                peer_ip,
                remote_qpn,
                ..
            } = cm.process_next().unwrap()
            else {
                panic!("expected a new connection")
            };
            cm.set_local_info(peer_ip, remote_qpn, &receiver_info)
                .unwrap();

            // the duplicate inside the window never reaches the application
            cm.set_read_timeout(Duration::from_millis(200)).unwrap();
            assert!(cm.try_process_next().unwrap().is_none());

            // a different remote QPN is still a real connection
            cm.set_read_timeout(Duration::from_secs(2)).unwrap();
            cm.process_next().unwrap()
        });

        thread::sleep(Duration::from_millis(50));

        let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        sender
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let sender_port = sender.local_addr().unwrap().port();
        let to = format!("127.0.0.1:{cm_port}");
        let mut buf = [0u8; QP_MESSAGE_SIZE];

        let open = |qpn: u32| QpMessage {
            flags: QpFlags::new(RequestType::OpenQp, AckType::Null, false),
            loc_qpn: qpn,
            loc_psn: 1234,
            loc_rkey: 0xDEAD,
            loc_base_addr: 0xDEADBEEF,
            loc_ip: 0x7F000001,
            udp_port: sender_port,
            ..Default::default()
        };

        sender.send_to(&open(42).pack(), &to).unwrap();
        sender.recv_from(&mut buf).unwrap();
        let first = QpMessage::unpack(&buf).unwrap();
        assert_eq!(first.flags.ack_type().unwrap(), AckType::Ack);

        sender.send_to(&open(42).pack(), &to).unwrap();
        assert!(
            sender.recv_from(&mut buf).is_err(),
            "a duplicate inside REACK_INTERVAL must be silent"
        );

        thread::sleep(REACK_INTERVAL + Duration::from_millis(50));
        sender.send_to(&open(42).pack(), &to).unwrap();
        sender.recv_from(&mut buf).unwrap();
        assert_eq!(
            QpMessage::unpack(&buf).unwrap(),
            first,
            "a duplicate past the window is re-acked identically"
        );

        sender.send_to(&open(99).pack(), &to).unwrap();
        let CmEvent::NewConnection { remote_qpn, .. } = cm_handle.join().unwrap() else {
            panic!("expected a new connection")
        };
        assert_eq!(remote_qpn, 99);
    }
}

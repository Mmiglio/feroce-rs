use std::path::Path;
use std::sync::Arc;
use std::thread::sleep;
use std::time::Duration;

use feroce::rdma;
use feroce::rdma::buffer_pool::{BufferAllocator, CpuAllocator};
use feroce::{BufferHandle, BufferPool, CompletionChannel, ConnectedRdmaEndpoint, QueuePair};
use log::{debug, error};

use feroce_runtime::StreamMetrics;

use crate::{CmOpts, LogBuffer, RdmaOpts, SenderOpts, common::run_session};

pub fn run(
    cm_opts: &CmOpts,
    rdma_opts: &RdmaOpts,
    send_opts: &SenderOpts,
    stats_out: Option<&Path>,
    log_buffer: LogBuffer,
) -> Result<(), Box<dyn std::error::Error>> {
    // spawn poller closure
    let spawn_poller = |rdma_endpoint: ConnectedRdmaEndpoint<CpuAllocator>,
                        _stream_id: u32,
                        metrics: StreamMetrics| {
        std::thread::spawn({
            let num_msgs = send_opts.num_msgs;
            let qp = Arc::clone(&rdma_endpoint.qp);
            move || {
                if let Err(e) = poller_thread(
                    qp,
                    rdma_endpoint.buffer_pool,
                    rdma_endpoint.comp_channel,
                    metrics,
                    num_msgs,
                ) {
                    error!("poller thread error: {}", e);
                }
            }
        })
    };

    run_session(
        cm_opts,
        rdma_opts,
        CpuAllocator,
        spawn_poller,
        stats_out,
        log_buffer,
    )
}

// the sge lists come back with the WRs because each WR points into its own
type SendWrs = (Vec<Vec<rdma::ibv_sge>>, Vec<rdma::ibv_send_wr>);

fn build_send_wrs<A: BufferAllocator>(buffer_pool: &BufferPool<A>) -> SendWrs {
    let mut sge_list = Vec::<Vec<rdma::ibv_sge>>::new();
    let mut send_wr_list = Vec::<rdma::ibv_send_wr>::new();

    for idx in 0..buffer_pool.num_buf() {
        let buf_handle = buffer_pool.get_handle(idx);
        sge_list.push(vec![rdma::ibv_sge {
            addr: buf_handle.addr as u64,
            length: buf_handle.len as u32,
            lkey: buf_handle.lkey,
        }]);
        send_wr_list.push(QueuePair::build_send_wr(
            idx as u64,
            &mut sge_list[idx],
            rdma::qp::SendOp::Send,
            true,
        ));
    }

    (sge_list, send_wr_list)
}

// fill every buffer once and post it, so the wire is busy before the first completion
fn post_initial_sends<A: BufferAllocator>(
    qp: &QueuePair,
    buffer_pool: &BufferPool<A>,
    sge_list: &mut [Vec<rdma::ibv_sge>],
    send_wr_list: &mut [rdma::ibv_send_wr],
    num_msgs: u64,
) -> Result<(Vec<usize>, u64), Box<dyn std::error::Error>> {
    let mut free_bufs: Vec<usize> = (0..buffer_pool.num_buf()).collect();
    let mut send_posted = 0_u64;

    while !free_bufs.is_empty() && send_posted < num_msgs {
        let idx = free_bufs.pop().expect("checked not empty");
        let mut buf_handle = buffer_pool.get_handle(idx);
        fill_buffer(send_posted, &mut buf_handle);
        send_wr_list[idx] = QueuePair::build_send_wr(
            idx as u64,
            &mut sge_list[idx],
            rdma::qp::SendOp::SendWithImm(send_posted as u32),
            true,
        );
        qp.post_send(&mut send_wr_list[idx])?;
        send_posted += 1;
    }

    Ok((free_bufs, send_posted))
}

fn poller_thread<A: BufferAllocator>(
    qp: Arc<QueuePair>,
    buffer_pool: BufferPool<A>,
    channel: Arc<CompletionChannel>,
    metrics: StreamMetrics,
    num_msgs: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    // the passive receiver needs time to post its first WRs
    sleep(Duration::from_secs(1));

    // metrics
    let mut total_bytes;
    let mut total_msgs;

    let mut send_completed = 0_u64;

    let (mut sge_list, mut send_wr_list) = build_send_wrs(&buffer_pool);

    // create all work completions
    let mut wc_list = vec![rdma::ibv_wc::default(); buffer_pool.num_buf()];

    let (mut free_bufs, mut send_posted) = post_initial_sends(
        &qp,
        &buffer_pool,
        &mut sge_list,
        &mut send_wr_list,
        num_msgs,
    )?;

    // request notification from completion channel for every event
    qp.send_cq().req_notify_cq(false)?;

    let mut poller_done = false;
    while !poller_done {
        // wait for completion event, blocking with timeout of 10 ms
        let cq_event = channel.try_get_cq_event(10)?;

        // rearm the notification
        if cq_event.is_some() {
            qp.send_cq().req_notify_cq(false)?;
        }

        // poll the CQ (we do it regardless the presence of an event, to avoid race conditions)
        let num_wce = qp.send_cq().poll(&mut wc_list)?;

        // process work completion, if any
        total_bytes = 0;
        total_msgs = 0;
        for (ce_idx, wce) in wc_list.iter().enumerate().take(num_wce) {
            if wce.status != rdma::ibv_wc_status::IBV_WC_SUCCESS {
                if wce.status == rdma::ibv_wc_status::IBV_WC_WR_FLUSH_ERR {
                    debug!("Got IBV_WC_WR_FLUSH_ERR, QP is most likely being closed");
                } else {
                    error!("WC index {} error status: {}", ce_idx, wce.status as i32)
                }
                poller_done = true;
                break;
            }

            send_completed += 1;
            total_bytes += sge_list[wce.wr_id as usize][0].length as u64;
            total_msgs += 1;

            free_bufs.push(wce.wr_id as usize);

            if send_completed == num_msgs {
                // we sent all posted messages and the worker is done
                poller_done = true;
                break;
            }
        }

        metrics.messages.add(total_msgs);
        metrics.bytes.add(total_bytes);

        // Repost the free buffers and check if the worker is still connected.
        while !free_bufs.is_empty() && send_posted < num_msgs {
            let idx = free_bufs.pop().unwrap();
            let mut buf_handle = buffer_pool.get_handle(idx);
            fill_buffer(send_posted, &mut buf_handle);
            send_wr_list[idx] = QueuePair::build_send_wr(
                idx as u64,
                &mut sge_list[idx],
                rdma::qp::SendOp::SendWithImm(send_posted as u32),
                true,
            );
            qp.post_send(&mut send_wr_list[idx])?;
            send_posted += 1;
        }
    }

    Ok(())
}

fn fill_buffer(counter: u64, buf_handle: &mut BufferHandle) {
    let slice = unsafe { std::slice::from_raw_parts_mut(buf_handle.addr, buf_handle.len) };
    slice[0..8].copy_from_slice(&counter.to_be_bytes());
}

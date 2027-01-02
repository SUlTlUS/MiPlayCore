//! Live zero-GC MiPlay streaming engine running on dedicated OS threads.
//! Handles reverse RTSP handshake (legacy LX06 AAC and HyperOS 2.0 V2/LPCM),
//! UDP timer sync (`ClockSync`), 1-second late-join history (`AudioHistoryBuffer`),
//! MPEG-TS muxing, and interleaved RTP/TCP framing.

use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::audio_formats::{AudioCodecPreference, AudioEncodeType};
use crate::clock_sync::{ClockSync, TimerResponseLayout, TimerSample, WfdMediaClock, WfdTimerPacket};
use crate::control::{MiPlayControlClient, SafetyHandshakeResult};
use crate::history::{AudioHistoryBuffer, HistoryPacket};
use crate::mpeg_ts::{
    build_wfd_lpcm_payload, build_xiaomi_v2_lpcm_payload, normalize_adts_frame,
    should_include_program_tables, MpegTsAudioMuxer, RtpTcpPacketizer, AAC_ELD_STREAM_TYPE,
    AUDIO_STREAM_ID, DEFAULT_SSRC, WFD_LPCM_FRAME_BYTES,
};
use crate::rtsp::{RtspMessage, RtspPhase, WfdSourceRtspSession};
use crate::safety::{AudioAccessUnitCipher, AES_BLOCK_LEN};

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EngineState {
    Idle = 0,
    Listening = 1,
    Handshaking = 2,
    Streaming = 3,
    Stopped = 4,
    Error = 5,
}

#[repr(C)]
#[derive(Debug, Clone, Copy, Default)]
pub struct MiPlayEngineStats {
    pub state: u32,
    pub negotiated_encode_type: u32,
    pub negotiated_sample_rate: u32,
    pub negotiated_use_v2: u32,
    pub control_port: u16,
    pub timer_port: u16,
    pub reserved: u32,
    pub access_units: u64,
    pub rtp_frames: u64,
    pub wire_bytes: u64,
    pub history_count: u64,
    pub best_rtt_us: i64,
    pub drift_ppm: f64,
    pub receiver_latency_ms: u32,
    pub receiver_bitrate_bps: u32,
    pub receiver_rtp_packets: u64,
    pub video_latency_reports: u64,
    pub media_encrypted: u32,
    pub recommended_buffer_ms: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) struct SyncLpcmMeta {
    pub(crate) attach_token: u64,
    pub(crate) media_gen: u64,
    pub(crate) source_epoch: u64,
    pub(crate) commit_seq: u64,
    pub(crate) is_private: bool,
    pub(crate) first_sample: u64,
    pub(crate) sample_count: u32,
    pub(crate) source_rate: u32,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct SyncLpcmContext {
    attach_token: u64,
    media_gen: u64,
    source_epoch: u64,
    commit_seq: u64,
    is_private: bool,
    source_rate: u32,
    expected_next_sample: u64,
    anchor_pts_us: u64,
    anchor_sample_offset: u64,
}

struct LpcmPendingBuffer {
    bytes: Vec<u8>,
    /// Present when buffering synchronized group LPCM frames; `None` in legacy/0 ms pass-through.
    sync_ctx: Option<SyncLpcmContext>,
}

impl LpcmPendingBuffer {
    fn with_capacity(cap: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(cap),
            sync_ctx: None,
        }
    }

    fn clear(&mut self) {
        self.bytes.clear();
        self.sync_ctx = None;
    }

    /// Legacy / 0 ms direct pass-through append: preserves exact `c5e3bd6` byte merging even
    /// when consecutive calls pass repeated `pts_us` (e.g. `0`). Clears any stale synced tail.
    fn push_legacy_bytes(&mut self, pcm16_le: &[u8]) {
        if self.sync_ctx.is_some() {
            self.clear();
        }
        self.bytes.extend_from_slice(pcm16_le);
    }

    /// Synchronized LPCM append: binds pending tail to `(attach_token, media_gen, source_epoch,
    /// commit_seq, is_private, source_rate, expected_next_sample)`. Any cross-generation,
    /// cross-epoch, cross-reanchor, public/private switch, or >=1-sample gap immediately drops
    /// the stale pre-gap tail and re-anchors cleanly at `pts_us`.
    fn push_synced_frame(&mut self, pcm16_le: &[u8], pts_us: u64, meta: SyncLpcmMeta) {
        let next_expected = meta.first_sample.saturating_add(meta.sample_count as u64);
        let contiguous = !self.bytes.is_empty()
            && matches!(
                self.sync_ctx,
                Some(ctx)
                    if ctx.attach_token == meta.attach_token
                        && ctx.media_gen == meta.media_gen
                        && ctx.source_epoch == meta.source_epoch
                        && ctx.commit_seq == meta.commit_seq
                        && ctx.is_private == meta.is_private
                        && ctx.source_rate == meta.source_rate
                        && ctx.expected_next_sample == meta.first_sample
            );
        if contiguous {
            if let Some(ctx) = self.sync_ctx.as_mut() {
                ctx.expected_next_sample = next_expected;
            }
        } else {
            self.bytes.clear();
            self.sync_ctx = Some(SyncLpcmContext {
                attach_token: meta.attach_token,
                media_gen: meta.media_gen,
                source_epoch: meta.source_epoch,
                commit_seq: meta.commit_seq,
                is_private: meta.is_private,
                source_rate: meta.source_rate.max(1),
                expected_next_sample: next_expected,
                anchor_pts_us: pts_us,
                anchor_sample_offset: 0,
            });
        }
        self.bytes.extend_from_slice(pcm16_le);
    }

    fn take_synced_chunk(&mut self, take_bytes: usize) -> (Vec<u8>, u64) {
        let chunk = self.bytes.drain(..take_bytes).collect::<Vec<u8>>();
        let chunk_samples = (take_bytes / 4) as u64;
        let chunk_pts_us = if let Some(ctx) = self.sync_ctx.as_mut() {
            let rate = ctx.source_rate.max(1) as u128;
            let delta_us =
                ((ctx.anchor_sample_offset as u128).saturating_mul(1_000_000u128) / rate) as u64;
            let pts = ctx.anchor_pts_us.saturating_add(delta_us);
            ctx.anchor_sample_offset = ctx.anchor_sample_offset.saturating_add(chunk_samples);
            pts
        } else {
            0
        };
        if self.bytes.is_empty() {
            self.sync_ctx = None;
        }
        (chunk, chunk_pts_us)
    }
}

/// Consistent atomic snapshot of the engine's RTSP `TIME_OFFSET` & pause/resume versioning.
/// Published under a single leaf mutex so callers never observe torn ACK transitions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TimeOffsetSnapshot {
    pub(crate) committed_time_offset_us: u64,
    pub(crate) commit_seq: u64,
    pub(crate) pending: bool,
    pub(crate) play_pending: bool,
    pub(crate) unverified: bool,
    pub(crate) play_rejected: bool,
    pub(crate) play_ack_seq: u64,
    pub(crate) pause_resume_epoch: u64,
    pub(crate) resume_seq: u64,
}

struct SharedState {
    stop: AtomicBool,
    state: AtomicU8,
    encode_type: AtomicU32,
    sample_rate: AtomicU32,
    use_v2: AtomicU32,
    access_units: AtomicU64,
    rtp_frames: AtomicU64,
    wire_bytes: AtomicU64,
    history_count: AtomicU64,
    timer_layout: AtomicU32,
    stream: Mutex<Option<TcpStream>>,
    /// Serializes RTSP prepare -> wire write -> mark/rollback across `update_time_offset_us` and `resume`.
    rtsp_tx_lock: Mutex<()>,
    rtsp_session: Mutex<Option<WfdSourceRtspSession>>,
    muxer: Mutex<MpegTsAudioMuxer>,
    packetizer: Mutex<RtpTcpPacketizer>,
    audio_cipher: Mutex<Option<AudioAccessUnitCipher>>,
    history: Mutex<AudioHistoryBuffer>,
    clock_sync: Mutex<ClockSync>,
    last_error: Mutex<String>,
    last_negotiation: Mutex<String>,
    lpcm_pending: Mutex<LpcmPendingBuffer>,
    /// Cumulative stereo sample counter used by legacy/0 ms WFD & V2 rechunking compatibility paths.
    wfd_lpcm_samples_sent: AtomicU64,
    v2_lpcm_frame_bytes: AtomicUsize,
    pcr_counter: AtomicU64,
    receiver_latency_ms: AtomicU32,
    receiver_bitrate_bps: AtomicU32,
    receiver_rtp_packets: AtomicU64,
    video_latency_reports: AtomicU64,
    enable_media_encryption: AtomicBool,
    host_supports_aac_eld: AtomicBool,
    media_encrypted: AtomicU32,
    recommended_buffer_ms: AtomicU32,
    paused: AtomicBool,
    last_pts_us: AtomicU64,
    playback_delay_us: AtomicU64,
    /// Engine-level fence recording the most recent live `attach_token` (both 0 ms and
    /// synchronized). Detach does NOT clear this value so an un-reused 0 ms worker still drains
    /// cleanly, while attaching a new group immediately invalidates any delayed old worker.
    active_live_attach_token: AtomicU64,
    time_offset_state: Mutex<TimeOffsetSnapshot>,
    #[cfg(test)]
    test_write_fault_mode: AtomicU8,
    #[cfg(test)]
    test_pre_stream_lock_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    test_in_stream_lock_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
    #[cfg(test)]
    test_before_rtsp_write_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

pub struct MiPlayStreamEngine {
    bind_addr: Ipv4Addr,
    advertise_v2: bool,
    preference: AudioCodecPreference,
    initial_time_offset_us: u64,
    session_id: String,
    control_port: u16,
    timer_port: u16,
    shared: Arc<SharedState>,
    control_thread: Option<JoinHandle<()>>,
    timer_thread: Option<JoinHandle<()>>,
    control_client: Option<MiPlayControlClient>,
}

impl MiPlayStreamEngine {
    pub fn new(
        bind_addr: Ipv4Addr,
        advertise_v2: bool,
        preference: AudioCodecPreference,
        initial_time_offset_us: u64,
    ) -> Self {
        Self {
            bind_addr,
            advertise_v2,
            preference,
            initial_time_offset_us,
            session_id: "12345678".to_string(),
            control_port: 0,
            timer_port: 0,
            shared: Arc::new(SharedState {
                stop: AtomicBool::new(false),
                state: AtomicU8::new(EngineState::Idle as u8),
                encode_type: AtomicU32::new(AudioEncodeType::Aac as u32),
                sample_rate: AtomicU32::new(48_000),
                use_v2: AtomicU32::new(0),
                access_units: AtomicU64::new(0),
                rtp_frames: AtomicU64::new(0),
                wire_bytes: AtomicU64::new(0),
                history_count: AtomicU64::new(0),
                timer_layout: AtomicU32::new(TimerResponseLayout::Tablet as u32),
                stream: Mutex::new(None),
                rtsp_tx_lock: Mutex::new(()),
                rtsp_session: Mutex::new(None),
                muxer: Mutex::new(MpegTsAudioMuxer::new()),
                packetizer: Mutex::new(RtpTcpPacketizer::new(1, DEFAULT_SSRC)),
                audio_cipher: Mutex::new(None),
                history: Mutex::new(AudioHistoryBuffer::default()),
                clock_sync: Mutex::new(ClockSync::new(32, 3)),
                last_error: Mutex::new(String::new()),
                last_negotiation: Mutex::new(String::new()),
                lpcm_pending: Mutex::new(LpcmPendingBuffer::with_capacity(4096)),
                wfd_lpcm_samples_sent: AtomicU64::new(0),
                v2_lpcm_frame_bytes: AtomicUsize::new(0),
                pcr_counter: AtomicU64::new(0),
                receiver_latency_ms: AtomicU32::new(0),
                receiver_bitrate_bps: AtomicU32::new(0),
                receiver_rtp_packets: AtomicU64::new(0),
                video_latency_reports: AtomicU64::new(0),
                enable_media_encryption: AtomicBool::new(advertise_v2),
                host_supports_aac_eld: AtomicBool::new(false),
                media_encrypted: AtomicU32::new(0),
                recommended_buffer_ms: AtomicU32::new(40),
                paused: AtomicBool::new(false),
                last_pts_us: AtomicU64::new(0),
                playback_delay_us: AtomicU64::new(initial_time_offset_us),
                active_live_attach_token: AtomicU64::new(0),
                time_offset_state: Mutex::new(TimeOffsetSnapshot::default()),
                #[cfg(test)]
                test_write_fault_mode: AtomicU8::new(0),
                #[cfg(test)]
                test_pre_stream_lock_hook: Mutex::new(None),
                #[cfg(test)]
                test_in_stream_lock_hook: Mutex::new(None),
                #[cfg(test)]
                test_before_rtsp_write_hook: Mutex::new(None),
            }),
            control_thread: None,
            timer_thread: None,
            control_client: None,
        }
    }

    pub fn control_port(&self) -> u16 {
        self.control_port
    }

    pub fn timer_port(&self) -> u16 {
        self.timer_port
    }

    pub fn start(&mut self, requested_control_port: u16) -> Result<(), String> {
        let listener = TcpListener::bind(SocketAddrV4::new(self.bind_addr, requested_control_port))
            .map_err(|e| format!("failed to bind RTSP listener: {}", e))?;
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        self.control_port = listener.local_addr().map_err(|e| e.to_string())?.port();

        let timer_socket = UdpSocket::bind(SocketAddrV4::new(self.bind_addr, 0))
            .map_err(|e| format!("failed to bind UDP timer socket: {}", e))?;
        timer_socket.set_read_timeout(Some(Duration::from_millis(100))).ok();
        self.timer_port = timer_socket.local_addr().map_err(|e| e.to_string())?.port();

        self.shared.stop.store(false, Ordering::Release);
        self.shared.state.store(EngineState::Listening as u8, Ordering::Release);

        let shared_timer = Arc::clone(&self.shared);
        self.timer_thread = Some(thread::spawn(move || {
            let mut buf = [0u8; 64];
            while !shared_timer.stop.load(Ordering::Acquire) {
                if let Ok((len, peer)) = timer_socket.recv_from(&mut buf) {
                    if len == 0 {
                        continue;
                    }
                    let recv_us = monotonic_us();
                    let layout = TimerResponseLayout::from_u32(
                        shared_timer.timer_layout.load(Ordering::Acquire),
                    );
                    let send_us = monotonic_us();
                    if let Ok(resp) = WfdTimerPacket::create_response(&buf[..len], recv_us, send_us, layout) {
                        let _ = timer_socket.send_to(&resp, peer);
                        if len >= 16 {
                            let t1 = i64::from_le_bytes(buf[0..8].try_into().unwrap());
                            if let Ok(mut sync) = shared_timer.clock_sync.lock() {
                                sync.add_sample(TimerSample {
                                    t1_send_us: t1,
                                    t2_server_recv_us: recv_us as i64,
                                    t3_server_send_us: send_us as i64,
                                    t4_client_recv_us: send_us as i64,
                                });
                            }
                        }
                    }
                }
            }
        }));

        let shared_ctrl = Arc::clone(&self.shared);
        let bind_addr = self.bind_addr;
        let timer_port = self.timer_port;
        let session_id = self.session_id.clone();
        let advertise_v2 = self.advertise_v2;
        let preference = self.preference;
        let initial_offset = self.initial_time_offset_us;

        self.control_thread = Some(thread::spawn(move || {
            let accepted = loop {
                if shared_ctrl.stop.load(Ordering::Acquire) {
                    shared_ctrl.state.store(EngineState::Stopped as u8, Ordering::Release);
                    return;
                }
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => {
                        shared_ctrl.state.store(EngineState::Error as u8, Ordering::Release);
                        return;
                    }
                }
            };

            let _ = accepted.set_nodelay(true);
            let _ = accepted.set_nonblocking(true);
            {
                if let Ok(mut slot) = shared_ctrl.stream.lock() {
                    *slot = Some(accepted);
                }
            }
            if shared_ctrl.stop.load(Ordering::Acquire) {
                shared_ctrl.state.store(EngineState::Stopped as u8, Ordering::Release);
                return;
            }

            shared_ctrl.state.store(EngineState::Handshaking as u8, Ordering::Release);
            let start_outbound = {
                let mut rtsp = WfdSourceRtspSession::new(
                    bind_addr,
                    timer_port,
                    session_id,
                    advertise_v2,
                    preference,
                    true,
                );
                rtsp.set_media_encryption_enabled(
                    shared_ctrl.enable_media_encryption.load(Ordering::Acquire),
                );
                rtsp.set_host_supports_aac_eld(
                    shared_ctrl.host_supports_aac_eld.load(Ordering::Acquire),
                );
                let start = rtsp.start();
                if let Ok(mut slot) = shared_ctrl.rtsp_session.lock() {
                    *slot = Some(rtsp);
                }
                start.outbound
            };
            for msg in start_outbound {
                if !write_all_locked(&shared_ctrl, &msg) {
                    set_last_error(&shared_ctrl, "failed to write initial RTSP OPTIONS");
                    if let Ok(mut slot) = shared_ctrl.rtsp_session.lock() {
                        slot.take();
                    }
                    shared_ctrl.state.store(EngineState::Error as u8, Ordering::Release);
                    return;
                }
            }

            let mut rx_buf = Vec::with_capacity(4096);
            let mut tmp = [0u8; 2048];
            while !shared_ctrl.stop.load(Ordering::Acquire) {
                let read_res = {
                    let Ok(mut slot) = shared_ctrl.stream.lock() else {
                        break;
                    };
                    let Some(stream) = slot.as_mut() else {
                        break;
                    };
                    stream.read(&mut tmp)
                };
                match read_res {
                    Ok(0) => {
                        if !shared_ctrl.stop.load(Ordering::Acquire) {
                            set_last_error(&shared_ctrl, "receiver closed RTSP TCP connection");
                        }
                        break;
                    }
                    Ok(n) => {
                        rx_buf.extend_from_slice(&tmp[..n]);
                        while let Some((msg, consumed)) = RtspMessage::try_decode(&rx_buf) {
                            rx_buf.drain(..consumed);
                            let (outbound, accepted, phase, ready, negotiated, neg_summary, neg_enc, video_latency, rec_buf_ms, note) = {
                                let Ok(mut slot) = shared_ctrl.rtsp_session.lock() else {
                                    break;
                                };
                                let Some(rtsp) = slot.as_mut() else {
                                    break;
                                };
                                let was_awaiting_play = rtsp.phase() == RtspPhase::AwaitingPlay;
                                let effective_time_offset = if was_awaiting_play
                                    && initial_offset > 0
                                    && initial_offset < 60_000_000
                                {
                                    monotonic_us().saturating_add(initial_offset)
                                } else {
                                    initial_offset
                                };
                                let prev_ack_count = rtsp.time_offset_ack_count();
                                let prev_play_acks = rtsp.play_trigger_ack_count();
                                let prev_play_rejects = rtsp.play_trigger_reject_count();
                                let prev_play_offset_rejects =
                                    rtsp.play_trigger_offset_reject_count();
                                let prev_accepted_play_cseq = rtsp.latest_accepted_play_cseq();
                                let t = rtsp.process_inbound(&msg, effective_time_offset);
                                let ack_count = rtsp.time_offset_ack_count();
                                let play_acks = rtsp.play_trigger_ack_count();
                                let play_rejects = rtsp.play_trigger_reject_count();
                                let play_offset_rejects = rtsp.play_trigger_offset_reject_count();
                                let accepted_play_cseq = rtsp.latest_accepted_play_cseq();
                                let latest_play_rejected = rtsp.is_latest_play_rejected();
                                let any_pending = rtsp.runtime_time_offset_pending();
                                let any_play_pending = rtsp.play_trigger_pending();
                                let is_fatal = !t.accepted || t.phase == RtspPhase::Stopped;
                                if is_fatal {
                                    // Publish terminal Error BEFORE clearing `pending` so waiters
                                    // never observe `pending=false` alongside stale Streaming state.
                                    set_last_error(&shared_ctrl, &t.note);
                                    shared_ctrl
                                        .state
                                        .store(EngineState::Error as u8, Ordering::Release);
                                }
                                if let Ok(mut tos) = shared_ctrl.time_offset_state.lock() {
                                    if t.accepted && ack_count > prev_ack_count {
                                        if let Some(confirmed_to) = rtsp.time_offset_us() {
                                            tos.committed_time_offset_us = confirmed_to;
                                            tos.unverified = false;
                                            tos.commit_seq = tos.commit_seq.saturating_add(1);
                                        }
                                    }
                                    if t.accepted && (play_acks > prev_play_acks || play_rejects > prev_play_rejects) {
                                        // Derive `play_rejected` strictly from request CSeq order:
                                        // a late 200 OK from an older PLAY can NEVER override a
                                        // newer PLAY's 455 rejection!
                                        tos.play_rejected = latest_play_rejected;
                                        if !latest_play_rejected
                                            && play_acks > prev_play_acks
                                            && accepted_play_cseq > prev_accepted_play_cseq
                                        {
                                            tos.play_ack_seq = tos.play_ack_seq.saturating_add(1);
                                        }
                                        if play_offset_rejects > prev_play_offset_rejects {
                                            tos.unverified = true;
                                        }
                                    }
                                    tos.pending = if is_fatal { false } else { any_pending };
                                    tos.play_pending =
                                        if is_fatal { false } else { any_play_pending };
                                }
                                let (neg, summary, enc) = if t.ready {
                                    (
                                        Some(rtsp.negotiated_audio_format().clone()),
                                        Some(rtsp.negotiation_summary().to_string()),
                                        rtsp.negotiated_encryption(),
                                    )
                                } else {
                                    (None, None, None)
                                };
                                (
                                    t.outbound,
                                    t.accepted,
                                    t.phase,
                                    t.ready,
                                    neg,
                                    summary,
                                    enc,
                                    rtsp.last_video_latency(),
                                    rtsp.recommended_buffer_ms(),
                                    t.note,
                                )
                            };
                            if let Some(vl) = video_latency {
                                shared_ctrl.receiver_latency_ms.store(vl.latency_ms, Ordering::Release);
                                shared_ctrl.receiver_bitrate_bps.store(vl.bitrate_bps, Ordering::Release);
                                shared_ctrl.receiver_rtp_packets.store(vl.rtp_packet_num, Ordering::Release);
                                shared_ctrl.video_latency_reports.store(vl.report_count, Ordering::Release);
                                shared_ctrl.recommended_buffer_ms.store(rec_buf_ms, Ordering::Release);
                            }
                            for out in outbound {
                                if !write_all_locked(&shared_ctrl, &out) {
                                    set_last_error(&shared_ctrl, "RTSP socket write failed");
                                    if let Ok(mut slot) = shared_ctrl.rtsp_session.lock() {
                                        slot.take();
                                    }
                                    shared_ctrl.state.store(EngineState::Error as u8, Ordering::Release);
                                    if let Ok(mut tos) = shared_ctrl.time_offset_state.lock() {
                                        tos.pending = false;
                                    }
                                    return;
                                }
                            }
                            if !accepted || phase == RtspPhase::Stopped {
                                set_last_error(&shared_ctrl, &note);
                                if let Ok(mut slot) = shared_ctrl.rtsp_session.lock() {
                                    slot.take();
                                }
                                shared_ctrl.state.store(EngineState::Error as u8, Ordering::Release);
                                if let Ok(mut tos) = shared_ctrl.time_offset_state.lock() {
                                    tos.pending = false;
                                }
                                return;
                            }
                            if ready {
                                let cur_state = shared_ctrl.state.load(Ordering::Acquire);
                                if cur_state == EngineState::Error as u8
                                    || cur_state == EngineState::Stopped as u8
                                {
                                    return;
                                }
                                if cur_state == EngineState::Handshaking as u8 {
                                    if let Some(enc) = neg_enc {
                                        if let Ok(mut cslot) = shared_ctrl.audio_cipher.lock() {
                                            *cslot = Some(AudioAccessUnitCipher::with_max_len(
                                                enc.key,
                                                enc.iv,
                                                enc.encrypt_data_len,
                                            ));
                                        }
                                        shared_ctrl.media_encrypted.store(1, Ordering::Release);
                                    }
                                    if let Some(neg) = negotiated {
                                        shared_ctrl.encode_type.store(neg.encode_type as u32, Ordering::Release);
                                        shared_ctrl.sample_rate.store(neg.sample_rate, Ordering::Release);
                                        shared_ctrl.use_v2.store(if neg.use_v2_header { 1 } else { 0 }, Ordering::Release);
                                    }
                                    if let Some(summary) = neg_summary {
                                        if let Ok(mut slot) = shared_ctrl.last_negotiation.lock() {
                                            *slot = summary;
                                        }
                                    }
                                    // Only transition Handshaking -> Streaming; never overwrite
                                    // terminal Error/Stopped set concurrently by another thread.
                                    let _ = shared_ctrl.state.compare_exchange(
                                        EngineState::Handshaking as u8,
                                        EngineState::Streaming as u8,
                                        Ordering::AcqRel,
                                        Ordering::Acquire,
                                    );
                                }
                            }
                        }
                    }
                    Err(ref e)
                        if e.kind() == ErrorKind::WouldBlock
                            || e.kind() == ErrorKind::TimedOut
                            || e.kind() == ErrorKind::Interrupted =>
                    {
                        let poll_ms = if shared_ctrl.state.load(Ordering::Acquire) == EngineState::Streaming as u8 {
                            10
                        } else {
                            2
                        };
                        thread::sleep(Duration::from_millis(poll_ms));
                    }
                    Err(ref e) if e.raw_os_error() == Some(997) => {
                        // Windows ERROR_IO_PENDING can transiently surface when a cloned
                        // WinSock handle performs concurrent timed read and write calls.
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(e) => {
                        if shared_ctrl.stop.load(Ordering::Acquire) {
                            break;
                        }
                        set_last_error(&shared_ctrl, &format!("RTSP read error: {}", e));
                        break;
                    }
                }
            }
            if let Ok(mut slot) = shared_ctrl.rtsp_session.lock() {
                slot.take();
            }
            if !shared_ctrl.stop.load(Ordering::Acquire) {
                shared_ctrl.state.store(EngineState::Stopped as u8, Ordering::Release);
            }
        }));

        Ok(())
    }

    pub(crate) fn media_sender(&self) -> MediaSender {
        MediaSender { shared: Arc::clone(&self.shared) }
    }

    pub fn push_adts(&self, adts: &[u8], pts_us: u64) -> Result<(), &'static str> {
        self.media_sender().push_adts(adts, pts_us)
    }

    pub fn push_pcm16(&self, pcm: &[u8], rate: u32, pts_us: u64) -> Result<(), &'static str> {
        self.media_sender().push_pcm16(pcm, rate, pts_us)
    }

    pub fn push_aac_eld(&self, au: &[u8], rate: u32, pts_us: u64) -> Result<(), &'static str> {
        self.media_sender().push_aac_eld(au, rate, pts_us)
    }
}

/// Per-member atomic dispatch guard checked both at entry and inside `send_ts_with_builder`
/// while holding `shared.stream` lock so stale-generation / gated / pre-pause / stale-`commit_seq`
/// frames can never cross an out-of-lock RTSP `TIME_OFFSET` or `PAUSE`/`PLAY` write on the TCP wire.
#[derive(Clone)]
pub(crate) struct DispatchGateGuard {
    pub(crate) attach_token: u64,
    pub(crate) synchronized: Arc<AtomicBool>,
    pub(crate) gated: Arc<AtomicBool>,
    pub(crate) media_gen: Arc<AtomicU64>,
    pub(crate) expected_synchronized: bool,
    pub(crate) expected_gen: u64,
    pub(crate) expected_commit_seq: u64,
    pub(crate) expected_pause_epoch: u64,
}

impl DispatchGateGuard {
    #[inline]
    pub(crate) fn allows_dispatch(&self, sender: &MediaSender) -> bool {
        if !sender.active() {
            return false;
        }
        // Engine-level live attachment fence (applies to BOTH 0 ms and synchronized workers):
        // once a newer attachment claims this engine, delayed old workers immediately stop
        // without touching the socket or `lpcm_pending`, while un-reused 0 ms workers drain normally.
        if !sender.is_active_live_attach_token(self.attach_token) {
            return false;
        }
        if self.synchronized.load(Ordering::Acquire) != self.expected_synchronized {
            return false;
        }
        if self.gated.load(Ordering::Acquire) {
            return false;
        }
        if self.media_gen.load(Ordering::Acquire) != self.expected_gen {
            return false;
        }
        if self.expected_synchronized {
            let snap = sender.time_offset_snapshot();
            if snap.pending || snap.play_pending || snap.unverified || snap.play_rejected {
                return false;
            }
            if snap.commit_seq != self.expected_commit_seq {
                return false;
            }
            if snap.pause_resume_epoch != self.expected_pause_epoch {
                return false;
            }
        }
        true
    }
}

// Only the media state is shared. Control, thread joins and stop stay with the host engine.
#[derive(Clone)]
pub(crate) struct MediaSender {
    shared: Arc<SharedState>,
}

impl MediaSender {
    pub(crate) fn streaming(&self) -> bool {
        self.shared.state.load(Ordering::Acquire) == EngineState::Streaming as u8
            && !self.shared.stop.load(Ordering::Acquire)
    }

    pub(crate) fn active(&self) -> bool {
        self.streaming() && !self.shared.paused.load(Ordering::Acquire)
    }

    pub(crate) fn time_offset_snapshot(&self) -> TimeOffsetSnapshot {
        self.shared
            .time_offset_state
            .lock()
            .map(|s| *s)
            .unwrap_or_default()
    }

    pub(crate) fn committed_time_offset_us(&self) -> u64 {
        self.time_offset_snapshot().committed_time_offset_us
    }

    pub(crate) fn last_pts_us(&self) -> u64 {
        self.shared.last_pts_us.load(Ordering::Acquire)
    }

    /// Claims engine-level live attachment ownership for `attach_token` with strict happens-before
    /// ordering against any in-flight old worker write:
    /// 1. Acquires & releases `stream.lock()` while publishing `active_live_attach_token = attach_token`,
    ///    guaranteeing any old worker already inside `stream.lock()` finishes `write_all` before
    ///    `attach_live` returns `Ok`, and every old worker entering `stream.lock()` afterward sees
    ///    the new token and drops immediately.
    /// 2. Sequentially (never nested with `stream.lock()`) acquires & releases `lpcm_pending.lock()`
    ///    to flush any stale LPCM remainder not belonging to `attach_token` when `clear_stale_lpcm` is true.
    pub(crate) fn claim_live_attach_token(&self, attach_token: u64, clear_stale_lpcm: bool) {
        if let Ok(_stream_guard) = self.shared.stream.lock() {
            self.shared
                .active_live_attach_token
                .store(attach_token, Ordering::Release);
        } else {
            self.shared
                .active_live_attach_token
                .store(attach_token, Ordering::Release);
        }
        if clear_stale_lpcm {
            self.clear_lpcm_pending_except_attach(attach_token);
        }
    }

    #[inline]
    pub(crate) fn is_active_live_attach_token(&self, attach_token: u64) -> bool {
        self.shared.active_live_attach_token.load(Ordering::Acquire) == attach_token
    }

    pub(crate) fn v2_lpcm_frame_samples(&self) -> Option<u64> {
        let b = self.shared.v2_lpcm_frame_bytes.load(Ordering::Acquire);
        if b >= 4 {
            Some((b / 4) as u64)
        } else {
            None
        }
    }

    /// Conditionally clears `lpcm_pending` ONLY when its buffered tail belongs to `attach_token`.
    /// Prevents a delayed exiting/soft-dropping old worker from ever wiping a newly attached
    /// group/member's valid pending PCM tail.
    pub(crate) fn clear_lpcm_pending_for_attach(&self, attach_token: u64) {
        if let Ok(mut pending) = self.shared.lpcm_pending.lock() {
            if pending
                .sync_ctx
                .is_some_and(|ctx| ctx.attach_token == attach_token)
            {
                pending.clear();
            }
        }
    }

    /// Clears any stale pre-warm or prior-attachment `lpcm_pending` tail that does NOT belong
    /// to `keep_attach_token`. Called once when establishing a fresh synchronized LPCM attachment.
    pub(crate) fn clear_lpcm_pending_except_attach(&self, keep_attach_token: u64) {
        if let Ok(mut pending) = self.shared.lpcm_pending.lock() {
            let belongs_to_new = pending
                .sync_ctx
                .is_some_and(|ctx| ctx.attach_token == keep_attach_token);
            if !belongs_to_new {
                pending.clear();
            }
        }
    }

    pub fn push_adts(&self, adts: &[u8], pts_us: u64) -> Result<(), &'static str> {
        self.push_adts_guarded(adts, pts_us, None)
    }

    pub(crate) fn push_adts_guarded(
        &self,
        adts: &[u8],
        pts_us: u64,
        gate: Option<&DispatchGateGuard>,
    ) -> Result<(), &'static str> {
        let state = self.shared.state.load(Ordering::Acquire);
        if state != EngineState::Streaming as u8 {
            set_last_error_if_empty(
                &self.shared,
                &format!("push_adts called while engine state is {}", state),
            );
            return Err("engine not streaming");
        }
        if self.shared.paused.load(Ordering::Acquire) {
            return Ok(());
        }
        if let Some(guard) = gate {
            if !guard.allows_dispatch(self) {
                return Ok(());
            }
        }
        let pts_90khz = (pts_us.saturating_mul(9)) / 100;
        let normalized = normalize_adts_frame(adts);
        let clear_au = match &normalized {
            Ok(norm) => norm.as_slice(),
            Err(_) => adts,
        };
        let sent = self.send_ts_with_builder(pts_90khz as u32, pts_us, gate, || {
            let au_idx = self.shared.pcr_counter.fetch_add(1, Ordering::Relaxed);
            let (pcr_opt, pcr_ext) = if should_include_program_tables(au_idx) {
                let (base, ext) = WfdMediaClock::create_tablet_pcr_27mhz(monotonic_us());
                (Some(base), ext)
            } else {
                (None, 0)
            };
            let encrypted = {
                let mut cslot = self.shared.audio_cipher.lock().map_err(|_| "audio cipher poisoned")?;
                cslot.as_mut().map(|c| c.encrypt(clear_au))
            };
            let mut muxer = self.shared.muxer.lock().map_err(|_| "muxer poisoned")?;
            let mux_res = if let Some((ref start_iv, ref ct)) = encrypted {
                muxer.mux_adts_access_unit_encrypted(ct, start_iv, pts_90khz, pcr_opt, pcr_ext)
            } else {
                muxer.mux_adts_access_unit(clear_au, pts_90khz, pcr_opt, pcr_ext)
            };
            match mux_res {
                Ok(b) => Ok(b),
                Err(e) => {
                    set_last_error(&self.shared, &format!("ADTS mux failed (len={}): {}", adts.len(), e));
                    Err(e)
                }
            }
        })?;
        if sent {
            if let Ok(mut history) = self.shared.history.lock() {
                history.append(HistoryPacket { bytes: clear_au.to_vec(), pts_us, is_lpcm: false });
                self.shared.history_count.store(history.len() as u64, Ordering::Release);
            }
        }
        Ok(())
    }

    /// Muxes and sends an AAC-ELD access unit produced by a host-side encoder (e.g. external
    /// FFmpeg with `libfdk_aac`) over `stream_type = 0x8C`, `stream_id = 0xC0`.
    pub fn push_aac_eld(
        &self,
        aac_eld_au: &[u8],
        sample_rate: u32,
        pts_us: u64,
    ) -> Result<(), &'static str> {
        self.push_aac_eld_guarded(aac_eld_au, sample_rate, pts_us, None)
    }

    pub(crate) fn push_aac_eld_guarded(
        &self,
        aac_eld_au: &[u8],
        _sample_rate: u32,
        pts_us: u64,
        gate: Option<&DispatchGateGuard>,
    ) -> Result<(), &'static str> {
        let state = self.shared.state.load(Ordering::Acquire);
        if state != EngineState::Streaming as u8 {
            set_last_error_if_empty(
                &self.shared,
                &format!("push_aac_eld called while engine state is {}", state),
            );
            return Err("engine not streaming");
        }
        if self.shared.paused.load(Ordering::Acquire) {
            return Ok(());
        }
        if aac_eld_au.is_empty() {
            return Err("AAC-ELD access unit must not be empty");
        }
        if let Some(guard) = gate {
            if !guard.allows_dispatch(self) {
                return Ok(());
            }
        }
        let pts_90khz = (pts_us.saturating_mul(9)) / 100;
        let _ = self.send_ts_with_builder(pts_90khz as u32, pts_us, gate, || {
            let au_idx = self.shared.pcr_counter.fetch_add(1, Ordering::Relaxed);
            let (pcr_opt, pcr_ext) = if should_include_program_tables(au_idx) {
                let (base, ext) = WfdMediaClock::create_tablet_pcr_27mhz(monotonic_us());
                (Some(base), ext)
            } else {
                (None, 0)
            };
            let encrypted = {
                let mut cslot = self.shared.audio_cipher.lock().map_err(|_| "audio cipher poisoned")?;
                cslot.as_mut().map(|c| c.encrypt(aac_eld_au))
            };
            let mut muxer = self.shared.muxer.lock().map_err(|_| "muxer poisoned")?;
            let (payload, iv_opt) = match &encrypted {
                Some((iv, ct)) => (ct.as_slice(), Some(iv)),
                None => (aac_eld_au, None),
            };
            match muxer.mux_extended_codec_with_iv(
                AAC_ELD_STREAM_TYPE,
                AUDIO_STREAM_ID,
                payload,
                pts_90khz,
                pcr_opt,
                pcr_ext,
                iv_opt,
            ) {
                Ok(b) => Ok(b),
                Err(e) => {
                    set_last_error(&self.shared, &format!("AAC-ELD mux failed: {}", e));
                    Err(e)
                }
            }
        })?;
        Ok(())
    }

    pub fn push_pcm16(&self, pcm16_le: &[u8], sample_rate: u32, pts_us: u64) -> Result<(), &'static str> {
        self.push_pcm16_guarded(pcm16_le, sample_rate, pts_us, None, None)
    }

    pub(crate) fn push_pcm16_guarded(
        &self,
        pcm16_le: &[u8],
        sample_rate: u32,
        pts_us: u64,
        gate: Option<&DispatchGateGuard>,
        sync_lpcm: Option<SyncLpcmMeta>,
    ) -> Result<(), &'static str> {
        let state = self.shared.state.load(Ordering::Acquire);
        if state != EngineState::Streaming as u8 {
            set_last_error_if_empty(
                &self.shared,
                &format!("push_pcm16 called while engine state is {}", state),
            );
            return Err("engine not streaming");
        }
        if self.shared.paused.load(Ordering::Acquire) {
            return Ok(());
        }
        if pcm16_le.is_empty() || (pcm16_le.len() % 4) != 0 {
            set_last_error(
                &self.shared,
                &format!("invalid LPCM buffer length {} (must be non-empty multiple of 4)", pcm16_le.len()),
            );
            return Err("LPCM input must contain complete stereo 16-bit frames");
        }
        if let Some(guard) = gate {
            if !guard.allows_dispatch(self) {
                return Ok(());
            }
        }
        if self.shared.use_v2.load(Ordering::Acquire) != 0 {
            let mut frame_bytes = self.shared.v2_lpcm_frame_bytes.load(Ordering::Acquire);
            if frame_bytes == 0 {
                match self.shared.v2_lpcm_frame_bytes.compare_exchange(
                    0,
                    pcm16_le.len(),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => frame_bytes = pcm16_le.len(),
                    Err(existing) => frame_bytes = existing,
                }
            }
            if let Some(meta) = sync_lpcm {
                let fast_path = {
                    let mut pending =
                        self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
                    // Re-check gate INSIDE `lpcm_pending` lock so a detached/delayed old worker
                    // can never clear or overwrite a newer attachment's valid pending tail.
                    if let Some(guard) = gate {
                        if !guard.allows_dispatch(self) {
                            if pending
                                .sync_ctx
                                .is_some_and(|ctx| ctx.attach_token == meta.attach_token)
                            {
                                pending.clear();
                            }
                            return Ok(());
                        }
                    }
                    // Clear stale non-matching pending tail BEFORE checking fast_path so a
                    // cross-epoch/cross-gap full-size frame is never polluted by an old remainder!
                    let contiguous = !pending.bytes.is_empty()
                        && matches!(
                            pending.sync_ctx,
                            Some(ctx)
                                if ctx.attach_token == meta.attach_token
                                    && ctx.media_gen == meta.media_gen
                                    && ctx.source_epoch == meta.source_epoch
                                    && ctx.commit_seq == meta.commit_seq
                                    && ctx.is_private == meta.is_private
                                    && ctx.source_rate == meta.source_rate
                                    && ctx.expected_next_sample == meta.first_sample
                        );
                    if !pending.bytes.is_empty() && !contiguous {
                        pending.clear();
                    }
                    if pending.bytes.is_empty() && pcm16_le.len() == frame_bytes {
                        true
                    } else {
                        pending.push_synced_frame(pcm16_le, pts_us, meta);
                        false
                    }
                };
                if fast_path {
                    let _ = self.push_xiaomi_v2_lpcm(pcm16_le, sample_rate, pts_us, gate)?;
                    return Ok(());
                }
                loop {
                    let maybe_chunk = {
                        let mut pending = self
                            .shared
                            .lpcm_pending
                            .lock()
                            .map_err(|_| "lpcm pending lock poisoned")?;
                        if let Some(guard) = gate {
                            if !guard.allows_dispatch(self) {
                                if pending
                                    .sync_ctx
                                    .is_some_and(|ctx| ctx.attach_token == meta.attach_token)
                                {
                                    pending.clear();
                                }
                                return Ok(());
                            }
                        }
                        if !pending
                            .sync_ctx
                            .is_some_and(|ctx| ctx.attach_token == meta.attach_token)
                            || pending.bytes.len() < frame_bytes
                        {
                            None
                        } else {
                            Some(pending.take_synced_chunk(frame_bytes))
                        }
                    };
                    let Some((chunk, chunk_pts_us)) = maybe_chunk else {
                        break;
                    };
                    if !self.push_xiaomi_v2_lpcm(&chunk, sample_rate, chunk_pts_us, gate)? {
                        self.clear_lpcm_pending_for_attach(meta.attach_token);
                        return Ok(());
                    }
                }
                return Ok(());
            }

            // Legacy / 0 ms direct pass-through V2 LPCM (exact `c5e3bd6` semantics, fenced by
            // `DispatchGateGuard` inside `lpcm_pending` lock so a superseded 0 ms worker never
            // clears or mutates a newer synchronized attachment's pending tail).
            let fast_path = {
                let mut pending =
                    self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
                if let Some(guard) = gate {
                    if !guard.allows_dispatch(self) {
                        return Ok(());
                    }
                }
                if pending.sync_ctx.is_some() {
                    pending.clear();
                }
                if pending.bytes.is_empty() && pcm16_le.len() == frame_bytes {
                    true
                } else {
                    pending.push_legacy_bytes(pcm16_le);
                    false
                }
            };
            if fast_path {
                if self.push_xiaomi_v2_lpcm(pcm16_le, sample_rate, pts_us, gate)? {
                    self.shared
                        .wfd_lpcm_samples_sent
                        .fetch_add((pcm16_le.len() / 4) as u64, Ordering::Relaxed);
                }
                return Ok(());
            }
            loop {
                let chunk = {
                    let mut pending =
                        self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
                    if let Some(guard) = gate {
                        if !guard.allows_dispatch(self) {
                            return Ok(());
                        }
                    }
                    if pending.bytes.len() < frame_bytes {
                        break;
                    }
                    pending.bytes.drain(..frame_bytes).collect::<Vec<u8>>()
                };
                let chunk_samples = (frame_bytes / 4) as u64;
                let sent_before = self
                    .shared
                    .wfd_lpcm_samples_sent
                    .fetch_add(chunk_samples, Ordering::Relaxed);
                let chunk_pts_us =
                    sent_before.saturating_mul(1_000_000) / (sample_rate.max(1) as u64);
                let _ = self.push_xiaomi_v2_lpcm(&chunk, sample_rate, chunk_pts_us, gate)?;
            }
            return Ok(());
        }

        // Standard WFD LPCM (including LX06 `audio-speaker-mico-cloud`) requires exact
        // multiples of 320 bytes (80 stereo 16-bit samples per frame_count unit).
        // Buffer any remainder and emit 1..=6 frames (320..=1920 bytes) per AU.
        const MAX_WFD_LPCM_CHUNK_BYTES: usize = 6 * WFD_LPCM_FRAME_BYTES;
        if let Some(meta) = sync_lpcm {
            {
                let mut pending =
                    self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
                if let Some(guard) = gate {
                    if !guard.allows_dispatch(self) {
                        if pending
                            .sync_ctx
                            .is_some_and(|ctx| ctx.attach_token == meta.attach_token)
                        {
                            pending.clear();
                        }
                        return Ok(());
                    }
                }
                pending.push_synced_frame(pcm16_le, pts_us, meta);
            }
            loop {
                let maybe_chunk = {
                    let mut pending =
                        self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
                    if let Some(guard) = gate {
                        if !guard.allows_dispatch(self) {
                            if pending
                                .sync_ctx
                                .is_some_and(|ctx| ctx.attach_token == meta.attach_token)
                            {
                                pending.clear();
                            }
                            return Ok(());
                        }
                    }
                    if !pending
                        .sync_ctx
                        .is_some_and(|ctx| ctx.attach_token == meta.attach_token)
                        || pending.bytes.len() < WFD_LPCM_FRAME_BYTES
                    {
                        None
                    } else {
                        let take = ((pending.bytes.len() / WFD_LPCM_FRAME_BYTES) * WFD_LPCM_FRAME_BYTES)
                            .min(MAX_WFD_LPCM_CHUNK_BYTES);
                        Some(pending.take_synced_chunk(take))
                    }
                };
                let Some((chunk, chunk_pts_us)) = maybe_chunk else {
                    break;
                };
                if !self.push_pcm16_chunk(&chunk, sample_rate, chunk_pts_us, gate)? {
                    self.clear_lpcm_pending_for_attach(meta.attach_token);
                    return Ok(());
                }
            }
            return Ok(());
        }

        // Legacy / 0 ms direct pass-through standard WFD LPCM (exact `c5e3bd6` semantics, fenced by
        // `DispatchGateGuard` inside `lpcm_pending` lock so a superseded 0 ms worker never clears
        // or mutates a newer synchronized attachment's pending tail).
        {
            let mut pending =
                self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
            if let Some(guard) = gate {
                if !guard.allows_dispatch(self) {
                    return Ok(());
                }
            }
            pending.push_legacy_bytes(pcm16_le);
        }
        loop {
            let chunk = {
                let mut pending =
                    self.shared.lpcm_pending.lock().map_err(|_| "lpcm pending lock poisoned")?;
                if let Some(guard) = gate {
                    if !guard.allows_dispatch(self) {
                        return Ok(());
                    }
                }
                if pending.bytes.len() < WFD_LPCM_FRAME_BYTES {
                    break;
                }
                let take = ((pending.bytes.len() / WFD_LPCM_FRAME_BYTES) * WFD_LPCM_FRAME_BYTES)
                    .min(MAX_WFD_LPCM_CHUNK_BYTES);
                pending.bytes.drain(..take).collect::<Vec<u8>>()
            };
            let chunk_samples = (chunk.len() / 4) as u64;
            let sent_before = self
                .shared
                .wfd_lpcm_samples_sent
                .fetch_add(chunk_samples, Ordering::Relaxed);
            let chunk_pts_us =
                sent_before.saturating_mul(1_000_000) / (sample_rate.max(1) as u64);
            let _ = self.push_pcm16_chunk(&chunk, sample_rate, chunk_pts_us, gate)?;
        }
        Ok(())
    }

    fn push_xiaomi_v2_lpcm(
        &self,
        pcm16_le: &[u8],
        sample_rate: u32,
        pts_us: u64,
        gate: Option<&DispatchGateGuard>,
    ) -> Result<bool, &'static str> {
        let pts_90khz = (pts_us.saturating_mul(9)) / 100;
        let sent = self.send_ts_with_builder(pts_90khz as u32, pts_us, gate, || {
            let au_idx = self.shared.pcr_counter.fetch_add(1, Ordering::Relaxed);
            let include_config = au_idx == 0;
            let include_pcr = should_include_program_tables(au_idx);
            let (pcr_opt, pcr_ext) = if include_pcr {
                let (base, ext) = WfdMediaClock::create_tablet_pcr_27mhz(monotonic_us());
                (Some(base), ext)
            } else {
                (None, 0)
            };
            let clear_payload =
                build_xiaomi_v2_lpcm_payload(pcm16_le, sample_rate, 2, 16, pts_us, include_config);
            let encrypted = {
                let mut cslot = self.shared.audio_cipher.lock().map_err(|_| "audio cipher poisoned")?;
                cslot.as_mut().map(|c| c.encrypt(&clear_payload))
            };
            let mut muxer = self.shared.muxer.lock().map_err(|_| "muxer poisoned")?;
            let (payload, iv_opt) = match &encrypted {
                Some((iv, ct)) => (ct.as_slice(), Some(iv)),
                None => (clear_payload.as_slice(), None),
            };
            match muxer.mux_lpcm_pes_payload_with_iv(
                payload,
                sample_rate,
                pts_90khz,
                pcr_opt,
                pcr_ext,
                iv_opt,
            ) {
                Ok(b) => Ok(b),
                Err(e) => {
                    set_last_error(
                        &self.shared,
                        &format!("V2 LPCM mux failed (len={}, rate={}): {}", pcm16_le.len(), sample_rate, e),
                    );
                    Err(e)
                }
            }
        })?;
        if sent {
            if let Ok(mut history) = self.shared.history.lock() {
                history.append(HistoryPacket { bytes: pcm16_le.to_vec(), pts_us, is_lpcm: true });
                self.shared.history_count.store(history.len() as u64, Ordering::Release);
            }
        }
        Ok(sent)
    }

    fn push_pcm16_chunk(
        &self,
        pcm16_le: &[u8],
        sample_rate: u32,
        pts_us: u64,
        gate: Option<&DispatchGateGuard>,
    ) -> Result<bool, &'static str> {
        let pts_90khz = (pts_us.saturating_mul(9)) / 100;
        let clear_payload = build_wfd_lpcm_payload(pcm16_le, sample_rate)?;
        let sent = self.send_ts_with_builder(pts_90khz as u32, pts_us, gate, || {
            let au_idx = self.shared.pcr_counter.fetch_add(1, Ordering::Relaxed);
            let (pcr_opt, pcr_ext) = if should_include_program_tables(au_idx) {
                let (base, ext) = WfdMediaClock::create_tablet_pcr_27mhz(monotonic_us());
                (Some(base), ext)
            } else {
                (None, 0)
            };
            let encrypted = {
                let mut cslot = self.shared.audio_cipher.lock().map_err(|_| "audio cipher poisoned")?;
                cslot.as_mut().map(|c| c.encrypt(&clear_payload))
            };
            let mut muxer = self.shared.muxer.lock().map_err(|_| "muxer poisoned")?;
            let (payload, iv_opt) = match &encrypted {
                Some((iv, ct)) => (ct.as_slice(), Some(iv)),
                None => (clear_payload.as_slice(), None),
            };
            match muxer.mux_lpcm_pes_payload_with_iv(
                payload,
                sample_rate,
                pts_90khz,
                pcr_opt,
                pcr_ext,
                iv_opt,
            ) {
                Ok(b) => Ok(b),
                Err(e) => {
                    set_last_error(
                        &self.shared,
                        &format!("LPCM mux failed (len={}, rate={}): {}", pcm16_le.len(), sample_rate, e),
                    );
                    Err(e)
                }
            }
        })?;
        if sent {
            if let Ok(mut history) = self.shared.history.lock() {
                history.append(HistoryPacket { bytes: pcm16_le.to_vec(), pts_us, is_lpcm: true });
                self.shared.history_count.store(history.len() as u64, Ordering::Release);
            }
        }
        Ok(sent)
    }

    fn send_ts_with_builder<F>(
        &self,
        rtp_ts: u32,
        pts_us: u64,
        gate: Option<&DispatchGateGuard>,
        build_ts: F,
    ) -> Result<bool, &'static str>
    where
        F: FnOnce() -> Result<Vec<u8>, &'static str>,
    {
        #[cfg(test)]
        {
            let hook = self
                .shared
                .test_pre_stream_lock_hook
                .lock()
                .ok()
                .and_then(|mut slot| slot.take());
            if let Some(f) = hook {
                f();
            }
        }
        let (frame_count, total_bytes) = {
            let mut slot = self.shared.stream.lock().map_err(|_| "stream poisoned")?;
            // Final atomic gate re-check strictly INSIDE `stream` mutex BEFORE calling `build_ts`:
            // soft-dropped frames NEVER consume `pcr_counter` (preserving AU 0 `0x03` config header
            // and initial PAT/PMT), cipher IV, muxer continuity counters, or RTP sequence numbers.
            if let Some(guard) = gate {
                if !guard.allows_dispatch(self) {
                    return Ok(false);
                }
            }
            if slot.is_none() {
                return Err("no active stream");
            }
            #[cfg(test)]
            {
                let hook = self
                    .shared
                    .test_in_stream_lock_hook
                    .lock()
                    .ok()
                    .and_then(|mut hslot| hslot.take());
                if let Some(f) = hook {
                    f();
                }
            }
            let ts = build_ts()?;
            let frames = {
                let mut pkt = self.shared.packetizer.lock().map_err(|_| "packetizer poisoned")?;
                pkt.packetize_interleaved(&ts, rtp_ts)
            };
            let frame_count = frames.len() as u64;
            let total_bytes: usize = frames.iter().map(|f| f.len()).sum();
            let batched = if frames.len() > 1 {
                let mut buf = Vec::with_capacity(total_bytes);
                for frame in &frames {
                    buf.extend_from_slice(frame);
                }
                Some(buf)
            } else {
                None
            };
            let stream = slot.as_mut().ok_or("no active stream")?;
            let write_res = if let Some(ref buf) = batched {
                write_all_nonblocking(stream, buf, Duration::from_secs(5))
            } else if let Some(single) = frames.first() {
                write_all_nonblocking(stream, single, Duration::from_secs(5))
            } else {
                Ok(())
            };
            if let Err(e) = write_res {
                set_last_error(&self.shared, &format!("RTP/TCP write failed: {}", e));
                self.shared.state.store(EngineState::Error as u8, Ordering::Release);
                return Err("write failed");
            }
            (frame_count, total_bytes)
        };
        self.shared.last_pts_us.store(pts_us, Ordering::Release);
        self.shared.access_units.fetch_add(1, Ordering::Relaxed);
        self.shared.rtp_frames.fetch_add(frame_count, Ordering::Relaxed);
        self.shared.wire_bytes.fetch_add(total_bytes as u64, Ordering::Relaxed);
        Ok(true)
    }
}

impl MiPlayStreamEngine {
    pub fn last_error(&self) -> String {
        self.shared
            .last_error
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }

    pub fn last_negotiation(&self) -> String {
        self.shared
            .last_negotiation
            .lock()
            .map(|s| s.clone())
            .unwrap_or_default()
    }

    pub fn stats(&self) -> MiPlayEngineStats {
        let (best_rtt_us, drift_ppm) = if let Ok(sync) = self.shared.clock_sync.lock() {
            (sync.best_rtt_us(), sync.drift_ppm())
        } else {
            (0, 0.0)
        };
        MiPlayEngineStats {
            state: self.shared.state.load(Ordering::Acquire) as u32,
            negotiated_encode_type: self.shared.encode_type.load(Ordering::Acquire),
            negotiated_sample_rate: self.shared.sample_rate.load(Ordering::Acquire),
            negotiated_use_v2: self.shared.use_v2.load(Ordering::Acquire),
            control_port: self.control_port,
            timer_port: self.timer_port,
            reserved: 0,
            access_units: self.shared.access_units.load(Ordering::Relaxed),
            rtp_frames: self.shared.rtp_frames.load(Ordering::Relaxed),
            wire_bytes: self.shared.wire_bytes.load(Ordering::Relaxed),
            history_count: self.shared.history_count.load(Ordering::Acquire),
            best_rtt_us,
            drift_ppm,
            receiver_latency_ms: self.shared.receiver_latency_ms.load(Ordering::Acquire),
            receiver_bitrate_bps: self.shared.receiver_bitrate_bps.load(Ordering::Acquire),
            receiver_rtp_packets: self.shared.receiver_rtp_packets.load(Ordering::Acquire),
            video_latency_reports: self.shared.video_latency_reports.load(Ordering::Acquire),
            media_encrypted: self.shared.media_encrypted.load(Ordering::Acquire),
            recommended_buffer_ms: self.shared.recommended_buffer_ms.load(Ordering::Acquire),
        }
    }

    pub fn connect_control(&mut self, receiver_addr: Ipv4Addr, control_port: u16) -> Result<(), String> {
        if self.control_port == 0 {
            return Err("engine RTSP listener must be started before connecting control".to_string());
        }
        let client = MiPlayControlClient::connect(receiver_addr, control_port)?;
        client.send_bootstrap_and_open(self.bind_addr, self.control_port)?;
        let retry_send = client.spawn_open_retry_sender(self.bind_addr, self.control_port);
        let shared_retry = Arc::clone(&self.shared);
        thread::spawn(move || {
            for _ in 0..100 {
                if shared_retry.stop.load(Ordering::Acquire)
                    || shared_retry.state.load(Ordering::Acquire) != EngineState::Listening as u8
                {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
            if !shared_retry.stop.load(Ordering::Acquire)
                && shared_retry.state.load(Ordering::Acquire) == EngineState::Listening as u8
            {
                retry_send();
            }
        });
        self.control_client = Some(client);
        Ok(())
    }

    pub fn connect_control_raw(&mut self, receiver_addr: Ipv4Addr, control_port: u16) -> Result<(), String> {
        let client = MiPlayControlClient::connect(receiver_addr, control_port)?;
        self.control_client = Some(client);
        Ok(())
    }

    pub fn perform_safety_handshake(
        &self,
        auth_key: &str,
        timestamp_us: u64,
        timeout: Duration,
    ) -> Result<SafetyHandshakeResult, String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .perform_safety_handshake(auth_key, timestamp_us, timeout)
    }

    pub fn get_device_info(&self, timeout: Duration) -> Result<Vec<(String, String)>, String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .get_device_info(timeout)
    }

    pub fn get_mirror_mode(&self, timeout: Duration) -> Result<u32, String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .get_mirror_mode(timeout)
    }

    pub fn add_mirror(&self, media_port: u16) -> Result<(), String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .add_mirror(self.bind_addr, media_port)
    }

    pub fn notify_count(&self) -> u64 {
        self.control_client.as_ref().map(|c| c.notify_count()).unwrap_or(0)
    }

    pub fn pause(&self) -> Result<(), String> {
        if let Ok(mut tos) = self.shared.time_offset_state.lock() {
            tos.pause_resume_epoch = tos.pause_resume_epoch.saturating_add(1);
        }
        self.shared.paused.store(true, Ordering::Release);
        if let Ok(mut pending) = self.shared.lpcm_pending.lock() {
            pending.clear();
        }
        let mut rtsp_sent = false;
        let mut last_err: Option<String> = None;

        let rtsp_outbound = {
            if let Ok(mut slot) = self.shared.rtsp_session.lock() {
                if let Some(rtsp) = slot.as_mut() {
                    if rtsp.phase() == RtspPhase::Ready {
                        let t = rtsp.prepare_trigger_pause();
                        if t.accepted {
                            Some(t.outbound)
                        } else {
                            last_err = Some(t.note);
                            None
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                last_err = Some("rtsp session lock poisoned".to_string());
                None
            }
        };
        if let Some(msgs) = rtsp_outbound {
            let mut ok = true;
            for msg in msgs {
                if !write_all_locked(&self.shared, &msg) {
                    ok = false;
                    last_err = Some("failed to write RTSP PAUSE trigger".to_string());
                    break;
                }
            }
            rtsp_sent = ok;
        }

        let ctrl_ok = match self.control_client.as_ref() {
            Some(c) => match c.pause() {
                Ok(()) => true,
                Err(e) => {
                    last_err = Some(e);
                    false
                }
            },
            None => false,
        };

        if rtsp_sent || ctrl_ok {
            Ok(())
        } else {
            let e = last_err.unwrap_or_else(|| "control client not connected".to_string());
            set_last_error(&self.shared, &e);
            Err(e)
        }
    }

    pub fn resume(&self) -> Result<(), String> {
        let mut rtsp_sent = false;
        let mut last_err: Option<String> = None;

        let resume_offset = {
            let delay_us = self.shared.playback_delay_us.load(Ordering::Acquire);
            let last_pts = self.shared.last_pts_us.load(Ordering::Acquire);
            if delay_us > 0 && delay_us < 60_000_000 {
                Some(monotonic_us().saturating_add(delay_us).saturating_sub(last_pts))
            } else {
                None
            }
        };

        {
            // Serialize prepare -> wire write -> rollback against concurrent `update_time_offset_us`/`resume`.
            let _tx_guard = self
                .shared
                .rtsp_tx_lock
                .lock()
                .map_err(|_| "rtsp tx lock poisoned".to_string())?;
            let (rtsp_outbound, prepared_play_cseq) = {
                if let Ok(mut slot) = self.shared.rtsp_session.lock() {
                    if let Some(rtsp) = slot.as_mut() {
                        if rtsp.phase() == RtspPhase::Ready {
                            let t = rtsp.prepare_trigger_play(resume_offset);
                            if t.accepted {
                                let cseq = rtsp.pending_play_trigger_cseq();
                                if cseq.is_some() {
                                    if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                                        tos.play_pending = true;
                                        if resume_offset.is_some() {
                                            tos.pending = true;
                                        }
                                    }
                                }
                                (Some(t.outbound), cseq)
                            } else {
                                last_err = Some(t.note);
                                (None, None)
                            }
                        } else {
                            (None, None)
                        }
                    } else {
                        (None, None)
                    }
                } else {
                    last_err = Some("rtsp session lock poisoned".to_string());
                    (None, None)
                }
            };
            if let Some(msgs) = rtsp_outbound {
                let mut ok = true;
                let mut any_bytes_written = false;
                for msg in msgs {
                    match write_all_locked_counted(&self.shared, &msg) {
                        WriteLockedOutcome::Ok => {
                            any_bytes_written = true;
                        }
                        WriteLockedOutcome::ZeroBytesWritten => {
                            ok = false;
                            last_err = Some("failed to write RTSP PLAY trigger".to_string());
                            break;
                        }
                        WriteLockedOutcome::PartialOrError => {
                            any_bytes_written = true;
                            ok = false;
                            last_err = Some("partial write failure on RTSP PLAY trigger".to_string());
                            break;
                        }
                    }
                }
                if !ok {
                    if let Ok(mut slot) = self.shared.rtsp_session.lock() {
                        if let Some(cseq) = prepared_play_cseq {
                            if let Some(rtsp) = slot.as_mut() {
                                rtsp.rollback_trigger_play(cseq);
                            }
                        }
                        let still_pending = slot
                            .as_ref()
                            .is_some_and(|rtsp| rtsp.runtime_time_offset_pending());
                        let still_play_pending = slot
                            .as_ref()
                            .is_some_and(|rtsp| rtsp.play_trigger_pending());
                        if any_bytes_written {
                            slot.take();
                            self.shared.state.store(EngineState::Error as u8, Ordering::Release);
                            if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                                tos.pending = false;
                                tos.play_pending = false;
                            }
                        } else if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                            tos.pending = still_pending;
                            tos.play_pending = still_play_pending;
                        }
                    }
                    if any_bytes_written {
                        let e = last_err
                            .unwrap_or_else(|| "partial write failure on RTSP PLAY trigger".to_string());
                        set_last_error(&self.shared, &e);
                        return Err(e);
                    }
                }
                rtsp_sent = ok;
            }
        }

        let ctrl_ok = match self.control_client.as_ref() {
            Some(c) => match c.resume() {
                Ok(()) => true,
                Err(e) => {
                    last_err = Some(e);
                    false
                }
            },
            None => false,
        };

        if rtsp_sent || ctrl_ok {
            if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                if !rtsp_sent && ctrl_ok {
                    // Control-only resume does not send or ACK an RTSP `wfd_timeoffset`; mark the
                    // cached offset unverified so synchronized group sessions re-align/reanchor.
                    tos.unverified = true;
                }
                tos.pause_resume_epoch = tos.pause_resume_epoch.saturating_add(1);
                tos.resume_seq = tos.resume_seq.saturating_add(1);
            }
            self.shared.paused.store(false, Ordering::Release);
            Ok(())
        } else {
            let e = last_err.unwrap_or_else(|| "control client not connected".to_string());
            set_last_error(&self.shared, &e);
            Err(e)
        }
    }

    pub fn set_volume(&self, volume: u32) -> Result<(), String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())
            .and_then(|c| c.set_volume(volume))
            .map_err(|e| {
                set_last_error(&self.shared, &e);
                e
            })
    }

    pub fn set_media_info(&self, source_name: &str, volume: u32) -> Result<(), String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .send_set_media_info(source_name, volume)
    }

    pub fn send_media_metadata(
        &self,
        artist: &str,
        album: &str,
        title: &str,
        duration_ms: i32,
        source_name: &str,
        volume: u32,
    ) -> Result<(), String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .send_media_metadata(artist, album, title, duration_ms, source_name, volume)
    }

    pub fn set_timer_layout(&self, layout: TimerResponseLayout) {
        self.shared.timer_layout.store(layout as u32, Ordering::Release);
    }

    pub fn update_time_offset_us(&self, offset_us: u64) -> Result<(), String> {
        let _tx_guard = self
            .shared
            .rtsp_tx_lock
            .lock()
            .map_err(|_| "rtsp tx lock poisoned".to_string())?;
        let (outbound, prepared_cseq) = {
            let mut slot = self
                .shared
                .rtsp_session
                .lock()
                .map_err(|_| "rtsp session lock poisoned".to_string())?;
            let rtsp = slot.as_mut().ok_or_else(|| "no active RTSP session".to_string())?;
            let t = rtsp.prepare_runtime_time_offset(offset_us);
            if !t.accepted {
                return Err(t.note);
            }
            let cseq = rtsp.pending_runtime_time_offset_cseq();
            if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                tos.pending = true;
            }
            (t.outbound, cseq)
        };
        let mut any_bytes_written = false;
        for msg in outbound {
            match write_all_locked_counted(&self.shared, &msg) {
                WriteLockedOutcome::Ok => {
                    any_bytes_written = true;
                }
                WriteLockedOutcome::ZeroBytesWritten => {
                    if let Ok(mut slot) = self.shared.rtsp_session.lock() {
                        if let Some(rtsp) = slot.as_mut() {
                            if let Some(cseq) = prepared_cseq {
                                rtsp.rollback_runtime_time_offset(cseq);
                            }
                        }
                        let still_pending = slot
                            .as_ref()
                            .is_some_and(|rtsp| rtsp.runtime_time_offset_pending());
                        if any_bytes_written {
                            slot.take();
                            self.shared.state.store(EngineState::Error as u8, Ordering::Release);
                            if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                                tos.pending = false;
                            }
                        } else if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                            tos.pending = still_pending;
                        }
                    }
                    return Err("failed to write runtime TIME_OFFSET".to_string());
                }
                WriteLockedOutcome::PartialOrError => {
                    set_last_error(&self.shared, "partial write failure on runtime TIME_OFFSET");
                    if let Ok(mut slot) = self.shared.rtsp_session.lock() {
                        if let Some(rtsp) = slot.as_mut() {
                            if let Some(cseq) = prepared_cseq {
                                rtsp.rollback_runtime_time_offset(cseq);
                            }
                        }
                        slot.take();
                    }
                    self.shared.state.store(EngineState::Error as u8, Ordering::Release);
                    if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                        tos.pending = false;
                    }
                    return Err("partial write failure on runtime TIME_OFFSET".to_string());
                }
            }
        }
        if let Ok(mut slot) = self.shared.rtsp_session.lock() {
            if let Some(rtsp) = slot.as_mut() {
                let prev_ack_count = rtsp.time_offset_ack_count();
                let _ = rtsp.mark_runtime_time_offset_sent();
                let ack_count = rtsp.time_offset_ack_count();
                let still_pending = rtsp.runtime_time_offset_pending();
                if let Ok(mut tos) = self.shared.time_offset_state.lock() {
                    if ack_count > prev_ack_count {
                        if let Some(confirmed) = rtsp.time_offset_us() {
                            tos.committed_time_offset_us = confirmed;
                            tos.unverified = false;
                            tos.commit_seq = tos.commit_seq.saturating_add(1);
                        }
                    }
                    tos.pending = still_pending;
                }
            }
        }
        Ok(())
    }

    /// Monotonically increasing sequence number incremented each time the receiver
    /// acknowledges an initial, runtime, or PLAY-trigger `TIME_OFFSET` with RTSP `200 OK`.
    pub fn time_offset_commit_seq(&self) -> u64 {
        self.media_sender().time_offset_snapshot().commit_seq
    }

    /// Returns `true` while a runtime `TIME_OFFSET` or `SET_PARAMETER PLAY (wfd_timeoffset)`
    /// request is awaiting a real RTSP `200 OK` acknowledgement from the receiver.
    pub fn is_time_offset_pending(&self) -> bool {
        self.media_sender().time_offset_snapshot().pending
    }

    /// Returns `true` while a `SET_PARAMETER PLAY` trigger (with or without `wfd_timeoffset`)
    /// is awaiting an RTSP response from the receiver.
    pub fn is_play_pending(&self) -> bool {
        self.media_sender().time_offset_snapshot().play_pending
    }

    /// Returns `true` if the most recent `SET_PARAMETER PLAY` trigger was rejected by the
    /// receiver (e.g. `455 Method Not Valid`) and no subsequent `PLAY 200 OK` has been received.
    pub fn is_play_rejected(&self) -> bool {
        self.media_sender().time_offset_snapshot().play_rejected
    }

    /// Monotonically increasing sequence number incremented each time a `SET_PARAMETER PLAY`
    /// trigger is acknowledged by the receiver with RTSP `200 OK`.
    pub fn play_ack_seq(&self) -> u64 {
        self.media_sender().time_offset_snapshot().play_ack_seq
    }

    /// Waits (outside any group lock) until a `SET_PARAMETER PLAY` trigger is acknowledged with
    /// RTSP `200 OK` (`play_ack_seq > after_play_seq`). Overflow-safe for any `Duration`.
    pub fn wait_for_play_ack(&self, after_play_seq: u64, timeout: Duration) -> Result<(), String> {
        let start = std::time::Instant::now();
        loop {
            let snap = self.media_sender().time_offset_snapshot();
            if snap.play_ack_seq > after_play_seq && !snap.play_pending && !snap.play_rejected {
                return Ok(());
            }
            let st = self.shared.state.load(Ordering::Acquire);
            if st != EngineState::Streaming as u8 || self.shared.stop.load(Ordering::Acquire) {
                let err = self.last_error();
                return Err(if err.is_empty() {
                    "engine stopped while awaiting PLAY ack".to_string()
                } else {
                    err
                });
            }
            if snap.play_rejected && !snap.play_pending {
                return Err("PLAY trigger was rejected by receiver".to_string());
            }
            if !snap.play_pending && snap.play_ack_seq <= after_play_seq {
                return Err("PLAY trigger is not pending".to_string());
            }
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Err("timed out waiting for PLAY ack".to_string());
            }
            let remaining = timeout.saturating_sub(elapsed);
            thread::sleep(remaining.min(Duration::from_millis(2)));
        }
    }

    /// Waits (outside any group lock) until the receiver acknowledges a `TIME_OFFSET`
    /// with `commit_seq > after_seq`, returning the confirmed `committed_time_offset_us`.
    /// Overflow-safe for any `Duration` including `Duration::ZERO` and `Duration::MAX`.
    pub fn wait_for_time_offset_ack(
        &self,
        after_seq: u64,
        timeout: Duration,
    ) -> Result<u64, String> {
        let start = std::time::Instant::now();
        loop {
            let snap = self.media_sender().time_offset_snapshot();
            if snap.commit_seq > after_seq && !snap.pending {
                return Ok(snap.committed_time_offset_us);
            }
            let st = self.shared.state.load(Ordering::Acquire);
            if st != EngineState::Streaming as u8 || self.shared.stop.load(Ordering::Acquire) {
                let err = self.last_error();
                return Err(if err.is_empty() {
                    "engine stopped while awaiting TIME_OFFSET ack".to_string()
                } else {
                    err
                });
            }
            if !snap.pending && snap.commit_seq <= after_seq {
                return Err("TIME_OFFSET request was rejected or not pending".to_string());
            }
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Err("timed out waiting for TIME_OFFSET ack".to_string());
            }
            let remaining = timeout.saturating_sub(elapsed);
            thread::sleep(remaining.min(Duration::from_millis(2)));
        }
    }

    /// Returns `(committed_time_offset_us, last_pts_us, clock_now_us)` for host-side
    /// local + speaker time-aligned playback.
    pub fn clock_anchor(&self) -> (u64, u64, u64) {
        let snap = self.media_sender().time_offset_snapshot();
        (
            snap.committed_time_offset_us,
            self.shared.last_pts_us.load(Ordering::Acquire),
            monotonic_us(),
        )
    }

    pub fn set_playback_delay_us(&self, delay_us: u64) -> Result<(), String> {
        self.shared.playback_delay_us.store(delay_us, Ordering::Release);
        let effective_offset = if delay_us == 0 {
            0
        } else if delay_us < 60_000_000 {
            let last_pts = self.shared.last_pts_us.load(Ordering::Acquire);
            monotonic_us().saturating_add(delay_us).saturating_sub(last_pts)
        } else {
            delay_us
        };
        self.update_time_offset_us(effective_offset)
    }

    pub fn enable_control_safety(
        &self,
        key: [u8; AES_BLOCK_LEN],
        encrypt_iv: [u8; AES_BLOCK_LEN],
        decrypt_iv: [u8; AES_BLOCK_LEN],
    ) -> Result<(), String> {
        self.control_client
            .as_ref()
            .ok_or_else(|| "control client not connected".to_string())?
            .enable_safety_cipher(key, encrypt_iv, decrypt_iv)
    }

    pub fn set_media_encryption_enabled(&self, enabled: bool) {
        self.shared.enable_media_encryption.store(enabled, Ordering::Release);
    }

    pub fn set_aac_eld_supported(&self, enabled: bool) {
        self.shared.host_supports_aac_eld.store(enabled, Ordering::Release);
    }

    pub fn enable_audio_cipher(
        &self,
        key: [u8; AES_BLOCK_LEN],
        iv: [u8; AES_BLOCK_LEN],
    ) -> Result<(), String> {
        let mut slot = self
            .shared
            .audio_cipher
            .lock()
            .map_err(|_| "audio cipher lock poisoned".to_string())?;
        *slot = Some(AudioAccessUnitCipher::new(key, iv));
        self.shared.media_encrypted.store(1, Ordering::Release);
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn inject_next_rtsp_write_fault(&self, partial: bool) {
        self.shared
            .test_write_fault_mode
            .store(if partial { 2 } else { 1 }, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_pre_stream_lock_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.shared.test_pre_stream_lock_hook.lock().unwrap() = hook;
    }

    #[cfg(test)]
    pub(crate) fn set_in_stream_lock_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.shared.test_in_stream_lock_hook.lock().unwrap() = hook;
    }

    #[cfg(test)]
    pub(crate) fn set_before_rtsp_write_hook(&self, hook: Option<Arc<dyn Fn() + Send + Sync>>) {
        *self.shared.test_before_rtsp_write_hook.lock().unwrap() = hook;
    }

    #[cfg(test)]
    pub(crate) fn lock_stream_for_test(&self) -> std::sync::MutexGuard<'_, Option<TcpStream>> {
        self.shared.stream.lock().unwrap()
    }

    #[cfg(test)]
    pub(crate) fn pcr_counter_for_test(&self) -> u64 {
        self.shared.pcr_counter.load(Ordering::Acquire)
    }

    pub fn is_paused(&self) -> bool {
        self.control_client.as_ref().map(|c| c.is_paused()).unwrap_or(false)
    }

    pub fn last_volume(&self) -> Option<u32> {
        self.control_client.as_ref().and_then(|c| c.last_volume())
    }

    pub fn stop(&mut self) {
        if let Some(mut client) = self.control_client.take() {
            client.close();
        }
        self.shared.stop.store(true, Ordering::Release);
        if let Ok(mut slot) = self.shared.stream.lock() {
            if let Some(s) = slot.take() {
                let _ = s.shutdown(std::net::Shutdown::Both);
            }
        }
        if let Some(h) = self.control_thread.take() {
            let _ = h.join();
        }
        if let Some(h) = self.timer_thread.take() {
            let _ = h.join();
        }
        self.shared.state.store(EngineState::Stopped as u8, Ordering::Release);
    }
}

impl Drop for MiPlayStreamEngine {
    fn drop(&mut self) {
        self.stop();
    }
}

fn set_last_error(shared: &SharedState, msg: &str) {
    if let Ok(mut slot) = shared.last_error.lock() {
        slot.clear();
        slot.push_str(msg);
    }
}

fn set_last_error_if_empty(shared: &SharedState, msg: &str) {
    if let Ok(mut slot) = shared.last_error.lock() {
        if slot.is_empty() {
            slot.push_str(msg);
        }
    }
}

enum WriteLockedOutcome {
    Ok,
    ZeroBytesWritten,
    PartialOrError,
}

fn write_all_nonblocking_counted(
    stream: &mut TcpStream,
    data: &[u8],
    timeout: Duration,
) -> Result<(), (usize, std::io::Error)> {
    let deadline = std::time::Instant::now() + timeout;
    let mut written = 0usize;
    while written < data.len() {
        match stream.write(&data[written..]) {
            Ok(0) => {
                return Err((
                    written,
                    std::io::Error::new(ErrorKind::WriteZero, "stream closed"),
                ))
            }
            Ok(n) => written += n,
            Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                if std::time::Instant::now() >= deadline {
                    return Err((
                        written,
                        std::io::Error::new(ErrorKind::TimedOut, "TCP write timed out"),
                    ));
                }
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err((written, e)),
        }
    }
    Ok(())
}

fn write_all_nonblocking(
    stream: &mut TcpStream,
    data: &[u8],
    timeout: Duration,
) -> std::io::Result<()> {
    write_all_nonblocking_counted(stream, data, timeout).map_err(|(_, e)| e)
}

fn write_all_locked_counted(shared: &SharedState, bytes: &[u8]) -> WriteLockedOutcome {
    #[cfg(test)]
    {
        let hook = shared
            .test_before_rtsp_write_hook
            .lock()
            .ok()
            .and_then(|mut slot| slot.take());
        if let Some(f) = hook {
            f();
        }
        let fault = shared.test_write_fault_mode.swap(0, Ordering::AcqRel);
        if fault == 1 {
            return WriteLockedOutcome::ZeroBytesWritten;
        } else if fault == 2 {
            return WriteLockedOutcome::PartialOrError;
        }
    }
    if let Ok(mut slot) = shared.stream.lock() {
        if let Some(s) = slot.as_mut() {
            return match write_all_nonblocking_counted(s, bytes, Duration::from_secs(5)) {
                Ok(()) => WriteLockedOutcome::Ok,
                Err((0, _)) => WriteLockedOutcome::ZeroBytesWritten,
                Err(_) => WriteLockedOutcome::PartialOrError,
            };
        }
    }
    WriteLockedOutcome::ZeroBytesWritten
}

fn write_all_locked(shared: &SharedState, bytes: &[u8]) -> bool {
    matches!(write_all_locked_counted(shared, bytes), WriteLockedOutcome::Ok)
}

/// Returns the shared monotonic clock timestamp in microseconds used by
/// `MiPlayStreamEngine` (`TIME_OFFSET` / Timer T2/T3 / PCR) and `PlayoutTimeline`.
pub fn monotonic_clock_us() -> u64 {
    monotonic_us()
}

pub(crate) fn monotonic_us() -> u64 {
    use std::sync::OnceLock;
    use std::time::Instant;
    // Use a non-zero epoch offset (1000 s) so TIME_OFFSET / Timer T2/T3 / PCR
    // resemble CLOCK_MONOTONIC values and avoid small-value edge cases on receivers.
    const MONOTONIC_EPOCH_US: u64 = 1_000_000_000;
    static START: OnceLock<Instant> = OnceLock::new();
    MONOTONIC_EPOCH_US.saturating_add(START.get_or_init(Instant::now).elapsed().as_micros() as u64)
}

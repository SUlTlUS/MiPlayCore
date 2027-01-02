//! Group session aligned with HyperOS 2.0 `mirror::MultiMirrorDisplay`
//! and `mirror::audioSender::WritePacket` (`IsFirstWrite()` 1-second replay),
//! extended with an opt-in unified playout timeline and gated out-of-lock
//! `TIME_OFFSET` reanchor protocol for dynamic late-join, pause/resume, and failover.

use crate::audio_formats::AudioEncodeType;
use crate::history::{AudioHistoryBuffer, HistoryPacket};
use crate::session::{
    monotonic_us, DispatchGateGuard, EngineState, MediaSender, MiPlayEngineStats,
    MiPlayStreamEngine, SyncLpcmMeta, TimeOffsetSnapshot,
};
use crate::timeline::{
    PlayoutAnchor, PlayoutAnchorResolution, PlayoutTimeline, SourceFrameMeta, TimelineError,
    DEFAULT_TIMELINE_RING_CAPACITY, MAX_SAFE_PTS_US,
};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

/// Process-wide strictly monotonic attachment identity so detaching an engine from Group A
/// and attaching it to a newly created Group B can never reuse the same `attach_token`.
static GLOBAL_ATTACH_TOKEN: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct Route {
    channel: u32,
    codec: AudioEncodeType,
    rate: u32,
    v2: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
struct RouteSyncState {
    route: Route,
    source_epoch: u64,
    accepted_end_sample: u64,
}

/// Host-executable `TIME_OFFSET` reanchor plan emitted when a member cannot align
/// to the shared playout deadline `T(s)` via PTS adjustment alone.
///
/// The host must execute `engine.update_time_offset_us(plan.required_time_offset_us)`
/// **outside** any lock protecting `MiPlayGroupSession`, wait for the receiver's RTSP `200 OK`
/// acknowledgement (for example via `engine.wait_for_time_offset_ack(plan.base_commit_seq, ...)`),
/// and then report the outcome via [`MiPlayGroupSession::confirm_member_reanchor`] or
/// [`MiPlayGroupSession::abort_member_reanchor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReanchorPlan {
    pub member_id: u64,
    pub attach_token: u64,
    pub generation: u64,
    pub required_time_offset_us: u64,
    pub target_pts_us: u64,
    pub anchor_source_sample: u64,
    pub source_epoch: u64,
    pub target_playout_us: u64,
    /// Engine `time_offset_commit_seq` observed when this plan was created.
    /// Confirmation requires a real receiver RTSP `200 OK` ACK advancing `commit_seq > base_commit_seq`.
    pub base_commit_seq: u64,
    /// Engine `resume_seq` observed when this plan was created.
    pub base_resume_seq: u64,
    /// Engine `pause_resume_epoch` observed when this plan was created.
    pub base_pause_epoch: u64,
}

/// Per-member synchronization state within [`MiPlayGroupSession`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberSyncState {
    /// Synchronized timeline disabled (0 ms direct pass-through).
    Unsynchronized,
    /// Aligned to shared playout timeline: `O_member + P_member ≈ T(s)`.
    Aligned,
    /// Pending first-frame (or post-resume / post-epoch) alignment verification.
    NeedsAlignment,
    /// GATED: media dispatch to this member is strictly suppressed while waiting for
    /// out-of-lock `TIME_OFFSET` update and confirmation of this exact `ReanchorPlan`.
    PendingReanchor(ReanchorPlan),
    /// Reanchor failed or was aborted (e.g. RTSP control I/O failure). Media dispatch
    /// stays safely suppressed without affecting other members until explicitly recovered.
    ReanchorFailed { last_generation: u64 },
}

/// Reason a synchronized broadcast did not fan out media to the route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncDropReason {
    /// Submitting member is currently paused.
    ProducerPaused,
    /// Another active primary producer on the same route is still live.
    BackupSuppressed,
    /// Source sample interval overlapped or preceded the route's accepted monotonic boundary.
    OverlappingOrStaleInterval,
}

/// Result of [`MiPlayGroupSession::broadcast_live_synced`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncBroadcastReport {
    /// Number of members whose bounded media queue accepted this frame.
    pub delivered: usize,
    /// Number of members suppressed because they are gated (`PendingReanchor` / `ReanchorFailed`).
    pub suppressed_gated: usize,
    /// Number of active aligned members whose bounded media queue was full (`try_send` dropped).
    pub dropped_queue_full: usize,
    /// Non-zero when the accepted frame followed a source sample gap on this route.
    pub gap_samples: u64,
    /// Set when the submission was skipped/dropped before fan-out.
    pub dropped_reason: Option<SyncDropReason>,
    /// Committed playout anchor when at least one member dispatched media in synchronized mode.
    pub timeline_anchor: Option<PlayoutAnchor>,
    /// Newly issued reanchor plans for members that entered `PendingReanchor` on this frame.
    pub reanchor_plans: Vec<ReanchorPlan>,
}

struct MemberDispatchGate {
    /// Whether this member is currently operating in synchronized timeline mode.
    synchronized: Arc<AtomicBool>,
    /// Strictly monotonic invalidation generation checked by the worker thread (and again
    /// inside `send_ts_with_builder` under `shared.stream` lock). Never reset to `0`, so
    /// toggling `disable -> enable` can never reuse a prior generation.
    media_gen: Arc<AtomicU64>,
    /// Closed (`true`) while gated (`NeedsAlignment`, `PendingReanchor`, `ReanchorFailed`,
    /// pending ACK, `PLAY` NACK, or paused). Synchronized members start closed until aligned.
    gated: Arc<AtomicBool>,
}

impl MemberDispatchGate {
    fn new(synchronized: bool) -> Self {
        Self {
            synchronized: Arc::new(AtomicBool::new(synchronized)),
            media_gen: Arc::new(AtomicU64::new(1)),
            gated: Arc::new(AtomicBool::new(synchronized)),
        }
    }

    fn guard_for(
        &self,
        attach_token: u64,
        expected_synchronized: bool,
        expected_gen: u64,
        expected_commit_seq: u64,
        expected_pause_epoch: u64,
    ) -> DispatchGateGuard {
        DispatchGateGuard {
            attach_token,
            synchronized: Arc::clone(&self.synchronized),
            gated: Arc::clone(&self.gated),
            media_gen: Arc::clone(&self.media_gen),
            expected_synchronized,
            expected_gen,
            expected_commit_seq,
            expected_pause_epoch,
        }
    }

    fn is_synchronized(&self) -> bool {
        self.synchronized.load(Ordering::Acquire)
    }

    fn is_gated(&self) -> bool {
        self.gated.load(Ordering::Acquire)
    }

    fn current_gen(&self) -> u64 {
        self.media_gen.load(Ordering::Acquire)
    }

    fn bump_gen(&self) -> u64 {
        let mut prev = self.media_gen.load(Ordering::Acquire);
        loop {
            let next = prev.wrapping_add(1).max(1);
            match self.media_gen.compare_exchange_weak(
                prev,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return next,
                Err(actual) => prev = actual,
            }
        }
    }

    fn set_synchronized_closed(&self) {
        self.gated.store(true, Ordering::Release);
        self.synchronized.store(true, Ordering::Release);
        let _ = self.bump_gen();
    }

    fn set_unsynchronized(&self) {
        if self.synchronized.swap(false, Ordering::AcqRel) {
            let _ = self.bump_gen();
        }
        self.gated.store(false, Ordering::Release);
    }

    fn close_and_invalidate(&self) {
        self.gated.store(true, Ordering::Release);
        let _ = self.bump_gen();
    }

    fn open_fresh_gen(&self) -> u64 {
        let gen = self.bump_gen();
        self.gated.store(false, Ordering::Release);
        gen
    }
}

struct QueuedFrame {
    bytes: Arc<[u8]>,
    pts: u64,
    synchronized: bool,
    media_gen: u64,
    commit_seq: u64,
    pause_epoch: u64,
    sync_lpcm: Option<SyncLpcmMeta>,
}

struct LiveMember {
    id: u64,
    attach_token: u64,
    route: Route,
    media: MediaSender,
    gate: Arc<MemberDispatchGate>,
    queue: mpsc::SyncSender<QueuedFrame>,
    worker: std::thread::JoinHandle<()>,
    last_broadcast: Option<Instant>,
    // A late joiner's TIME_OFFSET is relative to its own pre-warmed stream.
    next_pts: u64,
    last_source: Option<(u64, u64, u64)>,
    // Isolated state for private latency probes so probe drops/jumps never pollute public `next_pts`,
    // while `private_last_wire_pts` tracks the highest actual wire PTS emitted by a private probe so
    // neither public entry (`broadcast_live_synced` or `broadcast_live`) can ever rewind wire PTS.
    private_next_pts: u64,
    private_last_wire_pts: u64,
    private_last_source: Option<(u64, u64, u64)>,
    private: bool,
    observed_time_offset_us: u64,
    observed_commit_seq: u64,
    observed_resume_seq: u64,
    observed_pause_epoch: u64,
    sync_state: MemberSyncState,
}

impl LiveMember {
    fn close(self) {
        // In 0 ms unsynchronized pass-through mode, preserve `c5e3bd6` graceful drain semantics
        // by dropping `queue` without closing the gate so active queued frames finish flushing.
        if self.gate.is_synchronized() {
            self.gate.close_and_invalidate();
        }
        drop(self.queue);
        let _ = self.worker.join();
    }

    fn preview_target_pts(&self, source: u64, pts: u64) -> u64 {
        match self.last_source {
            Some((id, input, output)) if id == source && pts > input =>
                output.saturating_add(pts - input).max(self.next_pts),
            _ => self.next_pts,
        }
    }

    fn commit_target_pts(&mut self, source: u64, input_pts: u64, output_pts: u64, duration: u64) {
        self.last_source = Some((source, input_pts, output_pts));
        self.next_pts = output_pts.saturating_add(duration);
    }

    fn is_synced_dispatchable(&self, snap: &TimeOffsetSnapshot) -> bool {
        self.sync_state == MemberSyncState::Aligned
            && !self.gate.is_gated()
            && !snap.pending
            && !snap.play_pending
            && !snap.unverified
            && !snap.play_rejected
            && snap.committed_time_offset_us > 0
            && snap.commit_seq == self.observed_commit_seq
            && snap.resume_seq == self.observed_resume_seq
            && snap.pause_resume_epoch == self.observed_pause_epoch
    }
}

struct HubMember {
    id: u64,
    engine: MiPlayStreamEngine,
    first_write_done: bool,
}

pub struct MiPlayGroupSession {
    aac_history: AudioHistoryBuffer,
    lpcm_history: AudioHistoryBuffer,
    members: Vec<HubMember>,
    live: Vec<LiveMember>,
    late_join_backfill_us: u64,
    timeline: PlayoutTimeline,
    route_sync_states: Vec<RouteSyncState>,
    next_reanchor_generation: u64,
}

impl Drop for MiPlayGroupSession {
    fn drop(&mut self) {
        for member in self.live.drain(..) {
            member.close();
        }
    }
}

impl Default for MiPlayGroupSession {
    fn default() -> Self {
        Self::new(250_000)
    }
}

fn direct_pts_if_valid(
    observed_time_offset_us: u64,
    target_playout_us: u64,
    min_pts_us: u64,
) -> Option<u64> {
    // TIME_OFFSET == 0 disables synchronized playout on MiPlay receivers and must reanchor.
    if observed_time_offset_us == 0 {
        return None;
    }
    let candidate = (target_playout_us as i128) - (observed_time_offset_us as i128);
    if candidate < (min_pts_us as i128) || candidate > (MAX_SAFE_PTS_US as i128) {
        return None;
    }
    Some(candidate as u64)
}

impl MiPlayGroupSession {
    pub fn new(late_join_backfill_us: u64) -> Self {
        Self {
            aac_history: AudioHistoryBuffer::default(),
            lpcm_history: AudioHistoryBuffer::default(),
            members: Vec::new(),
            live: Vec::new(),
            late_join_backfill_us,
            // Opt-in synchronized timeline: disabled (0 ms direct pass-through) by default.
            timeline: PlayoutTimeline::new(0),
            route_sync_states: Vec::new(),
            next_reanchor_generation: 0,
        }
    }

    fn alloc_reanchor_generation(&mut self) -> u64 {
        self.next_reanchor_generation = self.next_reanchor_generation.wrapping_add(1).max(1);
        self.next_reanchor_generation
    }

    fn alloc_attach_token() -> u64 {
        GLOBAL_ATTACH_TOKEN.fetch_add(1, Ordering::Relaxed)
    }

    /// Enables opt-in synchronized playout timeline mode with `playback_delay_us`.
    /// Passing `0` disables synchronized timeline mode (0 ms direct pass-through).
    pub fn enable_sync_timeline(&mut self, playback_delay_us: u64) {
        self.enable_sync_timeline_with_capacity(playback_delay_us, DEFAULT_TIMELINE_RING_CAPACITY);
    }

    /// Enables opt-in synchronized playout timeline mode with an explicit pre-allocated anchor
    /// ring capacity. Passing `playback_delay_us == 0` disables synchronized mode.
    pub fn enable_sync_timeline_with_capacity(
        &mut self,
        playback_delay_us: u64,
        ring_capacity: usize,
    ) {
        if playback_delay_us == 0 {
            self.disable_sync_timeline();
            return;
        }
        let target_cap = ring_capacity.max(1);
        // Idempotent no-op when already synchronized with the exact same configuration,
        // preserving active route overlap watermarks and member alignment states.
        if self.timeline.is_synchronized()
            && self.timeline.playback_delay_us() == playback_delay_us
            && self.timeline.capacity() == target_cap
        {
            return;
        }
        if self.timeline.capacity() != target_cap {
            self.timeline = PlayoutTimeline::with_capacity(playback_delay_us, target_cap);
        } else {
            self.timeline.set_playback_delay_us(playback_delay_us);
        }
        self.route_sync_states.clear();
        for member in &mut self.live {
            if matches!(member.sync_state, MemberSyncState::PendingReanchor(_)) {
                self.next_reanchor_generation = self.next_reanchor_generation.wrapping_add(1).max(1);
            }
            let snap = member.media.time_offset_snapshot();
            member.gate.set_synchronized_closed();
            member.observed_time_offset_us = snap.committed_time_offset_us;
            member.observed_commit_seq = snap.commit_seq;
            member.observed_resume_seq = snap.resume_seq;
            member.observed_pause_epoch = snap.pause_resume_epoch;
            member.sync_state = MemberSyncState::NeedsAlignment;
            member.last_source = None;
        }
    }

    /// Disables synchronized playout timeline mode and returns to 0 ms direct pass-through.
    /// Idempotent no-op when already in 0 ms pass-through so queued frames are never dropped.
    pub fn disable_sync_timeline(&mut self) {
        if !self.timeline.is_synchronized() {
            return;
        }
        self.timeline.set_playback_delay_us(0);
        self.route_sync_states.clear();
        for member in &mut self.live {
            if matches!(member.sync_state, MemberSyncState::PendingReanchor(_)) {
                self.next_reanchor_generation = self.next_reanchor_generation.wrapping_add(1).max(1);
            }
            member.gate.set_unsynchronized();
            member.sync_state = MemberSyncState::Unsynchronized;
        }
    }

    pub fn is_sync_timeline_enabled(&self) -> bool {
        self.timeline.is_synchronized()
    }

    pub fn timeline(&self) -> &PlayoutTimeline {
        &self.timeline
    }

    /// Resolves the committed playout anchor for `target_clock_us` (adjusted by `hw_delta_us`).
    pub fn resolve_playout_anchor(
        &self,
        target_clock_us: u64,
        hw_delta_us: i64,
    ) -> PlayoutAnchorResolution {
        self.timeline.resolve_playout_anchor(target_clock_us, hw_delta_us)
    }

    pub fn set_timeline_paused(&mut self, paused: bool) {
        self.timeline.set_paused(paused);
    }

    /// Explicitly advances to a strictly newer `source_epoch`, clearing retained anchors and
    /// route watermarks and invalidating any pending reanchors from older epochs.
    pub fn begin_sync_epoch(&mut self, source_epoch: u64) -> Result<(), TimelineError> {
        self.timeline.begin_epoch(source_epoch)?;
        self.route_sync_states.clear();
        self.invalidate_pending_reanchors_for_new_epoch(source_epoch);
        Ok(())
    }

    fn invalidate_pending_reanchors_for_new_epoch(&mut self, new_epoch: u64) {
        let mut invalidated = false;
        for member in &mut self.live {
            if let MemberSyncState::PendingReanchor(plan) = member.sync_state {
                if plan.source_epoch < new_epoch {
                    member.gate.close_and_invalidate();
                    member.sync_state = MemberSyncState::NeedsAlignment;
                    member.last_source = None;
                    invalidated = true;
                }
            } else if matches!(member.sync_state, MemberSyncState::Aligned) {
                let _ = member.gate.bump_gen();
            }
        }
        if invalidated {
            let _ = self.alloc_reanchor_generation();
        }
    }

    /// Returns the monotonic attach token uniquely identifying the current attachment of `id`.
    pub fn member_attach_token(&self, id: u64) -> Option<u64> {
        self.live.iter().find(|m| m.id == id).map(|m| m.attach_token)
    }

    /// Returns the live committed `TIME_OFFSET` directly observed from a member's `MediaSender`.
    pub fn member_time_offset_us(&self, id: u64) -> Option<u64> {
        self.live
            .iter()
            .find(|m| m.id == id)
            .map(|m| m.media.committed_time_offset_us())
    }

    /// Returns the last `TIME_OFFSET` confirmed/observed during alignment for a live member.
    pub fn member_observed_time_offset_us(&self, id: u64) -> Option<u64> {
        self.live
            .iter()
            .find(|m| m.id == id)
            .map(|m| m.observed_time_offset_us)
    }

    /// Returns the latest PTS written by a live member's `MediaSender`.
    pub fn member_last_pts_us(&self, id: u64) -> Option<u64> {
        self.live
            .iter()
            .find(|m| m.id == id)
            .map(|m| m.media.last_pts_us())
    }

    /// Returns the next monotonic PTS floor tracked for a live member.
    pub fn member_next_pts_us(&self, id: u64) -> Option<u64> {
        self.live.iter().find(|m| m.id == id).map(|m| m.next_pts)
    }

    /// Returns a live member's current synchronization state.
    pub fn member_sync_state(&self, id: u64) -> Option<MemberSyncState> {
        self.live.iter().find(|m| m.id == id).map(|m| m.sync_state)
    }

    /// Returns the active pending [`ReanchorPlan`] for `id`, if it is currently gated and valid
    /// against the member's current attachment token, pause/resume epoch, and timeline epoch.
    pub fn pending_reanchor(&self, id: u64) -> Option<ReanchorPlan> {
        let member = self.live.iter().find(|m| m.id == id)?;
        let MemberSyncState::PendingReanchor(plan) = member.sync_state else {
            return None;
        };
        let snap = member.media.time_offset_snapshot();
        if member.attach_token != plan.attach_token
            || snap.resume_seq != plan.base_resume_seq
            || snap.pause_resume_epoch != plan.base_pause_epoch
            || self
                .timeline
                .current_epoch()
                .is_some_and(|cur| plan.source_epoch < cur)
        {
            return None;
        }
        Some(plan)
    }

    /// Shared lifecycle validation for `plan_member_alignment`, `confirm_member_reanchor`,
    /// `abort_member_reanchor`, and `broadcast_live_synced`: detects out-of-band pause/resume,
    /// attachment replacement, or epoch advancement and transitions stale `PendingReanchor` /
    /// `Aligned` states cleanly to `NeedsAlignment` without polluting `ReanchorFailed`.
    fn refresh_member_sync_lifecycle(&mut self, idx: usize) -> TimeOffsetSnapshot {
        let snap = self.live[idx].media.time_offset_snapshot();
        let pause_changed = snap.resume_seq != self.live[idx].observed_resume_seq
            || snap.pause_resume_epoch != self.live[idx].observed_pause_epoch;
        if pause_changed {
            self.live[idx].observed_resume_seq = snap.resume_seq;
            self.live[idx].observed_pause_epoch = snap.pause_resume_epoch;
            self.live[idx].last_source = None;
            if self.timeline.is_synchronized() {
                self.live[idx].gate.close_and_invalidate();
                match self.live[idx].sync_state {
                    MemberSyncState::Aligned => {
                        self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
                    }
                    MemberSyncState::PendingReanchor(_) => {
                        let _ = self.alloc_reanchor_generation();
                        self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
                    }
                    _ => {}
                }
            }
        }
        if let MemberSyncState::PendingReanchor(plan) = self.live[idx].sync_state {
            let stale_plan = self.live[idx].attach_token != plan.attach_token
                || snap.resume_seq != plan.base_resume_seq
                || snap.pause_resume_epoch != plan.base_pause_epoch
                || self
                    .timeline
                    .current_epoch()
                    .is_some_and(|cur| plan.source_epoch < cur);
            if stale_plan {
                self.live[idx].observed_resume_seq = snap.resume_seq;
                self.live[idx].observed_pause_epoch = snap.pause_resume_epoch;
                self.live[idx].last_source = None;
                self.live[idx].gate.close_and_invalidate();
                let _ = self.alloc_reanchor_generation();
                self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            }
        }
        snap
    }

    /// Attach a negotiated, pre-warmed stream. The host retains control ownership.
    /// Each channel/format has one producer. Other inputs stay hot for failover.
    pub fn attach_live(
        &mut self,
        id: u64,
        channel: u32,
        engine: &MiPlayStreamEngine,
        first_pts_us: u64,
    ) -> Result<(), &'static str> {
        let (attach_token, route, media) =
            self.attach_live_inner(id, channel, engine, first_pts_us)?;
        // Commit engine-level ownership ONLY after all fallible validation and worker creation
        // succeeded, right before returning `Ok(())`.
        media.claim_live_attach_token(
            attach_token,
            self.timeline.is_synchronized() && route.codec == AudioEncodeType::Lpcm,
        );
        Ok(())
    }

    fn attach_live_inner(
        &mut self,
        id: u64,
        channel: u32,
        engine: &MiPlayStreamEngine,
        first_pts_us: u64,
    ) -> Result<(u64, Route, MediaSender), &'static str> {
        if self.live.iter().any(|m| m.id == id) || self.members.iter().any(|m| m.id == id) {
            return Err("duplicate member");
        }
        let stats = engine.stats();
        if stats.state != EngineState::Streaming as u32 || stats.negotiated_sample_rate == 0 {
            return Err("not streaming");
        }
        let codec = match AudioEncodeType::from_u32(stats.negotiated_encode_type) {
            Some(c @ (AudioEncodeType::Aac | AudioEncodeType::AacEld | AudioEncodeType::Lpcm)) => c,
            _ => return Err("unsupported live codec"),
        };
        let rate = stats.negotiated_sample_rate;
        let route = Route { channel, codec, rate, v2: stats.negotiated_use_v2 != 0 };
        let media = engine.media_sender();
        let snap = media.time_offset_snapshot();
        let synchronized = self.timeline.is_synchronized();
        let attach_token = Self::alloc_attach_token();
        let gate = Arc::new(MemberDispatchGate::new(synchronized));
        let gate_rx = Arc::clone(&gate);
        let output = media.clone();
        let (queue, rx) = mpsc::sync_channel::<QueuedFrame>(3);
        let worker = std::thread::Builder::new()
            .name(format!("miplay-{id}"))
            .spawn(move || {
                while let Ok(frame) = rx.recv() {
                    let guard = gate_rx.guard_for(
                        attach_token,
                        frame.synchronized,
                        frame.media_gen,
                        frame.commit_seq,
                        frame.pause_epoch,
                    );
                    if !guard.allows_dispatch(&output) {
                        continue;
                    }
                    let result = match codec {
                        AudioEncodeType::Aac => {
                            output.push_adts_guarded(&frame.bytes, frame.pts, Some(&guard))
                        }
                        AudioEncodeType::AacEld => output.push_aac_eld_guarded(
                            &frame.bytes,
                            rate,
                            frame.pts,
                            Some(&guard),
                        ),
                        AudioEncodeType::Lpcm => output.push_pcm16_guarded(
                            &frame.bytes,
                            rate,
                            frame.pts,
                            Some(&guard),
                            frame.sync_lpcm,
                        ),
                        _ => unreachable!(),
                    };
                    if result.is_err() {
                        break;
                    }
                }
                if codec == AudioEncodeType::Lpcm && gate_rx.is_synchronized() {
                    output.clear_lpcm_pending_for_attach(attach_token);
                }
            })
            .map_err(|_| "cannot start media worker")?;
        let sync_state = if synchronized {
            MemberSyncState::NeedsAlignment
        } else {
            MemberSyncState::Unsynchronized
        };
        let media_ret = media.clone();
        self.live.push(LiveMember {
            id,
            attach_token,
            route,
            media,
            gate,
            queue,
            worker,
            last_broadcast: None,
            next_pts: first_pts_us,
            last_source: None,
            private_next_pts: first_pts_us,
            private_last_wire_pts: first_pts_us,
            private_last_source: None,
            private: false,
            observed_time_offset_us: snap.committed_time_offset_us,
            observed_commit_seq: snap.commit_seq,
            observed_resume_seq: snap.resume_seq,
            observed_pause_epoch: snap.pause_resume_epoch,
            sync_state,
        });
        Ok((attach_token, route, media_ret))
    }

    /// Attaches a live stream and immediately evaluates alignment against the active
    /// synchronized timeline (never performing RTSP I/O under the group lock).
    ///
    /// Returns `Ok(Some(plan))` if the member requires an out-of-lock `TIME_OFFSET` reanchor
    /// (in which case the member is already gated in [`MemberSyncState::PendingReanchor`]),
    /// or `Ok(None)` if it can align via PTS directly (or no epoch is anchored yet / sync disabled).
    ///
    /// If alignment validation fails (`Err`), rolls back the freshly created worker WITHOUT
    /// stealing `active_live_attach_token` or modifying `lpcm_pending` of any prior group.
    pub fn attach_live_synced(
        &mut self,
        id: u64,
        channel: u32,
        engine: &MiPlayStreamEngine,
        first_pts_us: u64,
    ) -> Result<Option<ReanchorPlan>, &'static str> {
        let (attach_token, route, media) =
            self.attach_live_inner(id, channel, engine, first_pts_us)?;
        if !self.timeline.is_synchronized() {
            media.claim_live_attach_token(attach_token, false);
            return Ok(None);
        }
        match self.plan_member_alignment(id) {
            Ok(plan) => {
                // Commit engine-level ownership ONLY after alignment validation succeeded!
                media.claim_live_attach_token(attach_token, route.codec == AudioEncodeType::Lpcm);
                Ok(plan)
            }
            Err(e) => {
                // Roll back the freshly attached member without touching prior engine ownership.
                let _ = self.detach_live(id);
                Err(e)
            }
        }
    }

    /// Proactively evaluates whether live member `id` can align via PTS alone or requires an
    /// out-of-lock `TIME_OFFSET` reanchor against the current epoch's latest sample frontier.
    ///
    /// Calling this on a member already in `PendingReanchor` is idempotent and returns the
    /// existing plan without bumping its generation.
    pub fn plan_member_alignment(&mut self, id: u64) -> Result<Option<ReanchorPlan>, &'static str> {
        if !self.timeline.is_synchronized() {
            return Ok(None);
        }
        let idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        if self.live[idx].worker.is_finished() {
            return Err("media worker stopped");
        }
        if !self.live[idx].media.streaming() {
            return Err("member disconnected");
        }
        if !self.live[idx].media.active() {
            self.mark_member_inactive_sync(idx);
            return Err("member paused");
        }
        let snap = self.refresh_member_sync_lifecycle(idx);
        match self.live[idx].sync_state {
            MemberSyncState::PendingReanchor(existing) => return Ok(Some(existing)),
            MemberSyncState::ReanchorFailed { .. } => {
                return Err("member reanchor failed; call retry_member_alignment first");
            }
            _ => {}
        }

        let Some(epoch) = self.timeline.epoch_anchor() else {
            self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            return Ok(None);
        };

        let route = self.live[idx].route;
        let route_frontier = self
            .route_sync_states
            .iter()
            .find(|rs| rs.route == route && rs.source_epoch == epoch.source_epoch)
            .map(|rs| rs.accepted_end_sample);
        let ref_sample = route_frontier
            .or_else(|| self.timeline.latest_end_sample())
            .unwrap_or(epoch.anchor_sample);
        let target_playout_us = epoch
            .target_playout_us_for_sample(ref_sample)
            .map_err(TimelineError::as_str)?;

        if snap.pending {
            self.live[idx].gate.close_and_invalidate();
            if matches!(self.live[idx].sync_state, MemberSyncState::Aligned) {
                self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            }
            return Err("runtime TIME_OFFSET acknowledgement still pending");
        }
        if snap.play_pending {
            self.live[idx].gate.close_and_invalidate();
            if matches!(self.live[idx].sync_state, MemberSyncState::Aligned) {
                self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            }
            return Err("PLAY trigger acknowledgement still pending");
        }
        if snap.play_rejected {
            self.live[idx].gate.close_and_invalidate();
            if matches!(self.live[idx].sync_state, MemberSyncState::Aligned) {
                self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            }
            return Err("PLAY trigger rejected by receiver; resume must succeed first");
        }
        let next_pts = self.live[idx]
            .next_pts
            .max(self.live[idx].private_last_wire_pts);
        if !snap.unverified
            && direct_pts_if_valid(snap.committed_time_offset_us, target_playout_us, next_pts)
                .is_some()
        {
            // No-op when already Aligned with open gate and identical mapping version:
            // preserve in-flight valid queued frames instead of bumping media_gen.
            let unchanged = self.live[idx].sync_state == MemberSyncState::Aligned
                && !self.live[idx].gate.is_gated()
                && self.live[idx].observed_time_offset_us == snap.committed_time_offset_us
                && self.live[idx].observed_commit_seq == snap.commit_seq
                && self.live[idx].observed_resume_seq == snap.resume_seq
                && self.live[idx].observed_pause_epoch == snap.pause_resume_epoch;
            if !unchanged {
                self.live[idx].observed_time_offset_us = snap.committed_time_offset_us;
                self.live[idx].observed_commit_seq = snap.commit_seq;
                self.live[idx].observed_resume_seq = snap.resume_seq;
                self.live[idx].observed_pause_epoch = snap.pause_resume_epoch;
                self.live[idx].sync_state = MemberSyncState::Aligned;
                let _ = self.live[idx].gate.open_fresh_gen();
            }
            return Ok(None);
        }

        if next_pts > MAX_SAFE_PTS_US || target_playout_us <= next_pts {
            let gen = self.alloc_reanchor_generation();
            self.live[idx].gate.close_and_invalidate();
            self.live[idx].sync_state = MemberSyncState::ReanchorFailed { last_generation: gen };
            return Err("cannot compute positive TIME_OFFSET for member");
        }

        let generation = self.alloc_reanchor_generation();
        let attach_token = self.live[idx].attach_token;
        let plan = ReanchorPlan {
            member_id: id,
            attach_token,
            generation,
            required_time_offset_us: target_playout_us - next_pts,
            target_pts_us: next_pts,
            anchor_source_sample: ref_sample,
            source_epoch: epoch.source_epoch,
            target_playout_us,
            base_commit_seq: snap.commit_seq,
            base_resume_seq: snap.resume_seq,
            base_pause_epoch: snap.pause_resume_epoch,
        };
        self.live[idx].gate.close_and_invalidate();
        self.live[idx].sync_state = MemberSyncState::PendingReanchor(plan);
        Ok(Some(plan))
    }

    /// Confirms that the host executed `engine.update_time_offset_us(plan.required_time_offset_us)`
    /// outside the group lock **and** that the receiver acknowledged it with RTSP `200 OK`,
    /// releasing the gated member for synchronized media dispatch.
    ///
    /// Rejects stale generations, replacement attachments (`attach_token`), concurrent
    /// pause/resume cycles (`base_resume_seq` / `base_pause_epoch`), unacknowledged/in-flight
    /// `TIME_OFFSET` requests, disconnected/paused members, and mismatched offsets.
    pub fn confirm_member_reanchor(
        &mut self,
        id: u64,
        generation: u64,
        confirmed_time_offset_us: u64,
    ) -> Result<(), &'static str> {
        let idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        if self.live[idx].worker.is_finished() {
            return Err("media worker stopped");
        }
        if !self.live[idx].media.streaming() {
            return Err("member disconnected");
        }
        if !self.live[idx].media.active() {
            self.mark_member_inactive_sync(idx);
            return Err("member paused");
        }
        let snap = self.refresh_member_sync_lifecycle(idx);
        let MemberSyncState::PendingReanchor(plan) = self.live[idx].sync_state else {
            return Err("no pending reanchor for member");
        };
        if plan.generation != generation {
            return Err("stale reanchor generation");
        }
        if confirmed_time_offset_us == 0 {
            return Err("invalid zero time_offset");
        }
        if confirmed_time_offset_us != plan.required_time_offset_us {
            return Err("confirmed time_offset does not match reanchor plan");
        }
        if snap.pending {
            return Err("runtime TIME_OFFSET acknowledgement still pending");
        }
        if snap.play_pending {
            return Err("PLAY trigger acknowledgement still pending");
        }
        if snap.play_rejected {
            return Err("PLAY trigger rejected by receiver; resume must succeed first");
        }
        if snap.unverified {
            return Err("reanchor TIME_OFFSET not verified by receiver ack");
        }
        if snap.commit_seq <= plan.base_commit_seq {
            return Err("reanchor TIME_OFFSET not yet acknowledged by receiver");
        }
        if snap.committed_time_offset_us != confirmed_time_offset_us {
            return Err("engine committed time_offset does not match confirmed value");
        }
        let member = &mut self.live[idx];
        member.observed_time_offset_us = confirmed_time_offset_us;
        member.observed_commit_seq = snap.commit_seq;
        member.observed_resume_seq = snap.resume_seq;
        member.observed_pause_epoch = snap.pause_resume_epoch;
        member.next_pts = member.next_pts.max(plan.target_pts_us);
        member.private_next_pts = member.private_next_pts.max(member.next_pts);
        member.private_last_wire_pts = member.private_last_wire_pts.max(member.next_pts);
        member.last_source = None;
        member.sync_state = MemberSyncState::Aligned;
        let _ = member.gate.open_fresh_gen();
        Ok(())
    }

    /// Aborts a pending reanchor (e.g. when out-of-lock RTSP `update_time_offset_us` failed).
    ///
    /// Uses the same attachment, pause/resume, and epoch staleness validation as
    /// [`Self::confirm_member_reanchor`]: stale callbacks are rejected without polluting the
    /// member into [`MemberSyncState::ReanchorFailed`].
    pub fn abort_member_reanchor(
        &mut self,
        id: u64,
        generation: u64,
    ) -> Result<(), &'static str> {
        let idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        let _ = self.refresh_member_sync_lifecycle(idx);
        let MemberSyncState::PendingReanchor(plan) = self.live[idx].sync_state else {
            return Err("no pending reanchor for member");
        };
        if plan.generation != generation {
            return Err("stale reanchor generation");
        }
        self.live[idx].gate.close_and_invalidate();
        self.live[idx].sync_state = MemberSyncState::ReanchorFailed {
            last_generation: generation,
        };
        Ok(())
    }

    /// Explicit host commit-back recording a new ACK-verified `TIME_OFFSET` change made outside
    /// a `ReanchorPlan` (e.g. after manual recovery or external RTSP update).
    ///
    /// Never cancels an active `PendingReanchor` (use `confirm_member_reanchor` /
    /// `abort_member_reanchor` with its generation), rejects unacknowledged/unverified/rejected
    /// offsets, and in synchronized mode requires a fresh receiver ACK (`commit_seq > observed`).
    pub fn sync_member_time_offset(
        &mut self,
        id: u64,
        confirmed_time_offset_us: u64,
    ) -> Result<(), &'static str> {
        let idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        if !self.live[idx].media.streaming() {
            return Err("member disconnected");
        }
        let snap = self.refresh_member_sync_lifecycle(idx);
        if matches!(self.live[idx].sync_state, MemberSyncState::PendingReanchor(_)) {
            return Err("reanchor plan is pending; confirm or abort it first");
        }
        if snap.pending {
            return Err("runtime TIME_OFFSET acknowledgement still pending");
        }
        if snap.play_pending {
            return Err("PLAY trigger acknowledgement still pending");
        }
        if snap.play_rejected || snap.unverified {
            return Err("engine time_offset has not been acknowledged by receiver");
        }
        if snap.committed_time_offset_us != confirmed_time_offset_us {
            return Err("engine committed time_offset does not match confirmed value");
        }
        if self.timeline.is_synchronized() && snap.commit_seq <= self.live[idx].observed_commit_seq
        {
            return Err("no new receiver TIME_OFFSET acknowledgement observed");
        }
        self.live[idx].observed_time_offset_us = confirmed_time_offset_us;
        self.live[idx].observed_commit_seq = snap.commit_seq;
        self.live[idx].observed_resume_seq = snap.resume_seq;
        self.live[idx].observed_pause_epoch = snap.pause_resume_epoch;
        self.live[idx].last_source = None;
        if self.timeline.is_synchronized() {
            self.live[idx].gate.close_and_invalidate();
            self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
        } else {
            self.live[idx].gate.set_unsynchronized();
            self.live[idx].sync_state = MemberSyncState::Unsynchronized;
        }
        Ok(())
    }

    /// Moves a member from [`MemberSyncState::ReanchorFailed`] (or [`MemberSyncState::NeedsAlignment`])
    /// back to [`MemberSyncState::NeedsAlignment`] so alignment can be retried without detaching.
    ///
    /// Rejects `Aligned`, `PendingReanchor`, and `Unsynchronized` members without mutating
    /// their dispatch gate or bumping `media_gen`.
    pub fn retry_member_alignment(&mut self, id: u64) -> Result<(), &'static str> {
        if !self.timeline.is_synchronized() {
            return Err("synchronized timeline disabled");
        }
        let idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        if !self.live[idx].media.streaming() {
            return Err("member disconnected");
        }
        match self.live[idx].sync_state {
            MemberSyncState::ReanchorFailed { .. } | MemberSyncState::NeedsAlignment => {}
            MemberSyncState::Aligned => return Err("member already aligned"),
            MemberSyncState::PendingReanchor(_) => {
                return Err("reanchor plan is pending; confirm or abort it first");
            }
            MemberSyncState::Unsynchronized => return Err("synchronized timeline disabled"),
        }
        let snap = self.live[idx].media.time_offset_snapshot();
        self.live[idx].observed_time_offset_us = snap.committed_time_offset_us;
        self.live[idx].observed_commit_seq = snap.commit_seq;
        self.live[idx].observed_resume_seq = snap.resume_seq;
        self.live[idx].observed_pause_epoch = snap.pause_resume_epoch;
        self.live[idx].last_source = None;
        self.live[idx].gate.close_and_invalidate();
        self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
        Ok(())
    }

    // Remove the route under the hub lock. The caller can join the socket writer
    // outside that lock, so a slow disconnect never stalls other speakers.
    pub fn take_live_writer(&mut self, id: u64) -> Option<std::thread::JoinHandle<()>> {
        let index = self.live.iter().position(|m| m.id == id)?;
        let member = self.live.remove(index);
        // In 0 ms unsynchronized mode, keep the gate open when detaching so the worker
        // gracefully drains already-queued active frames (`c5e3bd6` behavior).
        if member.gate.is_synchronized() {
            member.gate.close_and_invalidate();
        }
        if matches!(member.sync_state, MemberSyncState::PendingReanchor(_)) {
            let _ = self.alloc_reanchor_generation();
        }
        drop(member.queue);
        Some(member.worker)
    }

    pub fn detach_live(&mut self, id: u64) -> bool {
        let Some(worker) = self.take_live_writer(id) else {
            return false;
        };
        let _ = worker.join();
        true
    }

    /// Submit an encoded AU or stereo PCM frame (unsynchronized / legacy direct pass-through).
    /// A private input (latency probe) neither contributes to nor receives the common broadcast.
    pub fn broadcast_live(
        &mut self,
        id: u64,
        bytes: &[u8],
        pts: u64,
        samples: u32,
        private: bool,
    ) -> Result<usize, &'static str> {
        let now = Instant::now();
        let sync_enabled = self.timeline.is_synchronized();
        let source_idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        if self.live[source_idx].worker.is_finished() {
            return Err("media worker stopped");
        }
        if bytes.is_empty() || samples == 0 {
            return Err("empty frame");
        }
        if !self.live[source_idx].media.streaming() {
            return Err("member disconnected");
        }
        let route = self.live[source_idx].route;
        if sync_enabled && route.codec == AudioEncodeType::Lpcm {
            return Err("synchronized LPCM requires broadcast_live_synced with source metadata");
        }
        if !self.live[source_idx].media.active() {
            return Ok(0);
        }
        self.live[source_idx].private = private;
        if private {
            self.live[source_idx].last_broadcast = None;
        } else {
            if self.live.iter().any(|m| {
                m.id != id
                    && m.route == route
                    && m.media.active()
                    && !m.worker.is_finished()
                    && m.last_broadcast
                        .is_some_and(|t| now.duration_since(t) < Duration::from_millis(100))
            }) {
                return Ok(0);
            }
            for member in self.live.iter_mut().filter(|m| m.route == route) {
                member.last_broadcast = (member.id == id).then_some(now);
            }
        }
        let duration = samples as u64 * 1_000_000 / route.rate as u64;
        let packet: Arc<[u8]> = Arc::from(bytes);
        let mut delivered = 0;
        for target in &mut self.live {
            if target.route != route {
                continue;
            }
            if target.worker.is_finished() {
                continue;
            }
            if !target.media.active() {
                // Resume re-anchors TIME_OFFSET at the last sent PTS. Exclude time
                // that passed on the producer while this receiver was paused.
                target.last_source = None;
                continue;
            }
            if (private || target.private) && target.id != id {
                continue;
            }
            // When synchronized mode is active, legacy `broadcast_live` must NEVER dispatch to
            // unverified, unaligned, gated, paused/resumed, or pending-ACK members.
            let snap = target.media.time_offset_snapshot();
            if sync_enabled && !target.is_synced_dispatchable(&snap) {
                continue;
            }
            let output_pts = target
                .preview_target_pts(id, pts)
                .max(target.private_last_wire_pts);
            if sync_enabled && output_pts > MAX_SAFE_PTS_US {
                continue;
            }
            let frame = QueuedFrame {
                bytes: packet.clone(),
                pts: output_pts,
                synchronized: sync_enabled,
                media_gen: target.gate.current_gen(),
                commit_seq: snap.commit_seq,
                pause_epoch: snap.pause_resume_epoch,
                sync_lpcm: None,
            };
            if target.queue.try_send(frame).is_ok() {
                target.commit_target_pts(id, pts, output_pts, duration);
                delivered += 1;
            }
        }
        Ok(delivered)
    }

    /// Submit a source-sample-annotated encoded AU or stereo PCM frame onto the unified
    /// synchronized playout timeline.
    ///
    /// - When synchronized timeline mode is disabled (`0 ms` direct pass-through), delegates
    ///   cleanly to legacy unsynchronized pass-through without gating or timeline mutation.
    /// - Enforces per-route monotonic source sample intervals on primary/backup failover while
    ///   allowing cross-route members (e.g. AAC + V2 LPCM) to cover the same source sample `s`
    ///   independently.
    /// - Observes each member's live `MediaSender::committed_time_offset_us()` on every frame;
    ///   prefers direct `P = T(s) - O_member` mapping when valid (`O_member > 0`, `P >= next_pts`,
    ///   `P <= MAX_SAFE_PTS_US`), and otherwise gates the member in `PendingReanchor(plan)` while
    ///   continuing uninterrupted dispatch to all aligned members.
    pub fn broadcast_live_synced(
        &mut self,
        id: u64,
        bytes: &[u8],
        meta: SourceFrameMeta,
        private: bool,
    ) -> Result<SyncBroadcastReport, &'static str> {
        let now = Instant::now();
        if bytes.is_empty() || meta.sample_count == 0 {
            return Err("empty frame");
        }
        if meta.source_rate == 0 {
            return Err("invalid sample rate");
        }
        let end_sample = meta
            .first_sample
            .checked_add(meta.sample_count as u64)
            .ok_or("source sample overflow")?;

        let source_idx = self
            .live
            .iter()
            .position(|m| m.id == id)
            .ok_or("unknown member")?;
        if self.live[source_idx].worker.is_finished() {
            return Err("media worker stopped");
        }
        if !self.live[source_idx].media.streaming() {
            return Err("member disconnected");
        }

        // Validate LPCM equal-rate & stereo 16-bit byte/sample alignment before any mutation.
        if self.live[source_idx].route.codec == AudioEncodeType::Lpcm {
            if meta.source_rate != self.live[source_idx].route.rate {
                return Err("LPCM source sample rate does not match negotiated route rate");
            }
            if (bytes.len() % 4) != 0 || (bytes.len() / 4) != meta.sample_count as usize {
                return Err("LPCM byte length does not match sample_count");
            }
        }

        // 0 ms direct pass-through: keep unsynchronized behavior completely untouched.
        if !self.timeline.is_synchronized() {
            let pts_wide = (meta.first_sample as u128)
                .checked_mul(1_000_000u128)
                .ok_or("timestamp overflow")?
                / (meta.source_rate as u128);
            let pts = u64::try_from(pts_wide).map_err(|_| "timestamp overflow")?;
            let delivered = self.broadcast_live(id, bytes, pts, meta.sample_count, private)?;
            return Ok(SyncBroadcastReport {
                delivered,
                ..Default::default()
            });
        }

        if !self.live[source_idx].media.active() {
            self.mark_member_inactive_sync(source_idx);
            return Ok(SyncBroadcastReport {
                dropped_reason: Some(SyncDropReason::ProducerPaused),
                ..Default::default()
            });
        }

        let route = self.live[source_idx].route;

        if private {
            // Validate ALL probe constraints BEFORE mutating `private` or `last_broadcast`,
            // so a rejected probe never detaches this member from public broadcasts.
            let snap = self.live[source_idx].media.time_offset_snapshot();
            if !self.live[source_idx].is_synced_dispatchable(&snap) {
                return Ok(SyncBroadcastReport {
                    suppressed_gated: 1,
                    ..Default::default()
                });
            }
            let Some(epoch) = self.timeline.epoch_anchor() else {
                return Ok(SyncBroadcastReport {
                    suppressed_gated: 1,
                    ..Default::default()
                });
            };
            if meta.source_epoch != epoch.source_epoch {
                return Err(TimelineError::StaleEpoch.as_str());
            }
            if meta.source_rate != epoch.source_rate {
                return Err(TimelineError::SampleRateMismatch.as_str());
            }
            // Constrain private probes strictly by THIS route's accepted sample watermark
            // (never borrowing a higher watermark from another route like V2 LPCM -> AAC).
            let route_frontier = self
                .route_sync_states
                .iter()
                .find(|rs| rs.route == route && rs.source_epoch == epoch.source_epoch)
                .map(|rs| rs.accepted_end_sample)
                .ok_or("private probe requires active route timeline frontier")?;
            if meta.first_sample > route_frontier {
                return Err("private probe sample exceeds route timeline frontier");
            }
            let t_us = epoch
                .target_playout_us_for_sample(meta.first_sample)
                .map_err(TimelineError::as_str)?;
            let end_t_us = epoch
                .target_playout_us_for_sample(end_sample)
                .map_err(TimelineError::as_str)?;
            let wire_floor = self.live[source_idx]
                .next_pts
                .max(self.live[source_idx].private_next_pts)
                .max(self.live[source_idx].private_last_wire_pts);
            let Some(output_pts) =
                direct_pts_if_valid(snap.committed_time_offset_us, t_us, wire_floor)
            else {
                return Err("private probe PTS outside valid monotonic window");
            };
            // Verify the entire probe interval (including any multi-AU LPCM split tail) fits
            // cleanly within the 33-bit PES PTS safety window before enqueueing.
            let Some(next_private_pts) =
                direct_pts_if_valid(snap.committed_time_offset_us, end_t_us, output_pts)
            else {
                return Err("private probe end PTS outside valid monotonic window");
            };
            let multi_au_lpcm = route.codec == AudioEncodeType::Lpcm
                && if route.v2 {
                    self.live[source_idx]
                        .media
                        .v2_lpcm_frame_samples()
                        .is_none_or(|au_samples| (meta.sample_count as u64) > au_samples)
                } else {
                    meta.sample_count > 480
                };
            let max_emitted_wire_pts = if multi_au_lpcm {
                next_private_pts
            } else {
                output_pts
            };
            let media_gen = self.live[source_idx].gate.current_gen();
            let sync_lpcm = if route.codec == AudioEncodeType::Lpcm {
                Some(SyncLpcmMeta {
                    attach_token: self.live[source_idx].attach_token,
                    media_gen,
                    source_epoch: meta.source_epoch,
                    commit_seq: snap.commit_seq,
                    is_private: true,
                    first_sample: meta.first_sample,
                    sample_count: meta.sample_count,
                    source_rate: meta.source_rate,
                })
            } else {
                None
            };
            let packet: Arc<[u8]> = Arc::from(bytes);
            let frame = QueuedFrame {
                bytes: packet,
                pts: output_pts,
                synchronized: true,
                media_gen,
                commit_seq: snap.commit_seq,
                pause_epoch: snap.pause_resume_epoch,
                sync_lpcm,
            };
            let mut report = SyncBroadcastReport::default();
            match self.live[source_idx].queue.try_send(frame) {
                Ok(()) => {
                    // Commit private routing status ONLY after the probe is actually enqueued;
                    // a `dropped_queue_full` probe leaves public listening/producer routing untouched!
                    self.live[source_idx].private = true;
                    self.live[source_idx].last_broadcast = None;
                    // Advance ONLY private PTS tracking on success; NEVER pollute public `next_pts`,
                    // while recording `private_last_wire_pts` (using `end_t_us - O` for multi-AU
                    // LPCM probes) so subsequent public frames never rewind wire PTS.
                    self.live[source_idx].private_next_pts = next_private_pts;
                    self.live[source_idx].private_last_wire_pts =
                        self.live[source_idx]
                            .private_last_wire_pts
                            .max(max_emitted_wire_pts);
                    self.live[source_idx].private_last_source =
                        Some((id, meta.first_sample, output_pts));
                    report.delivered = 1;
                }
                Err(mpsc::TrySendError::Full(_)) => {
                    report.dropped_queue_full = 1;
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err("media worker stopped");
                }
            }
            return Ok(report);
        }

        // Primary/backup producer arbitration on this route (100 ms hot failover window).
        if self.live.iter().any(|m| {
            m.id != id
                && m.route == route
                && m.media.active()
                && !m.worker.is_finished()
                && m.last_broadcast
                    .is_some_and(|t| now.duration_since(t) < Duration::from_millis(100))
        }) {
            return Ok(SyncBroadcastReport {
                dropped_reason: Some(SyncDropReason::BackupSuppressed),
                ..Default::default()
            });
        }

        // Reject stale epochs before touching route watermarks or producer ownership.
        if let Some(cur_epoch) = self.timeline.current_epoch() {
            if meta.source_epoch < cur_epoch {
                return Err(TimelineError::StaleEpoch.as_str());
            }
        }

        // Per-route monotonic source interval guard (prevents stale/overlapping failover replays
        // without blocking independent routes from covering the same source sample `s`).
        let mut gap_samples = 0u64;
        if let Some(route_state) = self.route_sync_states.iter().find(|rs| rs.route == route) {
            if route_state.source_epoch == meta.source_epoch {
                if meta.first_sample < route_state.accepted_end_sample {
                    return Ok(SyncBroadcastReport {
                        dropped_reason: Some(SyncDropReason::OverlappingOrStaleInterval),
                        ..Default::default()
                    });
                }
                gap_samples = meta.first_sample - route_state.accepted_end_sample;
            }
        }

        let fallback_clock_us = monotonic_us();
        let prepared = self
            .timeline
            .prepare_frame(meta, fallback_clock_us)
            .map_err(TimelineError::as_str)?;
        let candidate_anchor = prepared.anchor();
        let end_playout_us = prepared.end_playout_us();
        let epoch_changed = prepared.epoch_changed();

        if epoch_changed {
            self.route_sync_states.retain(|rs| rs.source_epoch >= meta.source_epoch);
            self.invalidate_pending_reanchors_for_new_epoch(meta.source_epoch);
        }

        // All validations passed: commit public producer ownership and advance route watermark.
        self.live[source_idx].private = false;
        for member in self.live.iter_mut().filter(|m| m.route == route) {
            member.last_broadcast = (member.id == id).then_some(now);
        }
        if let Some(rs) = self.route_sync_states.iter_mut().find(|rs| rs.route == route) {
            rs.source_epoch = meta.source_epoch;
            rs.accepted_end_sample = end_sample;
        } else {
            self.route_sync_states.push(RouteSyncState {
                route,
                source_epoch: meta.source_epoch,
                accepted_end_sample: end_sample,
            });
        }

        let packet: Arc<[u8]> = Arc::from(bytes);
        let mut report = SyncBroadcastReport {
            gap_samples,
            ..Default::default()
        };

        let member_count = self.live.len();
        for idx in 0..member_count {
            if self.live[idx].route != route {
                continue;
            }
            if self.live[idx].worker.is_finished() {
                continue;
            }
            if !self.live[idx].media.active() {
                self.mark_member_inactive_sync(idx);
                continue;
            }
            if self.live[idx].private && self.live[idx].id != id {
                continue;
            }

            // Capture ONE atomic snapshot and apply shared pause/resume/epoch lifecycle checks.
            let snap = self.refresh_member_sync_lifecycle(idx);

            // Never dispatch synchronized media while an RTSP TIME_OFFSET or PLAY trigger ACK is
            // still in flight, or while the receiver has rejected PLAY (e.g. 455) without a
            // subsequent PLAY 200 OK. Exit `Aligned` so recovery cleanly re-opens the gate later.
            if snap.pending || snap.play_pending || snap.play_rejected {
                self.live[idx].gate.close_and_invalidate();
                if matches!(self.live[idx].sync_state, MemberSyncState::Aligned) {
                    self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
                }
                report.suppressed_gated += 1;
                continue;
            }

            match self.live[idx].sync_state {
                MemberSyncState::PendingReanchor(_) | MemberSyncState::ReanchorFailed { .. } => {
                    report.suppressed_gated += 1;
                    continue;
                }
                MemberSyncState::Unsynchronized
                | MemberSyncState::Aligned
                | MemberSyncState::NeedsAlignment => {}
            }

            let min_pts = self.live[idx]
                .next_pts
                .max(self.live[idx].private_last_wire_pts);

            if !snap.unverified {
                if let Some(output_pts) = direct_pts_if_valid(
                    snap.committed_time_offset_us,
                    candidate_anchor.target_playout_us,
                    min_pts,
                ) {
                    let next_end_pts = end_playout_us
                        .checked_sub(snap.committed_time_offset_us)
                        .unwrap_or(output_pts)
                        .max(output_pts);
                    let media_gen = if self.live[idx].sync_state != MemberSyncState::Aligned
                        || self.live[idx].gate.is_gated()
                        || self.live[idx].observed_time_offset_us != snap.committed_time_offset_us
                        || self.live[idx].observed_commit_seq != snap.commit_seq
                    {
                        self.live[idx].gate.open_fresh_gen()
                    } else {
                        self.live[idx].gate.current_gen()
                    };
                    self.live[idx].observed_time_offset_us = snap.committed_time_offset_us;
                    self.live[idx].observed_commit_seq = snap.commit_seq;
                    self.live[idx].observed_resume_seq = snap.resume_seq;
                    self.live[idx].observed_pause_epoch = snap.pause_resume_epoch;
                    self.live[idx].sync_state = MemberSyncState::Aligned;
                    let sync_lpcm = if route.codec == AudioEncodeType::Lpcm {
                        Some(SyncLpcmMeta {
                            attach_token: self.live[idx].attach_token,
                            media_gen,
                            source_epoch: meta.source_epoch,
                            commit_seq: snap.commit_seq,
                            is_private: false,
                            first_sample: meta.first_sample,
                            sample_count: meta.sample_count,
                            source_rate: meta.source_rate,
                        })
                    } else {
                        None
                    };
                    let frame = QueuedFrame {
                        bytes: packet.clone(),
                        pts: output_pts,
                        synchronized: true,
                        media_gen,
                        commit_seq: snap.commit_seq,
                        pause_epoch: snap.pause_resume_epoch,
                        sync_lpcm,
                    };
                    match self.live[idx].queue.try_send(frame) {
                        Ok(()) => {
                            self.live[idx].next_pts = next_end_pts;
                            report.delivered += 1;
                        }
                        Err(mpsc::TrySendError::Full(_)) => {
                            report.dropped_queue_full += 1;
                        }
                        Err(mpsc::TrySendError::Disconnected(_)) => {}
                    }
                    continue;
                }
            }

            // Out-of-lock or unverified TIME_OFFSET: gate member, invalidate any stale queued
            // frames, and emit an explicit ReanchorPlan anchored to `snap`.
            self.live[idx].gate.close_and_invalidate();
            if min_pts > MAX_SAFE_PTS_US || candidate_anchor.target_playout_us <= min_pts {
                let gen = self.alloc_reanchor_generation();
                self.live[idx].sync_state =
                    MemberSyncState::ReanchorFailed { last_generation: gen };
                report.suppressed_gated += 1;
                continue;
            }
            let generation = self.alloc_reanchor_generation();
            let attach_token = self.live[idx].attach_token;
            let plan = ReanchorPlan {
                member_id: self.live[idx].id,
                attach_token,
                generation,
                required_time_offset_us: candidate_anchor.target_playout_us - min_pts,
                target_pts_us: min_pts,
                anchor_source_sample: meta.first_sample,
                source_epoch: meta.source_epoch,
                target_playout_us: candidate_anchor.target_playout_us,
                base_commit_seq: snap.commit_seq,
                base_resume_seq: snap.resume_seq,
                base_pause_epoch: snap.pause_resume_epoch,
            };
            self.live[idx].sync_state = MemberSyncState::PendingReanchor(plan);
            report.suppressed_gated += 1;
            report.reanchor_plans.push(plan);
        }

        if report.delivered > 0 && self.timeline.commit_prepared(prepared) == Ok(true) {
            report.timeline_anchor = Some(candidate_anchor);
        }

        Ok(report)
    }

    fn mark_member_inactive_sync(&mut self, idx: usize) {
        self.live[idx].last_source = None;
        if self.timeline.is_synchronized() {
            self.live[idx].gate.close_and_invalidate();
        }
        match self.live[idx].sync_state {
            MemberSyncState::PendingReanchor(_) => {
                let _ = self.alloc_reanchor_generation();
                self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            }
            MemberSyncState::Aligned => {
                self.live[idx].sync_state = MemberSyncState::NeedsAlignment;
            }
            _ => {}
        }
    }

    pub fn add_member(&mut self, id: u64, engine: MiPlayStreamEngine) {
        self.members.push(HubMember {
            id,
            engine,
            first_write_done: false,
        });
    }

    pub fn remove_member(&mut self, id: u64) -> Option<MiPlayStreamEngine> {
        let idx = self.members.iter().position(|m| m.id == id)?;
        Some(self.members.remove(idx).engine)
    }

    /// Counts both owned and externally controlled live streams. Per-engine
    /// control APIs below apply only to owned members added with add_member.
    pub fn member_count(&self) -> usize {
        self.members.len() + self.live.len()
    }

    pub fn get_member_mut(&mut self, id: u64) -> Option<&mut MiPlayStreamEngine> {
        self.members.iter_mut().find(|m| m.id == id).map(|m| &mut m.engine)
    }

    pub fn member_state(&self, id: u64) -> Option<u32> {
        self.members.iter().find(|m| m.id == id).map(|m| m.engine.stats().state)
    }

    pub fn member_stats(&self, id: u64) -> Option<MiPlayEngineStats> {
        self.members.iter().find(|m| m.id == id).map(|m| m.engine.stats())
    }

    /// Broadcasts an ADTS access unit to streaming AAC members, replaying recent
    /// AAC history packets once to any newly joined AAC member (`IsFirstWrite()`).
    pub fn broadcast_adts(&mut self, adts: &[u8], pts_us: u64) -> usize {
        let replay = self.aac_history.snapshot_for_late_joiner(Some(self.late_join_backfill_us));
        self.aac_history.append(HistoryPacket {
            bytes: adts.to_vec(),
            pts_us,
            is_lpcm: false,
        });

        let mut delivered = 0usize;
        for member in &mut self.members {
            let st = member.engine.stats();
            if st.state != EngineState::Streaming as u32
                || st.negotiated_encode_type != AudioEncodeType::Aac as u32
            {
                continue;
            }
            if !member.first_write_done {
                for hist in &replay {
                    let _ = member.engine.push_adts(&hist.bytes, hist.pts_us);
                }
                member.first_write_done = true;
            }
            if member.engine.push_adts(adts, pts_us).is_ok() {
                delivered += 1;
            }
        }
        delivered
    }

    /// Broadcasts a 16-bit little-endian stereo PCM frame to streaming LPCM members,
    /// replaying recent LPCM history packets once to any newly joined LPCM member.
    pub fn broadcast_pcm16(&mut self, pcm16_le: &[u8], sample_rate: u32, pts_us: u64) -> usize {
        let replay = self.lpcm_history.snapshot_for_late_joiner(Some(self.late_join_backfill_us));
        self.lpcm_history.append(HistoryPacket {
            bytes: pcm16_le.to_vec(),
            pts_us,
            is_lpcm: true,
        });

        let mut delivered = 0usize;
        for member in &mut self.members {
            let st = member.engine.stats();
            if st.state != EngineState::Streaming as u32
                || st.negotiated_encode_type != AudioEncodeType::Lpcm as u32
            {
                continue;
            }
            if !member.first_write_done {
                for hist in &replay {
                    let _ = member.engine.push_pcm16(&hist.bytes, sample_rate, hist.pts_us);
                }
                member.first_write_done = true;
            }
            if member.engine.push_pcm16(pcm16_le, sample_rate, pts_us).is_ok() {
                delivered += 1;
            }
        }
        delivered
    }

    pub fn update_time_offset_all(&self, offset_us: u64) -> usize {
        let mut updated = 0usize;
        for member in &self.members {
            if member.engine.update_time_offset_us(offset_us).is_ok() {
                updated += 1;
            }
        }
        updated
    }

    pub fn update_member_time_offset(&self, id: u64, offset_us: u64) -> Result<(), String> {
        self.members
            .iter()
            .find(|m| m.id == id)
            .ok_or_else(|| "member not found".to_string())?
            .engine
            .update_time_offset_us(offset_us)
    }

    pub fn set_member_volume(&self, id: u64, volume: u32) -> Result<(), String> {
        self.members
            .iter()
            .find(|m| m.id == id)
            .ok_or_else(|| "member not found".to_string())?
            .engine
            .set_volume(volume)
    }

    pub fn pause_all(&self) {
        for member in &self.members {
            let _ = member.engine.pause();
        }
    }

    pub fn resume_all(&self) {
        for member in &self.members {
            let _ = member.engine.resume();
        }
    }

    pub fn stop_all(&mut self) {
        for member in &mut self.members {
            member.engine.stop();
        }
        for member in self.live.drain(..) {
            member.close();
        }
        self.members.clear();
        self.aac_history.clear();
        self.lpcm_history.clear();
        self.timeline.reset();
        self.route_sync_states.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio_formats::AudioCodecPreference;
    use crate::mpeg_ts::AAC_SILENCE_48K_STEREO as AU;
    use crate::rtsp::RtspMessage;
    use std::io::{ErrorKind, Read, Write};
    use std::net::{Ipv4Addr, SocketAddrV4, TcpStream};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use std::thread;

    fn read_rtsp_msg(sock: &mut TcpStream, buf: &mut Vec<u8>) -> RtspMessage {
        let mut tmp = [0u8; 2048];
        loop {
            if let Some((msg, consumed)) = RtspMessage::try_decode(buf) {
                buf.drain(..consumed);
                return msg;
            }
            let n = sock.read(&mut tmp).expect("rtsp read failed");
            assert!(n > 0, "unexpected EOF during test handshake");
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    struct MockWireSink {
        stop: Arc<AtomicBool>,
        handle: Option<thread::JoinHandle<()>>,
        wire_pts: Arc<Mutex<Vec<u64>>>,
        /// Optional `(wire_pts_us, producer_id, source_sample)` parsed from tagged 23-byte ADTS frames.
        wire_tags: Arc<Mutex<Vec<(u64, u64, u64)>>>,
    }

    fn make_tagged_stress_adts(producer_id: u64, source_sample: u64) -> [u8; 23] {
        let mut frame = [0u8; 23];
        crate::mpeg_ts::write_adts_header(&mut frame, 23, 48_000).unwrap();
        frame[7..15].copy_from_slice(&producer_id.to_be_bytes());
        frame[15..23].copy_from_slice(&source_sample.to_be_bytes());
        frame
    }

    impl MockWireSink {
        fn wait_for_pts(&self, min_count: usize) {
            let dl = Instant::now() + Duration::from_secs(3);
            while self.wire_pts.lock().unwrap().len() < min_count && Instant::now() < dl {
                thread::sleep(Duration::from_millis(2));
            }
            assert!(
                self.wire_pts.lock().unwrap().len() >= min_count,
                "timed out waiting for {} wire PTS packets (got {})",
                min_count,
                self.wire_pts.lock().unwrap().len()
            );
        }

        fn stop_and_collect(mut self) -> Vec<u64> {
            self.stop.store(true, Ordering::Release);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
            self.wire_pts.lock().unwrap().clone()
        }
    }

    impl Drop for MockWireSink {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::Release);
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    fn decode_pes_pts_90khz(b: &[u8]) -> u64 {
        (((b[0] as u64 >> 1) & 0x07) << 30)
            | ((b[1] as u64) << 22)
            | (((b[2] as u64 >> 1) & 0x7F) << 15)
            | ((b[3] as u64) << 7)
            | ((b[4] as u64 >> 1) & 0x7F)
    }

    fn spawn_aac_engine(initial_time_offset_us: u64, drain_wire: bool) -> (MiPlayStreamEngine, MockWireSink) {
        let mut engine = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            false,
            AudioCodecPreference::AacOnly,
            initial_time_offset_us,
        );
        engine.start(0).unwrap();
        let port = engine.control_port();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_rx = Arc::clone(&stop);
        let wire_pts = Arc::new(Mutex::new(Vec::new()));
        let wire_pts_rx = Arc::clone(&wire_pts);
        let wire_tags = Arc::new(Mutex::new(Vec::new()));
        let wire_tags_rx = Arc::clone(&wire_tags);

        let handle = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(
                format!(
                    "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
                    m3.len(),
                    m3
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_rtsp_msg(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(
                format!(
                    "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n",
                    session
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

            if !drain_wire {
                while !stop_rx.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(5));
                }
                return;
            }

            sock.set_read_timeout(Some(Duration::from_millis(15))).unwrap();
            let mut tmp = [0u8; 4096];
            while !stop_rx.load(Ordering::Acquire) {
                while !buf.is_empty() {
                    if buf[0] == 0x24 {
                        if buf.len() < 4 {
                            break;
                        }
                        let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                        if buf.len() < 4 + len {
                            break;
                        }
                        let rtp = &buf[4..4 + len];
                        if rtp.len() >= 12 {
                            for pkt in rtp[12..].chunks_exact(188) {
                                let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                                let pusi = (pkt[1] & 0x40) != 0;
                                if pid == 0x1100 && pusi {
                                    let afc = (pkt[3] >> 4) & 0x03;
                                    let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                                    if off + 14 <= 188 && pkt[off..off + 3] == [0, 0, 1] {
                                        let pts_90k = decode_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                        let pts_us = (pts_90k as u128 * 1_000_000 / 90_000) as u64;
                                        wire_pts_rx.lock().unwrap().push(pts_us);
                                        let hdr_len = pkt[off + 8] as usize;
                                        let pay = off + 9 + hdr_len;
                                        if pay + 23 <= 188 && pkt[pay] == 0xFF && (pkt[pay + 1] & 0xF0) == 0xF0 {
                                            let prod = u64::from_be_bytes(
                                                pkt[pay + 7..pay + 15].try_into().unwrap(),
                                            );
                                            let samp = u64::from_be_bytes(
                                                pkt[pay + 15..pay + 23].try_into().unwrap(),
                                            );
                                            wire_tags_rx.lock().unwrap().push((pts_us, prod, samp));
                                        }
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if let Some(cseq) = msg.cseq() {
                            let ack = format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", cseq);
                            let _ = sock.write_all(ack.as_bytes());
                        }
                    } else {
                        break;
                    }
                }
                match sock.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(ref e)
                        if e.kind() == ErrorKind::WouldBlock
                            || e.kind() == ErrorKind::TimedOut
                            || e.kind() == ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });

        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if engine.stats().state == EngineState::Streaming as u32 {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(engine.stats().state, EngineState::Streaming as u32);
        (engine, MockWireSink { stop, handle: Some(handle), wire_pts, wire_tags })
    }

    #[test]
    fn direct_pts_boundary_invariants() {
        // O == 0 always forces reanchor.
        assert_eq!(direct_pts_if_valid(0, 1_000_250_000, 0), None);
        // Rewind below min_pts forces reanchor.
        assert_eq!(direct_pts_if_valid(1_000_200_000, 1_000_250_000, 64_000), None);
        // Exact boundary passes.
        assert_eq!(direct_pts_if_valid(1_000_186_000, 1_000_250_000, 64_000), Some(64_000));
        // Upper 33-bit PTS safety boundary.
        assert_eq!(
            direct_pts_if_valid(1_000_000, 1_000_000 + MAX_SAFE_PTS_US, 0),
            Some(MAX_SAFE_PTS_US)
        );
        assert_eq!(
            direct_pts_if_valid(1_000_000, 1_000_000 + MAX_SAFE_PTS_US + 1, 0),
            None
        );
    }

    #[test]
    fn negative_paths_stale_generation_bad_inputs_abort_and_attach_rollback() {
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, _s2) = spawn_aac_engine(0, true); // O == 0 forces reanchor

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        let o1 = hub.member_time_offset_us(1).unwrap();
        assert!(o1 >= 1_000_000_000);
        assert_eq!(hub.member_time_offset_us(2), Some(0));

        // Malformed inputs rejected cleanly with zero panic.
        assert!(hub
            .broadcast_live_synced(
                1,
                &[],
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(o1 - 186_000),
                },
                false
            )
            .is_err());
        assert!(hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1024,
                    source_rate: 0,
                    capture_clock_us: Some(o1 - 186_000),
                },
                false
            )
            .is_err());
        assert!(hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: u64::MAX - 10,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(o1 - 186_000),
                },
                false
            )
            .is_err());

        // Frame 0 aligns member 1 (T0 = o1 + 64_000) and gates member 2 (O == 0).
        let cap0 = o1 + 64_000 - 250_000;
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap0),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 1);
        assert_eq!(rep0.suppressed_gated, 1);
        assert_eq!(rep0.reanchor_plans.len(), 1);
        let plan = rep0.reanchor_plans[0];
        assert_eq!(plan.member_id, 2);
        assert_eq!(plan.target_pts_us, 64_000);
        assert_eq!(plan.required_time_offset_us, o1);

        // Stale generation confirm / abort must fail.
        assert!(hub.confirm_member_reanchor(2, plan.generation + 99, plan.required_time_offset_us).is_err());
        assert!(hub.abort_member_reanchor(2, plan.generation + 99).is_err());
        // Confirming BEFORE calling engine.update_time_offset_us must fail (live offset still 0!).
        assert!(hub.confirm_member_reanchor(2, plan.generation, plan.required_time_offset_us).is_err());
        // sync_member_time_offset with fabricated offset must fail.
        assert!(hub.sync_member_time_offset(2, plan.required_time_offset_us).is_err());

        // Aborting puts member 2 into ReanchorFailed; member 1 stays uninterrupted.
        hub.abort_member_reanchor(2, plan.generation).unwrap();
        assert_eq!(
            hub.member_sync_state(2),
            Some(MemberSyncState::ReanchorFailed { last_generation: plan.generation })
        );
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1024,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap0 + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 1);
        assert_eq!(rep1.suppressed_gated, 1);
        assert!(rep1.reanchor_plans.is_empty());

        // Stale epoch rejected without corrupting state.
        assert!(hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 0,
                    first_sample: 2048,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap0 + 42_666),
                },
                false
            )
            .is_err());

        // Failed attach_live_synced rolls back cleanly (no leaked worker or duplicate id).
        let (mut e3, _s3) = spawn_aac_engine(0, true);
        assert!(hub.attach_live_synced(3, 0, &e3, MAX_SAFE_PTS_US + 100).is_err());
        assert_eq!(hub.member_count(), 2);
        assert!(hub.member_sync_state(3).is_none());

        // Epoch transition invalidates any active PendingReanchor from older epoch.
        hub.retry_member_alignment(2).unwrap();
        let plan_e1 = hub.plan_member_alignment(2).unwrap().unwrap();
        assert!(plan_e1.generation > plan.generation);
        hub.begin_sync_epoch(2).unwrap();
        e2.update_time_offset_us(plan_e1.required_time_offset_us).unwrap();
        let _ = e2.wait_for_time_offset_ack(plan_e1.base_commit_seq, Duration::from_secs(2)).unwrap();
        assert!(hub.confirm_member_reanchor(2, plan_e1.generation, plan_e1.required_time_offset_us).is_err());
        // Detach + reattach with same id allocates strictly newer generation.
        hub.detach_live(2);
        hub.attach_live(2, 0, &e2, 64_000).unwrap();
        assert_eq!(hub.member_count(), 2);

        hub.stop_all();
        e1.stop();
        e2.stop();
        e3.stop();
    }

    #[test]
    fn slow_full_queue_does_not_block_healthy_members_or_corrupt_timeline() {
        let (mut healthy, _sh) = spawn_aac_engine(250_000, true);
        let (mut slow, _ss) = spawn_aac_engine(250_000, true);

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &healthy, 64_000).unwrap();
        hub.attach_live(2, 0, &slow, 64_000).unwrap();

        // Deterministically simulate a stalled slow receiver whose bounded channel is never drained
        // until we explicitly release it, without depending on OS TCP loopback buffer sizes.
        let (stalled_tx, stalled_rx) = mpsc::sync_channel::<QueuedFrame>(2);
        let _keep_worker_alive = std::mem::replace(&mut hub.live[1].queue, stalled_tx);

        let o1 = hub.member_time_offset_us(1).unwrap();
        let o2 = hub.member_time_offset_us(2).unwrap();
        let base_t0 = o1.max(o2) + 100_000;
        let cap0 = base_t0 - 250_000;

        let mut dropped_count = 0usize;
        let mut next_pts_when_full = 0u64;
        for i in 0..10u64 {
            let rep = hub
                .broadcast_live_synced(
                    1,
                    &AU,
                    SourceFrameMeta {
                        source_epoch: 1,
                        first_sample: i * 1_024,
                        sample_count: 1_024,
                        source_rate: 48_000,
                        capture_clock_us: Some(cap0 + i * 21_333),
                    },
                    false,
                )
                .unwrap();
            // Wait for healthy worker to drain so its bounded queue stays clear.
            let deadline = Instant::now() + Duration::from_secs(2);
            while healthy.stats().access_units <= i && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(1));
            }
            if i < 2 {
                assert_eq!(rep.delivered, 2);
                assert_eq!(rep.dropped_queue_full, 0);
                if i == 1 {
                    next_pts_when_full = hub.member_next_pts_us(2).unwrap();
                }
            } else {
                assert_eq!(rep.delivered, 1, "healthy member must still receive frame {i}");
                assert_eq!(rep.dropped_queue_full, 1, "stalled member must drop cleanly on frame {i}");
                assert_eq!(
                    hub.member_next_pts_us(2),
                    Some(next_pts_when_full),
                    "dropped frame must not advance slow member's next_pts"
                );
                dropped_count += 1;
            }
            assert!(rep.timeline_anchor.is_some());
        }
        assert_eq!(dropped_count, 8);
        assert_eq!(healthy.stats().access_units, 10);
        assert_eq!(hub.timeline().latest_end_sample(), Some(10 * 1_024));

        // Once the slow channel drains, frame 10 resumes immediately at T(10*1024) - O_2 in lockstep!
        while stalled_rx.try_recv().is_ok() {}
        let rep_resume = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 10 * 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap0 + 10 * 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep_resume.delivered, 2);
        assert_eq!(rep_resume.dropped_queue_full, 0);
        let resumed_frame = stalled_rx.try_recv().unwrap();
        let expected_t10 = hub.timeline().target_playout_us_for_sample(10 * 1_024).unwrap();
        assert_eq!(resumed_frame.pts + o2, expected_t10);

        drop(stalled_rx);
        drop(_keep_worker_alive);
        hub.stop_all();
        healthy.stop();
        slow.stop();
    }

    #[test]
    fn queued_old_offset_frames_never_leak_across_gating_confirm_or_rapid_pause_resume() {
        // [F3] regression: fill member 2's queue with frames computed under O_old, then gate ->
        // update TIME_OFFSET -> confirm, and also test rapid pause/resume; verify worker drops
        // every stale-generation / pre-pause queued frame with zero wire leak.
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, s2) = spawn_aac_engine(250_000, true);

        let o1 = e1.clock_anchor().0;
        let o2 = e2.clock_anchor().0;
        let base_cap = o1.max(o2) + 80_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        // Align member 2 with frame 0 and wait for delivery.
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 2);
        let deadline = Instant::now() + Duration::from_secs(2);
        while e2.stats().access_units < 1 && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(1));
        }

        // Capture current media_gen, commit_seq, and pause_epoch, then pre-load 2 stale frames
        // directly into a gated worker scenario: immediately close gate (entering PendingReanchor)
        // before those frames are consumed, and verify worker drops stale media_gen even after confirm!
        let stale_gen = hub.live[1].gate.current_gen();
        let stale_snap = hub.live[1].media.time_offset_snapshot();
        // Enter PendingReanchor by moving member 2's next_pts ahead of current T(s) - O_2
        // while injecting 2 old-gen frames right after bumping gate.
        let before_au = e2.stats().access_units;
        hub.live[1].next_pts = 500_000;
        let plan = hub.plan_member_alignment(2).unwrap().unwrap();
        assert!(hub.live[1].gate.gated.load(Ordering::Acquire));
        assert_ne!(hub.live[1].gate.current_gen(), stale_gen);

        // Push 2 stale-generation frames (simulating frames already queued under O_old right before
        // gating) directly into member 2's worker queue.
        for k in 0..2u64 {
            assert!(hub.live[1]
                .queue
                .try_send(QueuedFrame {
                    bytes: Arc::from(AU.as_slice()),
                    pts: 100_000 + k * 21_333,
                    synchronized: true,
                    media_gen: stale_gen,
                    commit_seq: stale_snap.commit_seq,
                    pause_epoch: stale_snap.pause_resume_epoch,
                    sync_lpcm: None,
                })
                .is_ok());
        }
        // Apply O_new and confirm immediately; even with gate re-opened, stale_gen != new_gen
        // so worker MUST drop both old-O frames!
        e2.update_time_offset_us(plan.required_time_offset_us).unwrap();
        e2.wait_for_time_offset_ack(plan.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        hub.confirm_member_reanchor(2, plan.generation, plan.required_time_offset_us)
            .unwrap();
        // Send a valid post-confirm probe frame and wait for it to hit wire so we know the worker
        // has definitely drained past the 2 earlier stale frames (no blind sleep!).
        let rep_ok = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep_ok.delivered, 2);
        let dl_post = Instant::now() + Duration::from_secs(2);
        while e2.stats().access_units <= before_au && Instant::now() < dl_post {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            e2.stats().access_units,
            before_au + 1,
            "stale O_old queued frames must NEVER reach wire after gating/confirm"
        );
        let after_confirm_au = e2.stats().access_units;

        // Now test rapid pause() -> resume() dropping pre-pause queued frames via pause_resume_epoch!
        let cur_gen = hub.live[1].gate.current_gen();
        let pre_pause_snap = hub.live[1].media.time_offset_snapshot();
        let play_seq_before = e2.play_ack_seq();
        e2.pause().unwrap();
        e2.resume().unwrap();
        // Wait for resume PLAY trigger ack so engine is back to active & unpending.
        e2.wait_for_play_ack(play_seq_before, Duration::from_secs(2))
            .unwrap();
        let deadline2 = Instant::now() + Duration::from_secs(2);
        while e2.is_time_offset_pending() && Instant::now() < deadline2 {
            thread::sleep(Duration::from_millis(2));
        }
        // Enqueue a frame tagged with the pre-pause `pause_epoch`: worker MUST drop it!
        assert!(hub.live[1]
            .queue
            .try_send(QueuedFrame {
                bytes: Arc::from(AU.as_slice()),
                pts: 520_000,
                synchronized: true,
                media_gen: cur_gen,
                commit_seq: pre_pause_snap.commit_seq,
                pause_epoch: pre_pause_snap.pause_resume_epoch,
                sync_lpcm: None,
            })
            .is_ok());

        hub.stop_all();
        assert_eq!(
            e2.stats().access_units,
            after_confirm_au,
            "pre-pause queued frame must NEVER leak after rapid pause/resume"
        );
        let wire_pts = s2.stop_and_collect();
        assert_eq!(wire_pts.len(), after_confirm_au as usize);
        e1.stop();
        e2.stop();
    }

    #[test]
    fn private_probe_drops_and_jumps_never_pollute_public_next_pts() {
        // [F4] + [F9] regression:
        // 1. Out-of-frontier private probe jumps are rejected so shared wire PTS never jumps ahead
        //    or wraps 33-bit PES PTS.
        // 2. Dropped in-frontier private probes on a full queue never pollute public `next_pts`.
        // 3. Valid in-frontier private probes succeed without mutating public `next_pts`, and wire
        //    PTS stays monotonic across public -> probe -> public.
        let (mut e1, s1) = spawn_aac_engine(250_000, true);
        let o1 = e1.clock_anchor().0;
        let base_cap = o1 + 64_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();

        // Send frame 0 on public stream ([0, 1024), frontier = 1024).
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 1);
        let public_next_pts_before = hub.member_next_pts_us(1).unwrap();

        // Out-of-frontier private probe jumps (including huge jump that would cause wire PTS rewind
        // or 33-bit wrap) MUST be rejected before touching the queue or next_pts.
        for bad_sample in [2_048u64, 960_000, u64::MAX / 2] {
            assert!(
                hub.broadcast_live_synced(
                    1,
                    &AU,
                    SourceFrameMeta {
                        source_epoch: 1,
                        first_sample: bad_sample,
                        sample_count: 1_024,
                        source_rate: 48_000,
                        capture_clock_us: Some(base_cap),
                    },
                    true,
                )
                .is_err(),
                "out-of-frontier probe sample {bad_sample} must be rejected"
            );
        }
        assert_eq!(hub.member_next_pts_us(1), Some(public_next_pts_before));

        // Stall queue so 25 in-frontier private probes at s = 1024 all fail `try_send` (Full).
        let (stalled_tx, stalled_rx) = mpsc::sync_channel::<QueuedFrame>(1);
        let real_tx = std::mem::replace(&mut hub.live[0].queue, stalled_tx);
        assert!(hub.live[0]
            .queue
            .try_send(QueuedFrame {
                bytes: Arc::from(AU.as_slice()),
                pts: 0,
                synchronized: true,
                media_gen: 999,
                commit_seq: 0,
                pause_epoch: 0,
                sync_lpcm: None,
            })
            .is_ok());

        for _ in 0..25 {
            let probe_rep = hub
                .broadcast_live_synced(
                    1,
                    &AU,
                    SourceFrameMeta {
                        source_epoch: 1,
                        first_sample: 1_024,
                        sample_count: 1_024,
                        source_rate: 48_000,
                        capture_clock_us: Some(base_cap),
                    },
                    true,
                )
                .unwrap();
            assert_eq!(probe_rep.delivered, 0);
            assert_eq!(probe_rep.dropped_queue_full, 1);
            assert_eq!(hub.member_next_pts_us(1), Some(public_next_pts_before));
        }

        // Restore real queue and send a SUCCEEDING in-frontier private probe at s = 1024.
        hub.live[0].queue = real_tx;
        drop(stalled_rx);
        let ok_probe = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                true,
            )
            .unwrap();
        assert_eq!(ok_probe.delivered, 1);
        assert_eq!(
            hub.member_next_pts_us(1),
            Some(public_next_pts_before),
            "private probe must never mutate public next_pts"
        );
        // A duplicate second private probe at the same sample is rejected by `private_next_pts`.
        assert!(hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                true,
            )
            .is_err());

        // Next public frame s = 1024 aligns directly with ZERO unnecessary ReanchorPlan!
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 1);
        assert!(rep1.reanchor_plans.is_empty());
        assert_eq!(hub.member_sync_state(1), Some(MemberSyncState::Aligned));

        // Wait until all 3 frames (public 0, probe 1024, public 1024) hit wire, then verify monotonic PTS.
        s1.wait_for_pts(3);
        assert_eq!(e1.stats().access_units, 3);

        hub.stop_all();
        let wire_pts = s1.stop_and_collect();
        assert_eq!(wire_pts.len(), 3);
        for w in wire_pts.windows(2) {
            assert!(w[1] >= w[0], "wire PTS rewound across private probe: {wire_pts:?}");
        }
        e1.stop();
    }

    #[test]
    fn update_time_offset_write_failure_rollback_allows_retry_and_partial_marks_error() {
        // [F5] regression: zero-byte write failure rolls back pending runtime TIME_OFFSET CSeq so
        // abort -> retry_member_alignment -> plan2 -> update_time_offset_us SUCCEEDS; partial-byte
        // write failure marks the engine Error to prevent desynchronized RTSP framing.
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, _s2) = spawn_aac_engine(0, true);

        let o1 = e1.clock_anchor().0;
        let base_cap = o1 + 64_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        let plan1 = rep0.reanchor_plans[0];

        // Inject 0-byte write failure (e.g. WouldBlock timeout before any bytes hit wire).
        e2.inject_next_rtsp_write_fault(false);
        assert!(e2.update_time_offset_us(plan1.required_time_offset_us).is_err());
        assert!(!e2.is_time_offset_pending(), "0-byte failure must clear pending flag");
        assert_eq!(e2.stats().state, EngineState::Streaming as u32);

        // Host aborts plan1, later retries alignment, gets plan2, and retries update_time_offset_us!
        hub.abort_member_reanchor(2, plan1.generation).unwrap();
        hub.retry_member_alignment(2).unwrap();
        let plan2 = hub.plan_member_alignment(2).unwrap().unwrap();
        assert!(plan2.generation > plan1.generation);

        // Must NOT fail with "runtime TIME_OFFSET acknowledgement already pending"!
        e2.update_time_offset_us(plan2.required_time_offset_us).unwrap();
        let acked = e2
            .wait_for_time_offset_ack(plan2.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        assert_eq!(acked, plan2.required_time_offset_us);
        hub.confirm_member_reanchor(2, plan2.generation, plan2.required_time_offset_us)
            .unwrap();
        assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Aligned));

        // Now verify partial-byte write failure marks engine Error to prevent stream desync.
        e2.inject_next_rtsp_write_fault(true);
        assert!(e2.update_time_offset_us(plan2.required_time_offset_us + 10_000).is_err());
        assert_eq!(e2.stats().state, EngineState::Error as u32);
        assert!(!e2.is_time_offset_pending());

        hub.stop_all();
        e1.stop();
        e2.stop();
    }

    #[test]
    fn p2_idempotent_enable_sync_timeline_dead_worker_and_legacy_broadcast_gating() {
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, _s2) = spawn_aac_engine(0, true); // gated on frame 0
        let o1 = e1.clock_anchor().0;
        let base_cap = o1 + 64_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 1);
        assert_eq!(rep0.suppressed_gated, 1);
        let gated_next_pts_before = hub.member_next_pts_us(2).unwrap();

        // P2-1: Idempotent enable_sync_timeline(250_000) MUST NOT wipe route_sync_states or PendingReanchor!
        hub.enable_sync_timeline(250_000);
        assert!(hub.pending_reanchor(2).is_some());
        let overlap = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 512,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 10_000),
                },
                false,
            )
            .unwrap();
        assert_eq!(overlap.dropped_reason, Some(SyncDropReason::OverlappingOrStaleInterval));

        // P2-4: Legacy broadcast_live when sync is enabled MUST NOT bypass PendingReanchor or mutate next_pts!
        let legacy_delivered = hub.broadcast_live(1, &AU, 21_333, 1_024, false).unwrap();
        assert_eq!(legacy_delivered, 1, "only aligned member 1 should receive, gated member 2 skipped");
        assert_eq!(hub.member_next_pts_us(2), Some(gated_next_pts_before));

        // P2-3 ([F13] deterministic, no race):
        // Case A: Disconnected channel while worker handle is still alive (keep real_tx alive!)
        // must NOT be miscounted as dropped_queue_full.
        let (dead_tx, dead_rx) = mpsc::sync_channel::<QueuedFrame>(1);
        drop(dead_rx);
        let keep_worker_alive = std::mem::replace(&mut hub.live[0].queue, dead_tx);
        let rep_disc = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep_disc.delivered, 0);
        assert_eq!(rep_disc.dropped_queue_full, 0);

        // Case B: Once the real sender is dropped and worker thread finishes, producer call returns
        // clean Err("media worker stopped").
        drop(keep_worker_alive);
        let dl = Instant::now() + Duration::from_secs(2);
        while !hub.live[0].worker.is_finished() && Instant::now() < dl {
            thread::sleep(Duration::from_millis(1));
        }
        assert!(hub.live[0].worker.is_finished());
        assert_eq!(
            hub.broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 2_048,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 42_666),
                },
                false,
            ),
            Err("media worker stopped")
        );

        hub.stop_all();
        e1.stop();
        e2.stop();
    }

    #[test]
    fn ctrl_only_resume_marks_offset_unverified_and_forces_realignment() {
        // [F2] ctrl_ok-only resume regression: when RTSP PLAY send fails (0 bytes written)
        // but control-channel resume succeeds, `resume()` returns Ok while marking
        // `time_offset_unverified = true`, so `MiPlayGroupSession` MUST NOT trust the stale
        // offset and must gate into a fresh ReanchorPlan on the next synchronized frame.
        use crate::control::{CommandFrame, CMD_PAUSE, CMD_RESUME};
        use std::net::TcpListener;

        let ctrl_listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
        let ctrl_port = ctrl_listener.local_addr().unwrap().port();
        let ctrl_stop = Arc::new(AtomicBool::new(false));
        let ctrl_stop_rx = Arc::clone(&ctrl_stop);
        let ctrl_server = thread::spawn(move || {
            let (mut sock, _) = ctrl_listener.accept().unwrap();
            sock.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
            let mut cbuf = Vec::new();
            let mut tmp = [0u8; 512];
            while !ctrl_stop_rx.load(Ordering::Acquire) {
                if let Ok(n) = sock.read(&mut tmp) {
                    if n == 0 {
                        break;
                    }
                    cbuf.extend_from_slice(&tmp[..n]);
                    while let Some((frame, consumed)) = CommandFrame::try_decode(&cbuf) {
                        cbuf.drain(..consumed);
                        if frame.command == CMD_PAUSE || frame.command == CMD_RESUME {
                            let ack =
                                CommandFrame::encode(frame.command + 1, frame.sequence, &[]).unwrap();
                            let _ = sock.write_all(&ack);
                        }
                    }
                }
            }
        });

        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, _s2) = spawn_aac_engine(250_000, true);
        e2.connect_control_raw(Ipv4Addr::LOCALHOST, ctrl_port).unwrap();

        let o1 = e1.clock_anchor().0;
        let o2 = e2.clock_anchor().0;
        let base_cap = o1.max(o2) + 80_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 2);

        // Pause member 2, then force 0-byte RTSP write failure on resume() so ONLY ctrl_ok succeeds!
        e2.pause().unwrap();
        e2.inject_next_rtsp_write_fault(false);
        e2.resume().unwrap();
        assert!(!e2.is_time_offset_pending());

        // Next synchronized frame MUST NOT trust old O_2 even though `T(s) - O_2 >= next_pts`!
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 1, "only member 1 should receive while ctrl-resumed member 2 is gated");
        assert_eq!(rep1.suppressed_gated, 1);
        assert_eq!(rep1.reanchor_plans.len(), 1);
        let plan = rep1.reanchor_plans[0];
        assert_eq!(plan.member_id, 2);

        // Host reanchors member 2 over RTSP, awaits real 200 OK ACK, confirms -> member 2 realigns!
        e2.update_time_offset_us(plan.required_time_offset_us).unwrap();
        e2.wait_for_time_offset_ack(plan.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        hub.confirm_member_reanchor(2, plan.generation, plan.required_time_offset_us)
            .unwrap();
        assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Aligned));

        hub.stop_all();
        ctrl_stop.store(true, Ordering::Release);
        e1.stop();
        e2.stop();
        let _ = ctrl_server.join();
    }

    #[test]
    fn worker_in_flight_past_entry_check_is_dropped_inside_stream_lock_on_gate_close() {
        // [F3] residual regression: deterministically park member 2's worker AFTER passing the
        // worker-loop entry check and AFTER muxing, right on `shared.stream.lock()` inside `send_ts`.
        // Flip the gate (`PendingReanchor`) while `stream` is locked, then release `stream` and
        // confirm a new TIME_OFFSET: the in-flight old-O frame MUST be dropped inside `send_ts`
        // with zero wire write and zero `access_units` / `last_pts_us` update.
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, s2) = spawn_aac_engine(250_000, true);

        let o1 = e1.clock_anchor().0;
        let o2 = e2.clock_anchor().0;
        let base_cap = o1.max(o2) + 80_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        // Frame 0 establishes alignment and writes 1 baseline AU to member 2.
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 2);
        let dl = Instant::now() + Duration::from_secs(2);
        while e2.stats().access_units < 1 && Instant::now() < dl {
            thread::sleep(Duration::from_millis(1));
        }
        let baseline_au = e2.stats().access_units;
        let baseline_last_pts = e2.clock_anchor().1;

        // Hold e2's stream mutex so the worker thread passes its loop-entry gate check,
        // runs ADTS normalize + MPEG-TS mux, and blocks on `stream.lock()` inside `send_ts`!
        let stream_guard = e2.lock_stream_for_test();
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 2);
        // Wait so member 2's worker has definitely dequeued frame 1 and parked on `stream.lock()`.
        thread::sleep(Duration::from_millis(30));

        // Close gate & bump media_gen while frame 1 is in flight waiting on `stream.lock()`.
        hub.live[1].next_pts = 500_000;
        let plan = hub.plan_member_alignment(2).unwrap().unwrap();
        // Release stream lock and immediately write O_new + confirm.
        drop(stream_guard);
        e2.update_time_offset_us(plan.required_time_offset_us).unwrap();
        e2.wait_for_time_offset_ack(plan.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        hub.confirm_member_reanchor(2, plan.generation, plan.required_time_offset_us)
            .unwrap();
        thread::sleep(Duration::from_millis(30));

        // Frame 1 MUST have been dropped inside `send_ts`! Zero extra AU, unchanged `last_pts_us`.
        assert_eq!(
            e2.stats().access_units,
            baseline_au,
            "in-flight pre-gate frame must be dropped inside stream lock"
        );
        assert_eq!(e2.clock_anchor().1, baseline_last_pts);

        hub.stop_all();
        let wire_pts = s2.stop_and_collect();
        assert_eq!(wire_pts.len(), baseline_au as usize);
        e1.stop();
        e2.stop();
    }

    #[test]
    fn resume_partial_write_failure_with_zero_delay_marks_error_even_if_ctrl_succeeds() {
        // [F5] residual regression: when `playback_delay_us == 0` (`resume_offset == None`,
        // `prepared_play_cseq == None`) and RTSP PLAY write hits `PartialOrError`, `resume()`
        // MUST tear down `rtsp_session`, transition to `EngineState::Error`, and return `Err`
        // (NEVER falling through to `ctrl_ok` to unpause and return `Ok(())`).
        use crate::control::{CommandFrame, CMD_PAUSE, CMD_RESUME};
        use std::net::TcpListener;

        let ctrl_listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
        let ctrl_port = ctrl_listener.local_addr().unwrap().port();
        let ctrl_stop = Arc::new(AtomicBool::new(false));
        let ctrl_stop_rx = Arc::clone(&ctrl_stop);
        let ctrl_server = thread::spawn(move || {
            let (mut sock, _) = ctrl_listener.accept().unwrap();
            sock.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
            let mut cbuf = Vec::new();
            let mut tmp = [0u8; 512];
            while !ctrl_stop_rx.load(Ordering::Acquire) {
                if let Ok(n) = sock.read(&mut tmp) {
                    if n == 0 {
                        break;
                    }
                    cbuf.extend_from_slice(&tmp[..n]);
                    while let Some((frame, consumed)) = CommandFrame::try_decode(&cbuf) {
                        cbuf.drain(..consumed);
                        if frame.command == CMD_PAUSE || frame.command == CMD_RESUME {
                            let ack =
                                CommandFrame::encode(frame.command + 1, frame.sequence, &[]).unwrap();
                            let _ = sock.write_all(&ack);
                        }
                    }
                }
            }
        });

        let (mut e, _s) = spawn_aac_engine(0, true); // playback_delay_us == 0 -> resume_offset == None
        e.connect_control_raw(Ipv4Addr::LOCALHOST, ctrl_port).unwrap();
        e.pause().unwrap();

        e.inject_next_rtsp_write_fault(true); // PartialOrError on SET_PARAMETER PLAY
        let res = e.resume();
        assert!(res.is_err(), "partial RTSP write failure on resume() must return Err, never ctrl_ok Ok");
        assert_eq!(e.stats().state, EngineState::Error as u32);
        assert!(!e.is_time_offset_pending());
        // Torn-down rtsp_session must reject any subsequent TIME_OFFSET write.
        assert!(e.update_time_offset_us(1_000_500_000).is_err());

        ctrl_stop.store(true, Ordering::Release);
        e.stop();
        let _ = ctrl_server.join();
    }

    #[test]
    fn v2_lpcm_first_frame_soft_drop_inside_stream_lock_preserves_0x03_config_and_pcr_counter() {
        // [F6] regression: if AU 0 (`pcr_counter == 0`) passes entry checks on a V2 LPCM member
        // and is soft-dropped inside `send_ts_with_builder` on `stream.lock()`, `pcr_counter` MUST
        // stay at 0 so the first actually-transmitted V2 LPCM packet after release still carries
        // the mandatory `0xFF 0x03` config header + PAT/PMT!
        let mut engine = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            true,
            AudioCodecPreference::AutoPreferLowLatency,
            250_000,
        );
        engine.set_media_encryption_enabled(false);
        engine.start(0).unwrap();
        let port = engine.control_port();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_rx = Arc::clone(&stop);
        let v2_flags = Arc::new(Mutex::new(Vec::<(bool, bool, u8, u8)>::new()));
        let v2_flags_rx = Arc::clone(&v2_flags);

        let rx_thread = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(
                format!(
                    "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
                    m3.len(),
                    m3
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_rtsp_msg(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(
                format!(
                    "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n",
                    session
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

            sock.set_read_timeout(Some(Duration::from_millis(15))).unwrap();
            let mut tmp = [0u8; 8192];
            while !stop_rx.load(Ordering::Acquire) {
                while !buf.is_empty() {
                    if buf[0] == 0x24 {
                        if buf.len() < 4 {
                            break;
                        }
                        let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                        if buf.len() < 4 + len {
                            break;
                        }
                        let rtp = &buf[4..4 + len];
                        if rtp.len() >= 12 {
                            let mut pmt_pid: Option<u16> = None;
                            let mut saw_pmt = false;
                            let mut pmt_stream_type = 0u8;
                            let mut audio_pid = 0x1100u16;
                            for pkt in rtp[12..].chunks_exact(188) {
                                let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                                let pusi = (pkt[1] & 0x40) != 0;
                                if pid == 0x0000 && pusi {
                                    // PAT: pointer field at [4], table_id=0x00 at [5], program entry PMT PID at [15..17]
                                    let sec = 5 + pkt[4] as usize;
                                    if sec + 12 <= 188 && pkt[sec] == 0x00 {
                                        pmt_pid = Some(
                                            (((pkt[sec + 10] & 0x1F) as u16) << 8)
                                                | (pkt[sec + 11] as u16),
                                        );
                                    }
                                } else if pmt_pid == Some(pid) && pusi {
                                    let sec = 5 + pkt[4] as usize;
                                    if sec + 17 <= 188 && pkt[sec] == 0x02 {
                                        let prog_info_len = (((pkt[sec + 10] & 0x0F) as usize) << 8)
                                            | (pkt[sec + 11] as usize);
                                        let es_off = sec + 12 + prog_info_len;
                                        if es_off + 5 <= 188 {
                                            saw_pmt = true;
                                            pmt_stream_type = pkt[es_off];
                                            audio_pid = (((pkt[es_off + 1] & 0x1F) as u16) << 8)
                                                | (pkt[es_off + 2] as u16);
                                        }
                                    }
                                }
                                if pid == audio_pid && pusi {
                                    let afc = (pkt[3] >> 4) & 0x03;
                                    let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                                    if off + 18 <= 188 && pkt[off..off + 3] == [0, 0, 1] {
                                        let hdr_len = pkt[off + 8] as usize;
                                        let pay = off + 9 + hdr_len;
                                        if pay + 2 <= 188 && pkt[pay] == 0xFF {
                                            v2_flags_rx.lock().unwrap().push((
                                                pmt_pid.is_some(),
                                                saw_pmt,
                                                pmt_stream_type,
                                                pkt[pay + 1],
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if let Some(cseq) = msg.cseq() {
                            let _ = sock.write_all(
                                format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", cseq).as_bytes(),
                            );
                        }
                    } else {
                        break;
                    }
                }
                match sock.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(ref e)
                        if e.kind() == ErrorKind::WouldBlock
                            || e.kind() == ErrorKind::TimedOut
                            || e.kind() == ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });

        let dl = Instant::now() + Duration::from_secs(5);
        while engine.stats().state != EngineState::Streaming as u32 && Instant::now() < dl {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(engine.stats().state, EngineState::Streaming as u32);
        assert_eq!(engine.pcr_counter_for_test(), 0);

        let o = engine.clock_anchor().0;
        let base_cap = o + 64_000 - 250_000;
        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &engine, 64_000).unwrap();

        let pcm = vec![0x22u8; 4_096]; // 1024 stereo samples

        // Hold `stream` lock so the very first frame (AU 0!) passes entry checks and parks
        // directly on `stream.lock()` inside `send_ts_with_builder`.
        let stream_guard = engine.lock_stream_for_test();
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &pcm,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 1);
        thread::sleep(Duration::from_millis(30));

        // Flip gate while AU 0 is waiting on `stream.lock()`, then release `stream` lock!
        hub.live[0].next_pts = 500_000;
        let plan = hub.plan_member_alignment(1).unwrap().unwrap();
        drop(stream_guard);
        thread::sleep(Duration::from_millis(30));

        // AU 0 was soft-dropped BEFORE `build_ts`: `pcr_counter` MUST still be 0 and 0 wire packets!
        assert_eq!(
            engine.pcr_counter_for_test(),
            0,
            "soft-dropped AU 0 must NOT consume pcr_counter"
        );
        assert_eq!(engine.stats().access_units, 0);
        assert!(v2_flags.lock().unwrap().is_empty());

        // Complete reanchor and push the first actually-transmitted frame (s = 1024).
        engine.update_time_offset_us(plan.required_time_offset_us).unwrap();
        engine
            .wait_for_time_offset_ack(plan.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        hub.confirm_member_reanchor(1, plan.generation, plan.required_time_offset_us)
            .unwrap();

        let rep1 = hub
            .broadcast_live_synced(
                1,
                &pcm,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 1);

        let dl2 = Instant::now() + Duration::from_secs(3);
        while v2_flags.lock().unwrap().is_empty() && Instant::now() < dl2 {
            thread::sleep(Duration::from_millis(5));
        }

        hub.stop_all();
        stop.store(true, Ordering::Release);
        rx_thread.join().unwrap();
        let got = v2_flags.lock().unwrap().clone();
        assert_eq!(got.len(), 1);
        assert!(got[0].0, "first wire V2 LPCM packet must carry PAT");
        assert!(got[0].1, "first wire V2 LPCM packet must carry PMT pointing to audio PID");
        assert_eq!(got[0].2, 0x83, "PMT stream_type must be LPCM (0x83)");
        assert_eq!(
            got[0].3, 0x03,
            "first wire V2 LPCM packet must still carry 0xFF 0x03 config header"
        );
        assert_eq!(engine.pcr_counter_for_test(), 1);
        engine.stop();
    }

    #[test]
    fn multithreaded_randomized_stress_join_reanchor_confirm_abort_failover_broadcast_resolve() {
        let (e1, s1) = spawn_aac_engine(250_000, true);
        let (e2, s2) = spawn_aac_engine(250_000, true);
        let (e3, s3) = spawn_aac_engine(0, true);

        let engines = Arc::new([
            Arc::new(Mutex::new(e1)),
            Arc::new(Mutex::new(e2)),
            Arc::new(Mutex::new(e3)),
        ]);

        let base_o1 = engines[0].lock().unwrap().clock_anchor().0;
        let hub = Arc::new(Mutex::new(MiPlayGroupSession::default()));
        {
            let mut g = hub.lock().unwrap();
            g.enable_sync_timeline_with_capacity(250_000, 32);
            g.attach_live(1, 0, &engines[0].lock().unwrap(), 64_000).unwrap();
            g.attach_live(2, 0, &engines[1].lock().unwrap(), 64_000).unwrap();
            g.attach_live(3, 0, &engines[2].lock().unwrap(), 96_000).unwrap();
            // Seed frame 0 so the timeline is active and member 3 (O == 0) starts with a real
            // PendingReanchor plan before concurrent threads begin racing.
            let seed_rep = g
                .broadcast_live_synced(
                    1,
                    &AU,
                    SourceFrameMeta {
                        source_epoch: 1,
                        first_sample: 0,
                        sample_count: 1_024,
                        source_rate: 48_000,
                        capture_clock_us: Some(base_o1.saturating_sub(186_000)),
                    },
                    false,
                )
                .unwrap();
            assert!(
                seed_rep.reanchor_plans.iter().any(|p| p.member_id == 3),
                "member 3 (O == 0) must emit a PendingReanchor plan on seed frame 0"
            );
        }

        let ops_done = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let confirmed_ok = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let stale_rejected = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let aborted_ok = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let producer_switches = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let broadcaster_done = Arc::new(AtomicBool::new(false));
        // Deterministic failover barrier between `churn_worker` and `broadcaster`:
        // 0 = normal, 1 = primary 1 paused & awaiting backup 2 delivery on wire, 2 = backup confirmed on wire.
        let failover_phase = Arc::new(std::sync::atomic::AtomicU8::new(0));
        let s2_tags_ref = Arc::clone(&s2.wire_tags);
        let s3_pts_ref = Arc::clone(&s3.wire_pts);

        // Thread 1: Broadcasts monotonic synchronized frames with embedded `(producer, sample)` tags
        // + occasional epoch jumps & deterministic tagged failover barrier.
        let hub_b = Arc::clone(&hub);
        let ops_b = Arc::clone(&ops_done);
        let conf_b = Arc::clone(&confirmed_ok);
        let sw_b = Arc::clone(&producer_switches);
        let done_b = Arc::clone(&broadcaster_done);
        let fo_b = Arc::clone(&failover_phase);
        let s2_tags_b = Arc::clone(&s2_tags_ref);
        let broadcaster = thread::spawn(move || {
            let mut seed = 0x1234_5678_9ABC_DEF0u64;
            let mut next = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };
            let mut epoch = 1u64;
            let mut sample = 1_024u64;
            let mut clock = base_o1.saturating_sub(186_000) + 21_333;
            let mut last_producer = 1u64;
            let mut next_submit_id = 1u64;
            let start_t = Instant::now();
            let mut i = 0u64;
            while i < 400 || (fo_b.load(Ordering::Acquire) != 2 && start_t.elapsed() < Duration::from_secs(4)) {
                // Only advance epoch after the seeded member-3 reanchor has completed its
                // abort -> retry -> confirm lifecycle; otherwise an early epoch bump while
                // `wait_for_time_offset_ack` is in flight can invalidate that plan after
                // `O_3` is already committed on wire, leaving member 3 directly aligned.
                if i > 0 && i < 400 && i % 120 == 0 && conf_b.load(Ordering::Acquire) >= 1 {
                    epoch += 1;
                    sample = 0;
                    clock = clock.saturating_add(250_000);
                }
                let in_failover = fo_b.load(Ordering::Acquire) == 1;
                let producer = if in_failover {
                    2
                } else if fo_b.load(Ordering::Acquire) == 0 && i < 200 {
                    1
                } else {
                    1 + (next() % 3)
                };
                // Globally unique monotonic submit_id across ALL epochs so a prior epoch's
                // `(producer=2, sample=0)` frame can NEVER false-match this failover barrier!
                let submit_id = next_submit_id;
                next_submit_id += 1;
                let tagged_au = make_tagged_stress_adts(producer, submit_id);
                let meta = SourceFrameMeta {
                    source_epoch: epoch,
                    first_sample: sample,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(clock),
                };
                let mut backup_delivered = false;
                if let Ok(mut g) = hub_b.lock() {
                    if let Ok(rep) = g.broadcast_live_synced(producer, &tagged_au, meta, false) {
                        if rep.dropped_reason.is_none() {
                            if rep.delivered > 0 && last_producer != 0 && last_producer != producer {
                                sw_b.fetch_add(1, Ordering::Relaxed);
                            }
                            if rep.delivered > 0 {
                                last_producer = producer;
                                if in_failover && producer == 2 {
                                    backup_delivered = true;
                                }
                            }
                            sample += 1_024;
                            clock += 21_333;
                        }
                    }
                }
                if backup_delivered {
                    // Wait until member 2's TCP receiver ACTUALLY parses THIS exact unique
                    // `(producer=2, submit_id)` tag from wire PES payload!
                    let dl = Instant::now() + Duration::from_secs(2);
                    let mut observed_backup_tag = false;
                    while Instant::now() < dl {
                        if s2_tags_b
                            .lock()
                            .unwrap()
                            .iter()
                            .any(|&(_, p, sid)| p == 2 && sid == submit_id)
                        {
                            observed_backup_tag = true;
                            break;
                        }
                        thread::sleep(Duration::from_millis(1));
                    }
                    if observed_backup_tag {
                        fo_b.store(2, Ordering::Release);
                    }
                }
                if i < 400 {
                    ops_b.fetch_add(1, Ordering::Relaxed);
                }
                i += 1;
                if i % 20 == 0 {
                    thread::sleep(Duration::from_millis(2));
                } else if i % 4 == 0 {
                    thread::yield_now();
                }
            }
            done_b.store(true, Ordering::Release);
        });

        // Thread 2: Out-of-lock reanchor driver (confirm / abort / retry / stale-gen probes).
        let hub_r = Arc::clone(&hub);
        let eng_r = Arc::clone(&engines);
        let ops_r = Arc::clone(&ops_done);
        let conf_r = Arc::clone(&confirmed_ok);
        let stale_r = Arc::clone(&stale_rejected);
        let abort_r = Arc::clone(&aborted_ok);
        let done_r = Arc::clone(&broadcaster_done);
        let reanchor_worker = thread::spawn(move || {
            let mut seed = 0xDEAD_BEEF_CAFE_0001u64;
            let mut next = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };
            let mut iters = 0usize;
            while iters < 400 || !done_r.load(Ordering::Acquire) {
                iters += 1;
                let id = if iters <= 2 { 3 } else { 1 + (next() % 3) };
                let plan_opt = {
                    let mut g = hub_r.lock().unwrap();
                    if matches!(g.member_sync_state(id), Some(MemberSyncState::ReanchorFailed { .. })) {
                        let _ = g.retry_member_alignment(id);
                        let _ = g.plan_member_alignment(id);
                    }
                    g.pending_reanchor(id)
                };
                if let Some(plan) = plan_opt {
                    let do_abort = abort_r.load(Ordering::Relaxed) == 0
                        || (conf_r.load(Ordering::Relaxed) >= 1 && (next() % 4) == 0);
                    if do_abort {
                        let mut g = hub_r.lock().unwrap();
                        if g.abort_member_reanchor(plan.member_id, plan.generation).is_ok() {
                            abort_r.fetch_add(1, Ordering::Relaxed);
                        }
                    } else {
                        // Execute RTSP TIME_OFFSET strictly OUTSIDE group lock and await real 200 OK ACK!
                        let update_ok = {
                            let eng = eng_r[(plan.member_id - 1) as usize].lock().unwrap();
                            eng.update_time_offset_us(plan.required_time_offset_us).is_ok()
                                && eng
                                    .wait_for_time_offset_ack(
                                        plan.base_commit_seq,
                                        Duration::from_secs(2),
                                    )
                                    .is_ok()
                        };
                        let mut g = hub_r.lock().unwrap();
                        if update_ok {
                            // Stale generation must ALWAYS be rejected.
                            assert!(g
                                .confirm_member_reanchor(
                                    plan.member_id,
                                    plan.generation.wrapping_sub(1),
                                    plan.required_time_offset_us
                                )
                                .is_err());
                            stale_r.fetch_add(1, Ordering::Relaxed);
                            if g.confirm_member_reanchor(
                                plan.member_id,
                                plan.generation,
                                plan.required_time_offset_us,
                            )
                            .is_ok()
                            {
                                conf_r.fetch_add(1, Ordering::Release);
                            }
                        } else if g.abort_member_reanchor(plan.member_id, plan.generation).is_ok() {
                            abort_r.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                if iters <= 400 {
                    ops_r.fetch_add(1, Ordering::Relaxed);
                }
                thread::yield_now();
            }
        });

        // Thread 3: Dynamic detach/re-attach & pause/resume churn + deterministic failover barrier.
        let hub_c = Arc::clone(&hub);
        let eng_c = Arc::clone(&engines);
        let ops_c = Arc::clone(&ops_done);
        let conf_c = Arc::clone(&confirmed_ok);
        let fo_c = Arc::clone(&failover_phase);
        let done_c = Arc::clone(&broadcaster_done);
        let s3_pts_c = Arc::clone(&s3_pts_ref);
        let churn_worker = thread::spawn(move || {
            let mut seed = 0xABCD_1111_2222_3333u64;
            let mut next = || {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed
            };
            let mut failover_triggered = false;
            let mut i = 0usize;
            while i < 350 || (!failover_triggered && !done_c.load(Ordering::Acquire)) {
                // Once member 3 has confirmed & received >=1 wire frame AND member 2 is aligned,
                // pause primary 1 and wait on the deterministic barrier until backup 2's tagged frame hits wire!
                if !failover_triggered
                    && conf_c.load(Ordering::Relaxed) >= 1
                    && !s3_pts_c.lock().unwrap().is_empty()
                    && !done_c.load(Ordering::Acquire)
                {
                    let member2_aligned = {
                        let g = hub_c.lock().unwrap();
                        g.member_sync_state(2) == Some(MemberSyncState::Aligned)
                    };
                    if member2_aligned {
                        failover_triggered = true;
                        let play_seq1 = {
                            let eng = eng_c[0].lock().unwrap();
                            let seq = eng.play_ack_seq();
                            eng.pause().unwrap();
                            seq
                        };
                        fo_c.store(1, Ordering::Release);
                        let dl = Instant::now() + Duration::from_secs(2);
                        while fo_c.load(Ordering::Acquire) != 2
                            && !done_c.load(Ordering::Acquire)
                            && Instant::now() < dl
                        {
                            thread::sleep(Duration::from_millis(1));
                        }
                        assert_eq!(
                            fo_c.load(Ordering::Acquire),
                            2,
                            "backup 2 tagged frame must arrive on s2 wire before resuming primary 1"
                        );
                        let eng = eng_c[0].lock().unwrap();
                        eng.resume().unwrap();
                        eng.wait_for_play_ack(play_seq1, Duration::from_secs(2))
                            .unwrap();
                    }
                }
                match next() % 3 {
                    0 if conf_c.load(Ordering::Relaxed) >= 1
                        && fo_c.load(Ordering::Acquire) == 2
                        && !s3_pts_c.lock().unwrap().is_empty() =>
                    {
                        let writer = { hub_c.lock().unwrap().take_live_writer(3) };
                        if let Some(w) = writer {
                            let _ = w.join();
                        }
                        let eng = eng_c[2].lock().unwrap();
                        let tail_pts = eng.clock_anchor().1.saturating_add(21_334).max(96_000);
                        let _ = hub_c.lock().unwrap().attach_live_synced(3, 0, &eng, tail_pts);
                    }
                    1 if fo_c.load(Ordering::Acquire) == 2 => {
                        let eng = eng_c[1].lock().unwrap();
                        let play_seq2 = eng.play_ack_seq();
                        eng.pause().unwrap();
                        thread::yield_now();
                        eng.resume().unwrap();
                        eng.wait_for_play_ack(play_seq2, Duration::from_secs(2))
                            .unwrap();
                    }
                    _ => {
                        let mut g = hub_c.lock().unwrap();
                        let _ = g.plan_member_alignment(2);
                    }
                }
                if i < 350 {
                    ops_c.fetch_add(1, Ordering::Relaxed);
                }
                i += 1;
                if i % 25 == 0 {
                    thread::sleep(Duration::from_millis(1));
                } else {
                    thread::yield_now();
                }
            }
        });

        // Thread 4: Concurrent timeline anchor resolver.
        let hub_q = Arc::clone(&hub);
        let ops_q = Arc::clone(&ops_done);
        let resolver = thread::spawn(move || {
            for i in 0..500u64 {
                let g = hub_q.lock().unwrap();
                let res = g.resolve_playout_anchor(base_o1 + i * 10_000, 0);
                assert!(!matches!(res, PlayoutAnchorResolution::Paused(_)));
                drop(g);
                ops_q.fetch_add(1, Ordering::Relaxed);
                if i % 10 == 0 {
                    thread::yield_now();
                }
            }
        });

        broadcaster.join().unwrap();
        reanchor_worker.join().unwrap();
        churn_worker.join().unwrap();
        resolver.join().unwrap();

        assert_eq!(ops_done.load(Ordering::Relaxed), 1_650);
        // [F13]: Assert real work happened across confirm, stale-reject, abort, deterministic failover, and wire delivery!
        assert!(
            confirmed_ok.load(Ordering::Relaxed) >= 1,
            "stress test must exercise at least 1 real reanchor confirmation"
        );
        assert!(
            stale_rejected.load(Ordering::Relaxed) >= 1,
            "stress test must exercise stale-generation rejection"
        );
        assert!(
            aborted_ok.load(Ordering::Relaxed) >= 1,
            "stress test must exercise at least 1 real reanchor abort + retry"
        );
        assert_eq!(
            failover_phase.load(Ordering::Acquire),
            2,
            "deterministic primary-paused -> backup-wire-delivery barrier must complete"
        );
        assert!(
            producer_switches.load(Ordering::Relaxed) >= 1,
            "stress test must exercise at least 1 real delivered producer failover switch"
        );
        hub.lock().unwrap().stop_all();
        for e in engines.iter() {
            e.lock().unwrap().stop();
        }
        // Verify non-empty wire PTS reception AND strict monotonicity across ALL 3 real loopback receivers,
        // plus explicit wire proof that member 2 received tagged backup producer-2 frames!
        let mut total_wire_frames = 0usize;
        let s2_tags_final = s2.wire_tags.lock().unwrap().clone();
        assert!(
            s2_tags_final.iter().any(|&(_, p, _)| p == 2),
            "s2 wire payload must contain explicit producer-2 failover tag"
        );
        for (idx, sink) in [s1, s2, s3].into_iter().enumerate() {
            let pts_list = sink.stop_and_collect();
            total_wire_frames += pts_list.len();
            assert!(
                !pts_list.is_empty(),
                "member {} must deliver real wire frames during stress test",
                idx + 1
            );
            for win in pts_list.windows(2) {
                assert!(
                    win[1] > win[0],
                    "member {} wire PTS not strictly increasing under concurrent stress: {} -> {}",
                    idx + 1,
                    win[0],
                    win[1]
                );
            }
        }
        assert!(
            total_wire_frames >= 10,
            "stress test must actually transmit wire frames (got {total_wire_frames})"
        );
    }

    #[test]
    fn f2_zero_ms_take_live_writer_drains_in_flight_queued_frame_without_loss() {
        // [F2]/[F10] regression: in 0 ms direct pass-through mode, repeating `enable_sync_timeline(0)`
        // and `disable_sync_timeline()` MUST be an idempotent no-op (never bumping `media_gen`), and
        // `take_live_writer` / `close` MUST NOT invalidate the gate before dropping `queue`, so an
        // already-accepted frame waiting on `stream.lock()` drains cleanly onto the wire (`c5e3bd6`).
        let (mut e1, s1) = spawn_aac_engine(0, true);
        let mut hub = MiPlayGroupSession::default();
        assert!(!hub.is_sync_timeline_enabled());
        hub.attach_live(1, 0, &e1, 64_000).unwrap();

        let gen_before = hub.live[0].gate.current_gen();
        let stream_guard = e1.lock_stream_for_test();
        assert_eq!(hub.broadcast_live(1, &AU, 64_000, 1_024, false), Ok(1));
        // Repeated 0 ms / disable calls while already unsynchronized MUST NOT drop queued frames!
        hub.enable_sync_timeline(0);
        hub.disable_sync_timeline();
        hub.enable_sync_timeline_with_capacity(0, 16);
        assert_eq!(
            hub.live[0].gate.current_gen(),
            gen_before,
            "idempotent 0 ms / disable calls must never bump media_gen"
        );
        let writer = hub.take_live_writer(1).expect("writer handle");
        drop(stream_guard);
        writer.join().unwrap();

        s1.wait_for_pts(1);
        let wire_pts = s1.stop_and_collect();
        assert_eq!(e1.stats().access_units, 1);
        assert_eq!(wire_pts.len(), 1);
        e1.stop();
    }

    #[test]
    fn f3_wait_for_time_offset_ack_handles_zero_max_and_stopped_without_panic() {
        // [F3] regression: `Duration::MAX`, `Duration::ZERO`, and already-stopped/errored engines
        // must never overflow `Instant::now() + timeout` or hang.
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let seq = e1.time_offset_commit_seq();
        // Already committed (`since_seq = 0 < seq`) returns immediately even for Duration::MAX / ZERO.
        let got_max = e1.wait_for_time_offset_ack(0, Duration::MAX).unwrap();
        let got_zero = e1.wait_for_time_offset_ack(0, Duration::ZERO).unwrap();
        assert_eq!(got_max, e1.clock_anchor().0);
        assert_eq!(got_zero, got_max);
        // Unsatisfied with Duration::ZERO times out cleanly without panic.
        assert!(e1.wait_for_time_offset_ack(seq, Duration::ZERO).is_err());

        // Partial write error transitions to Error -> Duration::MAX returns Err immediately!
        e1.inject_next_rtsp_write_fault(true);
        assert!(e1.update_time_offset_us(got_max + 50_000).is_err());
        assert_eq!(e1.stats().state, EngineState::Error as u32);
        assert!(e1.wait_for_time_offset_ack(seq, Duration::MAX).is_err());

        // Stopped engine also returns Err immediately under Duration::MAX.
        e1.stop();
        assert!(e1.wait_for_time_offset_ack(seq, Duration::MAX).is_err());
    }

    #[test]
    fn f4_unified_rtsp_time_offset_tx_slot_serializes_play_and_runtime_updates() {
        // [F4] regression:
        // 1. Overlapping `resume(Some)` / `update_time_offset_us` while a TIME_OFFSET-modifying
        //    transaction is pending is rejected without clobbering the active CSeq.
        // 2. `PLAY(None)` does NOT clear an active pending runtime TIME_OFFSET transaction.
        // 3. `play_trigger_reject_count` increments on non-200 PLAY response while preserving
        //    earlier committed offset.
        use crate::rtsp::WfdSourceRtspSession;

        let mut rtsp = WfdSourceRtspSession::new_with_ack_policy(
            Ipv4Addr::LOCALHOST,
            5000,
            "12345678",
            false,
            AudioCodecPreference::AacOnly,
            true,
            true,
        );
        // Drive RTSP state machine to Ready via unit messages.
        let _ = rtsp.start();
        let feed = |s: &mut WfdSourceRtspSession, raw: &str| {
            let (m, _) = RtspMessage::try_decode(raw.as_bytes()).unwrap();
            s.process_inbound(&m, 1_000_250_000)
        };
        let _ = feed(&mut rtsp, "RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n");
        let _ = feed(
            &mut rtsp,
            "OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nlib_version: 2.0\r\n\r\n",
        );
        let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let _ = feed(
            &mut rtsp,
            &format!(
                "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: {}\r\n\r\n{}",
                m3.len(),
                m3
            ),
        );
        let _ = feed(&mut rtsp, "RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n");
        let _ = feed(&mut rtsp, "RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n");
        let _ = feed(
            &mut rtsp,
            "SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n",
        );
        let _ = feed(
            &mut rtsp,
            "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: 12345678\r\n\r\n",
        );
        let _ = feed(&mut rtsp, "RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n");

        // Prepare runtime TIME_OFFSET -> CSeq 6.
        let prep6 = rtsp.prepare_runtime_time_offset(1_000_500_000);
        assert!(prep6.accepted);
        let cseq6 = rtsp.pending_runtime_time_offset_cseq().unwrap();
        assert!(rtsp.runtime_time_offset_pending());

        // Overlapping `prepare_trigger_play(Some(_))` MUST fail without clearing CSeq 6!
        assert!(!rtsp.prepare_trigger_play(Some(1_000_600_000)).accepted);
        assert_eq!(rtsp.pending_runtime_time_offset_cseq(), Some(cseq6));

        // `prepare_trigger_play(None)` succeeds, tracks `pending_play_cseq` independently, and
        // MUST NOT clear CSeq 6!
        assert!(rtsp.prepare_trigger_play(None).accepted);
        let cseq_play_none = rtsp.pending_play_trigger_cseq().unwrap();
        assert_ne!(cseq_play_none, cseq6);
        assert_eq!(rtsp.pending_runtime_time_offset_cseq(), Some(cseq6));

        // Wrong-kind rollback must NOT clobber CSeq 6.
        assert!(!rtsp.rollback_trigger_play(cseq6));
        assert!(rtsp.runtime_time_offset_pending());

        // 455 for PLAY(None) is tracked cleanly without clobbering pending runtime TIME_OFFSET CSeq 6!
        let _ = feed(
            &mut rtsp,
            &format!("RTSP/1.0 455 Method Not Valid\r\nCSeq: {cseq_play_none}\r\n\r\n"),
        );
        assert_eq!(rtsp.play_trigger_reject_count(), 1);
        assert_eq!(rtsp.play_trigger_offset_reject_count(), 0);
        assert!(!rtsp.play_trigger_pending());
        assert_eq!(rtsp.pending_runtime_time_offset_cseq(), Some(cseq6));

        // 200 OK for CSeq 6 commits cleanly.
        let tr6 = feed(&mut rtsp, &format!("RTSP/1.0 200 OK\r\nCSeq: {cseq6}\r\n\r\n"));
        assert!(tr6.accepted);
        assert_eq!(rtsp.time_offset_us(), Some(1_000_500_000));
        assert!(!rtsp.runtime_time_offset_pending());

        // Prepare PLAY(Some) -> overlapping PLAY(Some) and runtime TIME_OFFSET both rejected!
        let prep_play = rtsp.prepare_trigger_play(Some(1_000_700_000));
        assert!(prep_play.accepted);
        let cseq_play = rtsp.pending_play_trigger_cseq().unwrap();
        assert!(!rtsp.prepare_trigger_play(Some(1_000_800_000)).accepted);
        assert!(!rtsp.prepare_runtime_time_offset(1_000_900_000).accepted);

        // 455 NACK increments play_trigger_reject_count + offset_reject_count and keeps old offset.
        let _ = feed(
            &mut rtsp,
            &format!("RTSP/1.0 455 Method Not Valid\r\nCSeq: {cseq_play}\r\n\r\n"),
        );
        assert_eq!(rtsp.play_trigger_reject_count(), 2);
        assert_eq!(rtsp.play_trigger_offset_reject_count(), 1);
        assert_eq!(rtsp.time_offset_us(), Some(1_000_500_000));
        assert!(!rtsp.runtime_time_offset_pending());
        assert!(!rtsp.play_trigger_pending());
    }

    #[test]
    fn f6_worker_drops_stale_commit_seq_inside_stream_lock_after_external_offset_update() {
        // [F6] + [F13] deterministic stream-lock proof:
        // Park member 1's worker AFTER passing BOTH worker-loop entry check AND `push_adts_guarded`
        // entry check via `set_pre_stream_lock_hook` (right before `stream.lock()`), externally
        // run real `update_time_offset_us` + `200 OK` (`commit_seq: 1 -> 2`), release the hook so
        // the in-flight `commit_seq = 1` frame enters `stream.lock()` and is dropped strictly by
        // the stream-locked re-check, then send a valid post-update frame 2 to prove clean drain!
        let (mut e1, s1) = spawn_aac_engine(250_000, true);
        let o1 = e1.clock_anchor().0;
        let base_cap = o1 + 64_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();

        // Frame 0 aligns member 1 and establishes baseline AU 1 on wire.
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 1);
        s1.wait_for_pts(1);
        assert_eq!(e1.stats().access_units, 1);

        // Install one-shot pre-stream-lock barrier: fires strictly AFTER entry checks and BEFORE `stream.lock()`.
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        e1.set_pre_stream_lock_hook(Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(3));
        })));

        let old_seq = e1.time_offset_commit_seq();
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 1);

        // Wait until worker is 100% proven past both entry checks and paused right before `stream.lock()`.
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("worker must pass entry checks and reach pre-stream-lock hook");

        // While frame 1 (`commit_seq == old_seq`) is parked right before `stream.lock()`,
        // externally advance `commit_seq` over real TCP (`o1 -> o1 - 10_000`, keeping T(2048)-O_new >= next_pts)!
        e1.update_time_offset_us(o1 - 10_000).unwrap();
        e1.wait_for_time_offset_ack(old_seq, Duration::from_secs(2)).unwrap();
        assert!(e1.time_offset_commit_seq() > old_seq);

        // Release frame 1 into `stream.lock()` -> stream-locked guard MUST drop stale `old_seq`!
        release_tx.send(()).unwrap();

        // Send a valid post-update frame 2 (with new `commit_seq`) and wait for it to reach wire:
        // proves worker drained past dropped frame 1 and ONLY 2 total AUs (frame 0 + frame 2) hit wire!
        let rep2 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 2_048,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 42_666),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep2.delivered, 1);
        s1.wait_for_pts(2);

        hub.stop_all();
        assert_eq!(
            e1.stats().access_units,
            2,
            "in-flight stale commit_seq frame 1 must be dropped inside stream.lock()"
        );
        let wire_pts = s1.stop_and_collect();
        assert_eq!(wire_pts.len(), 2);
        e1.stop();
    }

    #[test]
    fn f7_attach_token_resume_seq_and_sync_offset_guards() {
        // [F7] regression:
        // 1. Detach + reattach with same id & O allocates a new `attach_token`; stale
        //    `sync_member_time_offset(id, O)` cannot cancel `PendingReanchor` or clear unverified.
        // 2. `retry_member_alignment` rejects while `PendingReanchor` is active.
        // 3. `confirm_member_reanchor` rejects if the member underwent an unseen pause/resume
        //    (even 0 ms `PLAY(None)` where O and commit_seq didn't change!).
        let (mut e1, _s1) = spawn_aac_engine(250_000, true);
        let (mut e2, _s2) = spawn_aac_engine(0, true);
        let o1 = e1.clock_anchor().0;
        let base_cap = o1 + 64_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();
        let tok1 = hub.member_attach_token(2).unwrap();

        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        let plan1 = rep0.reanchor_plans[0];
        assert_eq!(plan1.attach_token, tok1);

        // `retry_member_alignment` & `sync_member_time_offset` MUST reject while PendingReanchor active!
        assert!(hub.retry_member_alignment(2).is_err());
        assert!(hub.sync_member_time_offset(2, 0).is_err());

        // Detach + reattach member 2 with same id: attach_token strictly increases!
        hub.detach_live(2);
        let plan2 = hub.attach_live_synced(2, 0, &e2, 64_000).unwrap().unwrap();
        let tok2 = hub.member_attach_token(2).unwrap();
        assert!(tok2 > tok1);
        assert_eq!(plan2.attach_token, tok2);
        // Old generation rejected.
        assert!(hub
            .confirm_member_reanchor(2, plan1.generation, plan1.required_time_offset_us)
            .is_err());

        // Execute valid TIME_OFFSET update for plan2, THEN perform an unseen pause + 0 ms resume!
        e2.update_time_offset_us(plan2.required_time_offset_us).unwrap();
        e2.wait_for_time_offset_ack(plan2.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        let play_seq_before = e2.play_ack_seq();
        e2.pause().unwrap();
        e2.resume().unwrap();
        e2.wait_for_play_ack(play_seq_before, Duration::from_secs(2))
            .unwrap();

        // [F7] Symmetric staleness checks across pending_reanchor / abort / confirm / plan:
        // 1. `pending_reanchor` hides the stale plan.
        assert_eq!(hub.pending_reanchor(2), None);
        // 2. Late `abort_member_reanchor` MUST reject and transition cleanly to NeedsAlignment
        //    (NEVER polluting into ReanchorFailed!).
        assert!(
            hub.abort_member_reanchor(2, plan2.generation).is_err(),
            "late abort after unseen pause/resume must be rejected"
        );
        assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::NeedsAlignment));
        // 3. Re-test `confirm_member_reanchor` & `plan_member_alignment` after unseen pause/resume:
        hub.live[1].next_pts = 500_000;
        let plan3 = hub.plan_member_alignment(2).unwrap().unwrap();
        assert!(plan3.generation > plan2.generation);
        e2.update_time_offset_us(plan3.required_time_offset_us).unwrap();
        e2.wait_for_time_offset_ack(plan3.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        let play_seq2 = e2.play_ack_seq();
        e2.pause().unwrap();
        e2.resume().unwrap();
        e2.wait_for_play_ack(play_seq2, Duration::from_secs(2)).unwrap();
        // `plan_member_alignment` MUST NOT return stale `plan3`; it sees the new valid offset and aligns!
        assert_eq!(hub.plan_member_alignment(2).unwrap(), None);
        assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Aligned));
        // Old confirm on plan3 rejected.
        assert!(hub
            .confirm_member_reanchor(2, plan3.generation, plan3.required_time_offset_us)
            .is_err());

        // 4. [F7] `retry_member_alignment` on an `Aligned` member MUST return `Err` WITHOUT
        //    closing the gate or bumping `media_gen` (in-flight queued frame MUST reach wire!).
        let gen_aligned = hub.live[1].gate.current_gen();
        let guard2 = e2.lock_stream_for_test();
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 2);
        assert!(
            hub.retry_member_alignment(2).is_err(),
            "retry_member_alignment must reject already-Aligned member"
        );
        assert_eq!(hub.live[1].gate.current_gen(), gen_aligned);
        assert!(!hub.live[1].gate.is_gated());
        drop(guard2);
        let dl_a = Instant::now() + Duration::from_secs(2);
        while e2.stats().access_units < 1 && Instant::now() < dl_a {
            thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(e2.stats().access_units, 1, "rejected retry on Aligned must not drop queued AU");

        let cur_o2 = e2.clock_anchor().0;
        assert!(
            hub.sync_member_time_offset(2, cur_o2).is_err(),
            "sync_member_time_offset must require a newer commit_seq in synchronized mode"
        );

        hub.stop_all();
        e1.stop();
        e2.stop();
    }

    #[test]
    fn f8_newly_attached_sync_member_cannot_bypass_gate_via_legacy_or_private_broadcast() {
        // [F8] regression:
        // 1. Newly attached member in sync mode (`NeedsAlignment`, gate starts CLOSED) MUST receive
        //    0 frames via legacy `broadcast_live` and via `broadcast_live_synced(private=true)`
        //    even if `O > 0`!
        // 2. Legacy `broadcast_live` on a full queue does NOT advance `next_pts`.
        let (mut e1, s1) = spawn_aac_engine(250_000, true);
        let (mut e2, s2) = spawn_aac_engine(250_000, true);
        let o1 = e1.clock_anchor().0;
        let o2 = e2.clock_anchor().0;
        let base_cap = o1.max(o2) + 80_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        // Both members are NeedsAlignment (unverified) -> legacy & private must deliver 0!
        assert_eq!(hub.broadcast_live(1, &AU, 64_000, 1_024, false), Ok(0));
        assert_eq!(hub.member_next_pts_us(1), Some(64_000));
        assert_eq!(hub.member_next_pts_us(2), Some(64_000));

        let priv_rep = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                true,
            )
            .unwrap();
        assert_eq!(priv_rep.delivered, 0);
        assert_eq!(priv_rep.suppressed_gated, 1);

        // Now align both via public synced frame 0, then stall member 2's queue and call legacy
        // `broadcast_live` -> member 2 drops without advancing `next_pts`!
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 2);
        let pts2_before = hub.member_next_pts_us(2).unwrap();

        let (full_tx, full_rx) = mpsc::sync_channel::<QueuedFrame>(1);
        let keep_real = std::mem::replace(&mut hub.live[1].queue, full_tx);
        assert!(hub.live[1]
            .queue
            .try_send(QueuedFrame {
                bytes: Arc::from(AU.as_slice()),
                pts: 0,
                synchronized: true,
                media_gen: 999,
                commit_seq: 0,
                pause_epoch: 0,
                sync_lpcm: None,
            })
            .is_ok());
        let leg = hub.broadcast_live(1, &AU, 21_333, 1_024, false).unwrap();
        assert_eq!(leg, 1);
        assert_eq!(
            hub.member_next_pts_us(2),
            Some(pts2_before),
            "legacy broadcast_live must not advance next_pts when queue is full"
        );

        hub.live[1].queue = keep_real;
        drop(full_rx);
        let dl = Instant::now() + Duration::from_secs(2);
        while (s1.wire_pts.lock().unwrap().len() < 2 || s2.wire_pts.lock().unwrap().len() < 1)
            && Instant::now() < dl
        {
            thread::sleep(Duration::from_millis(2));
        }
        hub.stop_all();
        assert_eq!(s1.stop_and_collect().len(), 2);
        assert_eq!(s2.stop_and_collect().len(), 1);
        e1.stop();
        e2.stop();
    }

    #[test]
    fn f10_media_gen_never_reused_noop_plan_keeps_in_flight_and_pending_rollback_reopens() {
        // [F10] 3 fixed-interleaving regressions:
        // (a) disable_sync_timeline -> enable_sync_timeline never reuses media_gen (pre-disable
        //     in-flight frame parked on `stream.lock()` is dropped after re-enable).
        // (b) No-op `plan_member_alignment` returning Ok(None) on an already-Aligned member does
        //     NOT bump `media_gen` and does NOT drop a valid in-flight frame parked on `stream.lock()`.
        // (c) External `pending == true` observed during broadcast exits `Aligned -> NeedsAlignment`
        //     so after a 0-byte rollback (unchanged O & commit_seq), the next broadcast re-opens
        //     the gate and resumes delivery cleanly.
        let (e1, s1) = spawn_aac_engine(250_000, true);
        let o1 = e1.clock_anchor().0;
        let base_cap = o1 + 64_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();

        // Frame 0 aligns member 1.
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 1);
        let dl0 = Instant::now() + Duration::from_secs(2);
        while e1.stats().access_units < 1 && Instant::now() < dl0 {
            thread::sleep(Duration::from_millis(1));
        }

        // (b) Hold `stream` lock, enqueue valid frame 1, call no-op `plan_member_alignment(1)`:
        // media_gen MUST NOT change and frame 1 MUST still hit the wire after releasing `stream`!
        let gen_before_noop = hub.live[0].gate.current_gen();
        let stream_guard = e1.lock_stream_for_test();
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 1);
        thread::sleep(Duration::from_millis(25));
        assert_eq!(hub.plan_member_alignment(1).unwrap(), None);
        assert_eq!(
            hub.live[0].gate.current_gen(),
            gen_before_noop,
            "no-op plan_member_alignment must NOT bump media_gen"
        );
        drop(stream_guard);
        let dl1 = Instant::now() + Duration::from_secs(2);
        while e1.stats().access_units < 2 && Instant::now() < dl1 {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(e1.stats().access_units, 2);

        // (a) Hold `stream` lock, enqueue frame 2, then `disable_sync_timeline` -> `enable_sync_timeline`:
        // media_gen strictly increases (never resets to 0 or reuses previous gen) and frame 2 is dropped!
        let gen_before_toggle = hub.live[0].gate.current_gen();
        let stream_guard2 = e1.lock_stream_for_test();
        let rep2 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 2_048,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 42_666),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep2.delivered, 1);
        thread::sleep(Duration::from_millis(25));
        hub.disable_sync_timeline();
        hub.enable_sync_timeline(250_000);
        assert!(hub.live[0].gate.current_gen() > gen_before_toggle);
        drop(stream_guard2);

        // Re-align on epoch 2 (frame 3) so worker drains past dropped frame 2 deterministically.
        let rep3 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 2,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 120_000),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep3.delivered, 1);
        let dl2 = Instant::now() + Duration::from_secs(2);
        while e1.stats().access_units < 3 && Instant::now() < dl2 {
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(
            e1.stats().access_units,
            3,
            "pre-disable frame 2 must be dropped after disable -> enable"
        );

        // (c) [F10]/[F13] Real pending + 0-byte write rollback proof (no manual state writes!):
        // Trigger a real `update_time_offset_us` that sets `snap.pending = true` and pauses on
        // `set_before_rtsp_write_hook`; while genuinely pending, `broadcast_live_synced` observes
        // `snap.pending == true`, suppresses the frame, closes the gate, and exits `Aligned -> NeedsAlignment`;
        // releasing the hook triggers real 0-byte write rollback (unchanged O & commit_seq), and the
        // very next `broadcast_live_synced` cleanly re-opens the gate and delivers frame 4 to wire!
        let (write_entered_tx, write_entered_rx) = mpsc::channel::<()>();
        let (write_release_tx, write_release_rx) = mpsc::channel::<()>();
        let write_release_rx = Mutex::new(write_release_rx);
        e1.inject_next_rtsp_write_fault(false);
        e1.set_before_rtsp_write_hook(Some(Arc::new(move || {
            let _ = write_entered_tx.send(());
            let _ = write_release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(3));
        })));
        let e1_arc = Arc::new(Mutex::new(e1));
        let e1_bg = Arc::clone(&e1_arc);
        let upd_handle = thread::spawn(move || {
            let eng = e1_bg.lock().unwrap();
            eng.update_time_offset_us(o1 + 50_000)
        });
        write_entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("update_time_offset_us must reach before-write hook with pending=true");

        let seq_before_rb = hub.live[0].media.time_offset_snapshot().commit_seq;
        let rep_pending = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 2,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 141_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep_pending.delivered, 0);
        assert_eq!(rep_pending.suppressed_gated, 1);
        assert_eq!(hub.member_sync_state(1), Some(MemberSyncState::NeedsAlignment));
        assert!(hub.live[0].gate.is_gated());

        // Release hook -> 0-byte write fault rolls back `pending=false` with unchanged (O, commit_seq)!
        write_release_tx.send(()).unwrap();
        assert!(upd_handle.join().unwrap().is_err());
        let snap_after_rb = hub.live[0].media.time_offset_snapshot();
        assert!(!snap_after_rb.pending);
        assert_eq!(snap_after_rb.commit_seq, seq_before_rb);
        assert_eq!(snap_after_rb.committed_time_offset_us, o1);

        // Next synchronized frame MUST cleanly re-align, re-open the gate, and reach wire!
        let rep4 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 2,
                    first_sample: 2_048,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 162_666),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep4.delivered, 1);
        assert!(!hub.live[0].gate.is_gated());
        assert_eq!(hub.member_sync_state(1), Some(MemberSyncState::Aligned));

        s1.wait_for_pts(4);
        hub.stop_all();
        assert_eq!(s1.stop_and_collect().len(), 4);
        e1_arc.lock().unwrap().stop();
    }

    #[test]
    fn f11_lpcm_source_rate_mismatch_rejected_without_mutating_timeline() {
        // [F11] regression: LPCM route negotiated at 48_000 Hz must reject 44_100 Hz metadata
        // cleanly before mutating timeline anchor or member next_pts.
        let mut engine = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            true,
            AudioCodecPreference::AutoPreferLowLatency,
            250_000,
        );
        engine.set_media_encryption_enabled(false);
        engine.start(0).unwrap();
        let port = engine.control_port();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_rx = Arc::clone(&stop);
        let rx_h = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(
                format!(
                    "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
                    m3.len(),
                    m3
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_rtsp_msg(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(
                format!(
                    "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n",
                    session
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();
            sock.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
            let mut tmp = [0u8; 4096];
            while !stop_rx.load(Ordering::Acquire) {
                let _ = sock.read(&mut tmp);
            }
        });
        let dl = Instant::now() + Duration::from_secs(5);
        while engine.stats().state != EngineState::Streaming as u32 && Instant::now() < dl {
            thread::sleep(Duration::from_millis(5));
        }

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &engine, 64_000).unwrap();

        let pcm = vec![0x33u8; 4_096];
        let err = hub.broadcast_live_synced(
            1,
            &pcm,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 0,
                sample_count: 1_024,
                source_rate: 44_100, // mismatched vs negotiated 48_000!
                capture_clock_us: Some(engine.clock_anchor().0),
            },
            false,
        );
        assert_eq!(
            err,
            Err("LPCM source sample rate does not match negotiated route rate")
        );
        assert!(hub.timeline().latest().is_none());
        assert_eq!(hub.member_next_pts_us(1), Some(64_000));

        hub.stop_all();
        stop.store(true, Ordering::Release);
        rx_h.join().unwrap();
        engine.stop();
    }

    #[test]
    fn f9_cross_route_private_probe_and_rejected_probe_preserve_public_routing() {
        // [F9] regression:
        // 1. Cross-route: AAC route at s=0 ([0,1024)), V2 LPCM route advances to s=4096.
        //    AAC private probe at s=4096 MUST be rejected (cannot borrow V2 route's frontier!),
        //    and subsequent AAC public s=1024 delivers with strictly monotonic wire PTS.
        // 2. Same-route 2 members (AAC 1 & 2): frame 0 delivers to both; member 2 submits an
        //    invalid private probe (s=960_000) -> Err WITHOUT setting `member2.private = true`;
        //    next public frame from member 1 still delivers to BOTH (delivered == 2)!
        let (mut e_aac1, s_aac1) = spawn_aac_engine(250_000, true);
        let (mut e_aac2, s_aac2) = spawn_aac_engine(250_000, true);

        let mut e_v2 = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            true,
            AudioCodecPreference::AutoPreferLowLatency,
            250_000,
        );
        e_v2.set_media_encryption_enabled(false);
        e_v2.start(0).unwrap();
        let v2_port = e_v2.control_port();
        let v2_stop = Arc::new(AtomicBool::new(false));
        let v2_stop_rx = Arc::clone(&v2_stop);
        let v2_h = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, v2_port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: {}\r\n\r\n{}", m3.len(), m3).as_bytes()).unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_rtsp_msg(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session).as_bytes()).unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();
            sock.set_read_timeout(Some(Duration::from_millis(15))).unwrap();
            let mut tmp = [0u8; 4096];
            while !v2_stop_rx.load(Ordering::Acquire) {
                let _ = sock.read(&mut tmp);
            }
        });
        let dl = Instant::now() + Duration::from_secs(5);
        while e_v2.stats().state != EngineState::Streaming as u32 && Instant::now() < dl {
            thread::sleep(Duration::from_millis(5));
        }

        let max_o = e_aac1
            .clock_anchor()
            .0
            .max(e_aac2.clock_anchor().0)
            .max(e_v2.clock_anchor().0);
        let base_cap = max_o + 100_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e_aac1, 64_000).unwrap();
        hub.attach_live(2, 0, &e_aac2, 64_000).unwrap();
        hub.attach_live(3, 0, &e_v2, 64_000).unwrap();

        // AAC public frame 0 covers [0, 1024) on AAC route; delivers to BOTH 1 & 2.
        let rep0 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep0.delivered, 2);

        // V2 LPCM route jumps ahead to [4096, 5120), pulling global `latest_end_sample` to 5120.
        let pcm = vec![0x11u8; 4_096];
        let rep_v2 = hub
            .broadcast_live_synced(
                3,
                &pcm,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 4_096,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 85_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep_v2.delivered, 1);

        // AAC member 1 private probe at s=4096 MUST be rejected (AAC route frontier is still 1024!).
        assert!(hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 4_096,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                true,
            )
            .is_err());

        // AAC member 2 submits invalid private probe s=960_000 -> MUST reject WITHOUT mutating `private=true`!
        assert!(hub
            .broadcast_live_synced(
                2,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 960_000,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                true,
            )
            .is_err());

        // Next public AAC frame s=1024 from member 1 MUST STILL deliver to BOTH 1 and 2!
        let rep1 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep1.delivered, 2, "rejected private probe on member 2 must not exclude it from public broadcast");

        s_aac1.wait_for_pts(2);
        s_aac2.wait_for_pts(2);
        hub.stop_all();
        v2_stop.store(true, Ordering::Release);
        v2_h.join().unwrap();
        let pts1 = s_aac1.stop_and_collect();
        let pts2 = s_aac2.stop_and_collect();
        assert_eq!(pts1.len(), 2);
        assert_eq!(pts2.len(), 2);
        assert!(pts1[1] > pts1[0], "AAC wire PTS must stay monotonic: {pts1:?}");
        assert!(pts2[1] > pts2[0], "AAC member 2 wire PTS must stay monotonic: {pts2:?}");
        e_aac1.stop();
        e_aac2.stop();
        e_v2.stop();
    }

    #[test]
    fn f1_delayed_old_worker_exit_never_clears_new_groups_valid_lpcm_pending() {
        // [F1] P0 delayed-exit regression:
        // Park Group A's V2 1024-sample frame right before `stream.lock()` via `set_pre_stream_lock_hook`,
        // call `take_live_writer` (do NOT join yet!), attach the SAME engine to brand-new Group B,
        // send 1536 samples in Group B and wait for Group B's first AU to hit wire (proving
        // `[1024, 1536)` 512-sample tail IS sitting inside `lpcm_pending`), THEN release and join
        // Group A's delayed worker, and feed Group B `s=1536` + `s=2048` (512 samples each):
        // Group B's second wire AU MUST start at sample `1024` (~335_333 us), zero samples lost!
        let mut engine = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            true,
            AudioCodecPreference::AutoPreferLowLatency,
            250_000,
        );
        engine.set_media_encryption_enabled(false);
        engine.start(0).unwrap();
        let port = engine.control_port();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_rx = Arc::clone(&stop);
        let received = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
        let received_rx = Arc::clone(&received);

        let rx_h = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: {}\r\n\r\n{}", m3.len(), m3).as_bytes()).unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_rtsp_msg(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session).as_bytes()).unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

            sock.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
            let mut tmp = [0u8; 8192];
            while !stop_rx.load(Ordering::Acquire) {
                while !buf.is_empty() {
                    if buf[0] == 0x24 {
                        if buf.len() < 4 {
                            break;
                        }
                        let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                        if buf.len() < 4 + len {
                            break;
                        }
                        let rtp = &buf[4..4 + len];
                        if rtp.len() >= 12 {
                            for pkt in rtp[12..].chunks_exact(188) {
                                let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                                let pusi = (pkt[1] & 0x40) != 0;
                                if pid == 0x1100 && pusi {
                                    let afc = (pkt[3] >> 4) & 0x03;
                                    let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                                    if off + 16 <= 188 && pkt[off..off + 3] == [0, 0, 1] {
                                        let pts_90k = decode_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                        let pes_pts_us = (pts_90k as u128 * 1_000_000 / 90_000) as u64;
                                        let hdr_len = pkt[off + 8] as usize;
                                        let pay = off + 9 + hdr_len;
                                        let sample_off = if pkt[pay + 1] == 0x03 { pay + 32 } else { pay + 18 };
                                        let first_s = u32::from_le_bytes(
                                            pkt[sample_off..sample_off + 4].try_into().unwrap(),
                                        ) as u64;
                                        received_rx.lock().unwrap().push((first_s, pes_pts_us));
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if let Some(cseq) = msg.cseq() {
                            let _ = sock.write_all(
                                format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", cseq).as_bytes(),
                            );
                        }
                    } else {
                        break;
                    }
                }
                match sock.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(ref e)
                        if e.kind() == ErrorKind::WouldBlock
                            || e.kind() == ErrorKind::TimedOut
                            || e.kind() == ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });

        let dl = Instant::now() + Duration::from_secs(5);
        while engine.stats().state != EngineState::Streaming as u32 && Instant::now() < dl {
            thread::sleep(Duration::from_millis(5));
        }

        let make_pcm = |first_s: u32, count: usize| -> Vec<u8> {
            let mut v = Vec::with_capacity(count * 4);
            for i in 0..count {
                v.extend_from_slice(&(first_s + i as u32).to_le_bytes());
            }
            v
        };

        let o = engine.clock_anchor().0;
        // Group A establishes AU0 frame_bytes = 4096 (1024 samples), then parks a 2nd 1024-sample
        // frame right before `stream.lock()`.
        let mut group_a = MiPlayGroupSession::default();
        group_a.enable_sync_timeline(250_000);
        group_a.attach_live(1, 0, &engine, 64_000).unwrap();
        let cap_a = o + 64_000 - 250_000;
        let a_init = make_pcm(99_000, 1_024);
        group_a
            .broadcast_live_synced(
                1,
                &a_init,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_a),
                },
                false,
            )
            .unwrap();
        let dl0 = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().is_empty() && Instant::now() < dl0 {
            thread::sleep(Duration::from_millis(2));
        }

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        engine.set_pre_stream_lock_hook(Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(3));
        })));
        let a_stalled = make_pcm(88_000, 1_024);
        group_a
            .broadcast_live_synced(
                1,
                &a_stalled,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_a + 21_333),
                },
                false,
            )
            .unwrap();
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Group A worker must park at pre_stream_lock_hook");

        // Detach Group A WITHOUT joining yet!
        let old_worker_a = group_a.take_live_writer(1).unwrap();

        // Brand-new Group B immediately reuses the SAME engine, sends 1536 samples [0, 1536),
        // and waits for Group B's first AU ([0, 1024)) to arrive on wire -> [1024, 1536) is now in pending!
        let mut group_b = MiPlayGroupSession::default();
        group_b.enable_sync_timeline(250_000);
        group_b.attach_live(1, 0, &engine, 314_000).unwrap();
        let cap_b = o + 314_000 - 250_000;
        let b_1536 = make_pcm(0, 1_536);
        group_b
            .broadcast_live_synced(
                1,
                &b_1536,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_536,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_b),
                },
                false,
            )
            .unwrap();
        let dl1 = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().len() < 2 && Instant::now() < dl1 {
            thread::sleep(Duration::from_millis(2));
        }

        // NOW release Group A's delayed worker and join it! Its soft-drop & exit MUST NOT wipe Group B's [1024, 1536) tail!
        release_tx.send(()).unwrap();
        old_worker_a.join().unwrap();
        group_a.stop_all();

        // Feed Group B `s=1536` (512 samples) + `s=2048` (512 samples):
        // Group B's second AU MUST start at sample 1024 (~335_333 us), NOT 1536 (~346_000 us)!
        let b_s1536 = make_pcm(1_536, 512);
        let b_s2048 = make_pcm(2_048, 512);
        group_b
            .broadcast_live_synced(
                1,
                &b_s1536,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_536,
                    sample_count: 512,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_b + 32_000),
                },
                false,
            )
            .unwrap();
        group_b
            .broadcast_live_synced(
                1,
                &b_s2048,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 2_048,
                    sample_count: 512,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_b + 42_666),
                },
                false,
            )
            .unwrap();

        let dl2 = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().len() < 3 && Instant::now() < dl2 {
            thread::sleep(Duration::from_millis(2));
        }

        group_b.stop_all();
        stop.store(true, Ordering::Release);
        rx_h.join().unwrap();
        engine.stop();

        let got = received.lock().unwrap().clone();
        assert_eq!(got.len(), 3);
        assert_eq!(got[1].0, 0);
        assert!(got[1].1.abs_diff(314_000) <= 20);
        assert_eq!(
            got[2].0, 1_024,
            "Group B second AU must start at 1024 (delayed Group A worker must NOT clear Group B pending!)"
        );
        assert!(
            got[2].1.abs_diff(335_333) <= 20,
            "Group B second AU PTS {} must be ~335_333 us",
            got[2].1
        );
    }

    #[test]
    fn f9_queue_full_private_probe_preserves_public_broadcast_reception() {
        // [F9] queue-full regression: when member 2's queue is full and a valid private probe
        // returns `Ok(delivered = 0, dropped_queue_full = 1)`, member 2 MUST NOT flip to
        // `private = true` and MUST continue receiving member 1's subsequent public broadcasts!
        let (mut e1, s1) = spawn_aac_engine(250_000, true);
        let (mut e2, s2) = spawn_aac_engine(250_000, true);
        let max_o = e1.clock_anchor().0.max(e2.clock_anchor().0);
        let base_cap = max_o + 80_000 - 250_000;

        let mut hub = MiPlayGroupSession::default();
        hub.enable_sync_timeline(250_000);
        hub.attach_live(1, 0, &e1, 64_000).unwrap();
        hub.attach_live(2, 0, &e2, 64_000).unwrap();

        // Park member 2's worker on frame 0 so its 3-slot bounded queue fills with frames 1, 2, 3.
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        e2.set_pre_stream_lock_hook(Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(3));
        })));

        for i in 0..4u64 {
            let rep = hub
                .broadcast_live_synced(
                    1,
                    &AU,
                    SourceFrameMeta {
                        source_epoch: 1,
                        first_sample: i * 1_024,
                        sample_count: 1_024,
                        source_rate: 48_000,
                        capture_clock_us: Some(base_cap + i * 21_333),
                    },
                    false,
                )
                .unwrap();
            assert_eq!(rep.delivered, 2);
            if i == 0 {
                entered_rx
                    .recv_timeout(Duration::from_secs(2))
                    .expect("member 2 worker must park on frame 0");
                // Also wait for member 1 to drain frame 0 onto wire so member 1's 3-slot queue is
                // guaranteed completely empty before frames 1, 2, 3 are submitted!
                s1.wait_for_pts(1);
            }
        }

        // Now all 3 queue slots on member 2 are full! Submit a valid private probe at frontier 4096:
        let probe_rep = hub
            .broadcast_live_synced(
                2,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 4_096,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 85_333),
                },
                true,
            )
            .unwrap();
        assert_eq!(probe_rep.delivered, 0);
        assert_eq!(probe_rep.dropped_queue_full, 1);

        // Release member 2 and wait for all 4 queued public frames to hit wire.
        release_tx.send(()).unwrap();
        s1.wait_for_pts(4);
        s2.wait_for_pts(4);

        // Member 1 broadcasts public frame 4 (s=4096): member 2 MUST still receive it (`delivered == 2`)!
        let rep4 = hub
            .broadcast_live_synced(
                1,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 4_096,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 85_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(
            rep4.delivered, 2,
            "dropped_queue_full private probe on member 2 must NOT exclude it from public broadcast"
        );
        s1.wait_for_pts(5);
        s2.wait_for_pts(5);

        hub.stop_all();
        assert_eq!(s1.stop_and_collect().len(), 5);
        assert_eq!(s2.stop_and_collect().len(), 5);
        e1.stop();
        e2.stop();
    }

    #[test]
    fn f1_delayed_zero_ms_worker_never_clobbers_new_synced_groups_lpcm_pending() {
        // [P0 · F1] cross-mode reuse regression (exact Codex R4 counterexample):
        // Group A (default 0 ms pass-through) emits AU 0 (`99_000`), parks AU 1 (`88_000`) on
        // `pre_stream_lock_hook`, enqueues AU 2 (`77_000`), and calls `take_live_writer(1)`
        // WITHOUT joining. Synchronized Group B immediately reuses the SAME engine, sends
        // `[0, 1536)` and waits for B's first AU on wire (`[1024, 1536)` is now in pending).
        // Releasing & joining Group A's delayed 0 ms worker MUST NOT write `88_000`/`77_000` to
        // the wire and MUST NOT clear Group B's pending `[1024, 1536)` tail!
        let mut engine = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            true,
            AudioCodecPreference::AutoPreferLowLatency,
            250_000,
        );
        engine.set_media_encryption_enabled(false);
        engine.start(0).unwrap();
        let port = engine.control_port();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_rx = Arc::clone(&stop);
        let received = Arc::new(Mutex::new(Vec::<(u64, u64)>::new()));
        let received_rx = Arc::clone(&received);

        let rx_h = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: {}\r\n\r\n{}", m3.len(), m3).as_bytes()).unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_rtsp_msg(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session).as_bytes()).unwrap();
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            let _ = read_rtsp_msg(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

            sock.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
            let mut tmp = [0u8; 8192];
            while !stop_rx.load(Ordering::Acquire) {
                while !buf.is_empty() {
                    if buf[0] == 0x24 {
                        if buf.len() < 4 {
                            break;
                        }
                        let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                        if buf.len() < 4 + len {
                            break;
                        }
                        let rtp = &buf[4..4 + len];
                        if rtp.len() >= 12 {
                            for pkt in rtp[12..].chunks_exact(188) {
                                let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                                let pusi = (pkt[1] & 0x40) != 0;
                                if pid == 0x1100 && pusi {
                                    let afc = (pkt[3] >> 4) & 0x03;
                                    let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                                    if off + 16 <= 188 && pkt[off..off + 3] == [0, 0, 1] {
                                        let pts_90k = decode_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                        let pes_pts_us = (pts_90k as u128 * 1_000_000 / 90_000) as u64;
                                        let hdr_len = pkt[off + 8] as usize;
                                        let pay = off + 9 + hdr_len;
                                        let sample_off = if pkt[pay + 1] == 0x03 { pay + 32 } else { pay + 18 };
                                        let first_s = u32::from_le_bytes(
                                            pkt[sample_off..sample_off + 4].try_into().unwrap(),
                                        ) as u64;
                                        received_rx.lock().unwrap().push((first_s, pes_pts_us));
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if let Some(cseq) = msg.cseq() {
                            let _ = sock.write_all(
                                format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", cseq).as_bytes(),
                            );
                        }
                    } else {
                        break;
                    }
                }
                match sock.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(ref e)
                        if e.kind() == ErrorKind::WouldBlock
                            || e.kind() == ErrorKind::TimedOut
                            || e.kind() == ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });

        let dl = Instant::now() + Duration::from_secs(5);
        while engine.stats().state != EngineState::Streaming as u32 && Instant::now() < dl {
            thread::sleep(Duration::from_millis(5));
        }

        let make_pcm = |first_s: u32, count: usize| -> Vec<u8> {
            let mut v = Vec::with_capacity(count * 4);
            for i in 0..count {
                v.extend_from_slice(&(first_s + i as u32).to_le_bytes());
            }
            v
        };

        let o = engine.clock_anchor().0;
        // Group A stays in default 0 ms direct pass-through mode!
        let mut group_a = MiPlayGroupSession::default();
        assert!(!group_a.is_sync_timeline_enabled());
        group_a.attach_live(1, 0, &engine, 64_000).unwrap();
        let a_init = make_pcm(99_000, 1_024);
        assert_eq!(group_a.broadcast_live(1, &a_init, 64_000, 1_024, false), Ok(1));
        let dl0 = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().is_empty() && Instant::now() < dl0 {
            thread::sleep(Duration::from_millis(2));
        }

        // Park Group A's 2nd 0 ms frame (`88_000`) at `pre_stream_lock_hook` and enqueue 3rd (`77_000`)!
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        engine.set_pre_stream_lock_hook(Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(3));
        })));
        let a_stalled = make_pcm(88_000, 1_024);
        let a_queued = make_pcm(77_000, 1_024);
        assert_eq!(group_a.broadcast_live(1, &a_stalled, 85_333, 1_024, false), Ok(1));
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("0 ms Group A worker must park at pre_stream_lock_hook");
        assert_eq!(group_a.broadcast_live(1, &a_queued, 106_666, 1_024, false), Ok(1));

        // Detach Group A WITHOUT joining yet!
        let old_worker_a = group_a.take_live_writer(1).unwrap();

        // Synchronized Group B immediately reuses the SAME engine (claiming `active_live_attach_token`),
        // sends `[0, 1536)` and waits for B's first AU (`[0, 1024)`) on wire -> `[1024, 1536)` is in pending!
        let mut group_b = MiPlayGroupSession::default();
        group_b.enable_sync_timeline(250_000);
        group_b.attach_live(1, 0, &engine, 314_000).unwrap();
        let cap_b = o + 314_000 - 250_000;
        let b_1536 = make_pcm(0, 1_536);
        group_b
            .broadcast_live_synced(
                1,
                &b_1536,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_536,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_b),
                },
                false,
            )
            .unwrap();
        let dl1 = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().len() < 2 && Instant::now() < dl1 {
            thread::sleep(Duration::from_millis(2));
        }

        // Release and join Group A's delayed 0 ms worker -> engine fence MUST drop `88_000` & `77_000`
        // WITHOUT writing to TCP and WITHOUT touching Group B's pending `[1024, 1536)` tail!
        release_tx.send(()).unwrap();
        old_worker_a.join().unwrap();
        group_a.stop_all();

        let b_s1536 = make_pcm(1_536, 512);
        let b_s2048 = make_pcm(2_048, 512);
        group_b
            .broadcast_live_synced(
                1,
                &b_s1536,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_536,
                    sample_count: 512,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_b + 32_000),
                },
                false,
            )
            .unwrap();
        group_b
            .broadcast_live_synced(
                1,
                &b_s2048,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 2_048,
                    sample_count: 512,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_b + 42_666),
                },
                false,
            )
            .unwrap();
        let dl2 = Instant::now() + Duration::from_secs(2);
        while received.lock().unwrap().len() < 3 && Instant::now() < dl2 {
            thread::sleep(Duration::from_millis(2));
        }

        group_b.stop_all();
        stop.store(true, Ordering::Release);
        rx_h.join().unwrap();
        engine.stop();

        let got = received.lock().unwrap().clone();
        assert_eq!(
            got.len(),
            3,
            "delayed 0 ms Group A frames 88000/77000 must NEVER hit wire after Group B reuses engine: {got:?}"
        );
        assert_eq!(got[0].0, 99_000);
        assert_eq!(got[1].0, 0);
        assert!(got[1].1.abs_diff(314_000) <= 20);
        assert_eq!(
            got[2].0, 1_024,
            "Group B second AU must start at 1024 (delayed 0 ms Group A worker must NOT clear B's pending!)"
        );
        assert!(
            got[2].1.abs_diff(335_333) <= 20,
            "Group B second AU PTS {} must be ~335_333 us",
            got[2].1
        );
    }

    #[test]
    fn f1_failed_attach_synced_preserves_prior_groups_active_attach_token() {
        // [P1] regression: a failing `attach_live_synced` on Group B MUST NOT steal
        // `active_live_attach_token` from an active or draining Group A!
        // Part A: 0 ms Group A sends frame 0 -> Sync Group B fails `attach_live_synced(MAX_SAFE_PTS_US+100)`
        // -> Group A sends 2 more frames and detaches -> all 3 frames arrive on wire!
        let (mut e1, s1) = spawn_aac_engine(250_000, true);
        let (mut e_anchor, _s_anchor) = spawn_aac_engine(250_000, true);
        let o_a = e_anchor.clock_anchor().0;

        let mut group_a = MiPlayGroupSession::default();
        group_a.attach_live(1, 0, &e1, 64_000).unwrap();
        assert_eq!(group_a.broadcast_live(1, &AU, 64_000, 1_024, false), Ok(1));
        s1.wait_for_pts(1);

        // Seed active epoch on Sync Group B so `attach_live_synced(MAX_SAFE_PTS_US + 100)` returns Err.
        let mut group_b = MiPlayGroupSession::default();
        group_b.enable_sync_timeline(250_000);
        group_b.attach_live(9, 0, &e_anchor, 64_000).unwrap();
        group_b
            .broadcast_live_synced(
                9,
                &AU,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(o_a + 64_000 - 250_000),
                },
                false,
            )
            .unwrap();
        assert!(group_b
            .attach_live_synced(1, 0, &e1, MAX_SAFE_PTS_US + 100)
            .is_err());

        // Group A MUST still own `e1`: next 2 frames + detach drain MUST all hit wire (3 total)!
        assert_eq!(group_a.broadcast_live(1, &AU, 85_333, 1_024, false), Ok(1));
        assert_eq!(group_a.broadcast_live(1, &AU, 106_666, 1_024, false), Ok(1));
        group_a.take_live_writer(1).unwrap().join().unwrap();
        s1.wait_for_pts(3);
        assert_eq!(s1.stop_and_collect().len(), 3);

        // Part B: 0 ms Group A parks frame 0 at `pre_stream_lock_hook` -> `take_live_writer` without
        // join -> Sync Group B fails `attach_live_synced` -> release & join Group A -> drains 1 AU!
        let (mut e2, s2) = spawn_aac_engine(250_000, true);
        let mut group_a2 = MiPlayGroupSession::default();
        group_a2.attach_live(1, 0, &e2, 64_000).unwrap();
        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        e2.set_pre_stream_lock_hook(Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(3));
        })));
        assert_eq!(group_a2.broadcast_live(1, &AU, 64_000, 1_024, false), Ok(1));
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Group A2 frame 0 must park at pre_stream_lock_hook");
        let w_a2 = group_a2.take_live_writer(1).unwrap();

        assert!(group_b
            .attach_live_synced(2, 0, &e2, MAX_SAFE_PTS_US + 100)
            .is_err());

        release_tx.send(()).unwrap();
        w_a2.join().unwrap();
        s2.wait_for_pts(1);
        assert_eq!(s2.stop_and_collect().len(), 1);

        group_a.stop_all();
        group_a2.stop_all();
        group_b.stop_all();
        e1.stop();
        e2.stop();
        e_anchor.stop();
    }

    #[test]
    fn f1_new_attach_waits_for_in_flight_stream_lock_write_before_returning() {
        // [P1 · F1] strict happens-before regression:
        // Block 0 ms Group A's worker INSIDE `stream.lock()` (after passing `allows_dispatch`,
        // before TCP write) via `set_in_stream_lock_hook`, enqueue a 2nd frame `77_000`, detach
        // Group A without join, and invoke Group B `attach_live` on a background thread:
        // 1. Group B's `attach_live` MUST NOT return while Group A's in-flight `stream.lock()`
        //    write is still blocked.
        // 2. Releasing Group A's write lets `88_000` finish first, THEN Group B's `attach_live`
        //    returns `Ok(())`.
        // 3. After Group B returns, ZERO late frames from Group A (`77_000`) hit TCP!
        let (e1, s1) = spawn_aac_engine(250_000, true);
        let e1 = Arc::new(Mutex::new(e1));
        let o = e1.lock().unwrap().clock_anchor().0;

        let mut group_a = MiPlayGroupSession::default();
        group_a.attach_live(1, 0, &e1.lock().unwrap(), 64_000).unwrap();

        let (entered_tx, entered_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let release_rx = Mutex::new(release_rx);
        e1.lock().unwrap().set_in_stream_lock_hook(Some(Arc::new(move || {
            let _ = entered_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(Duration::from_secs(3));
        })));

        let au_a_inflight = make_tagged_stress_adts(1, 88_000);
        let au_a_queued = make_tagged_stress_adts(1, 77_000);
        assert_eq!(
            group_a.broadcast_live(1, &au_a_inflight, 64_000, 1_024, false),
            Ok(1)
        );
        entered_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Group A frame 88000 must reach in_stream_lock_hook");

        // Ensure queued Group A frame `77_000` cannot race ahead of Group B's `attach_live`
        // to re-acquire `stream.lock()` right after `88_000` releases it: if Group A's worker
        // reaches `pre_stream_lock_hook` for `77_000`, park it there until Group B returns.
        let (pre_release_tx, pre_release_rx) = mpsc::channel::<()>();
        let pre_release_rx = Mutex::new(pre_release_rx);
        e1.lock()
            .unwrap()
            .set_pre_stream_lock_hook(Some(Arc::new(move || {
                let _ = pre_release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(3));
            })));

        assert_eq!(
            group_a.broadcast_live(1, &au_a_queued, 85_333, 1_024, false),
            Ok(1)
        );
        let old_worker_a = group_a.take_live_writer(1).unwrap();

        // Spawn Group B `attach_live` while Group A holds `stream.lock()`!
        let e1_b = Arc::clone(&e1);
        let (attached_tx, attached_rx) = mpsc::channel::<()>();
        let b_handle = thread::spawn(move || {
            let mut group_b = MiPlayGroupSession::default();
            group_b.enable_sync_timeline(250_000);
            group_b
                .attach_live(1, 0, &e1_b.lock().unwrap(), 314_000)
                .unwrap();
            let _ = attached_tx.send(());
            group_b
        });

        // Group B's `attach_live` MUST block until Group A finishes writing `88_000`!
        assert!(
            attached_rx.recv_timeout(Duration::from_millis(60)).is_err(),
            "Group B attach_live must wait for Group A's in-flight stream.lock() write to finish"
        );

        // Release Group A's in-flight write -> `88_000` writes & drops `stream.lock()` -> Group B returns!
        release_tx.send(()).unwrap();
        attached_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("Group B attach_live must return once Group A releases stream.lock()");
        let mut group_b = b_handle.join().unwrap();

        // Now release any `77_000` parked at `pre_stream_lock_hook`, join Group A's old worker
        // (`77_000` is fenced off and dropped!), and clear any unused hook before Group B writes.
        let _ = pre_release_tx.send(());
        old_worker_a.join().unwrap();
        e1.lock().unwrap().set_pre_stream_lock_hook(None);
        group_a.stop_all();

        let au_b_first = make_tagged_stress_adts(2, 1);
        let cap_b = o + 314_000 - 250_000;
        assert_eq!(
            group_b
                .broadcast_live_synced(
                    1,
                    &au_b_first,
                    SourceFrameMeta {
                        source_epoch: 1,
                        first_sample: 0,
                        sample_count: 1_024,
                        source_rate: 48_000,
                        capture_clock_us: Some(cap_b),
                    },
                    false,
                )
                .unwrap()
                .delivered,
            1
        );

        let deadline = Instant::now() + Duration::from_secs(3);
        while !s1
            .wire_tags
            .lock()
            .unwrap()
            .iter()
            .any(|&(_, producer, submit_id)| producer == 2 && submit_id == 1)
        {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for Group B frame (2, 1): {:?}",
                s1.wire_tags.lock().unwrap()
            );
            thread::sleep(Duration::from_millis(5));
        }

        group_b.stop_all();
        let tags = s1.wire_tags.lock().unwrap().clone();
        let pts = s1.stop_and_collect();
        let pairs: Vec<(u64, u64)> = tags.iter().map(|t| (t.1, t.2)).collect();
        assert_eq!(
            pts.len(),
            2,
            "queued Group A frame 77000 must NEVER hit TCP: {tags:?}"
        );
        assert_eq!(
            pairs,
            vec![(1, 88_000), (2, 1)],
            "in-flight A frame must arrive first and Group B frame must follow with zero late A frames: {tags:?}"
        );
        e1.lock().unwrap().stop();
    }
}

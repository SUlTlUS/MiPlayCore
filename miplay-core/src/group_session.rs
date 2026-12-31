//! Group session aligned with HyperOS 2.0 `mirror::MultiMirrorDisplay`
//! and `mirror::audioSender::WritePacket` (`IsFirstWrite()` 1-second replay).

use crate::audio_formats::AudioEncodeType;
use crate::history::{AudioHistoryBuffer, HistoryPacket};
use crate::session::{EngineState, MediaSender, MiPlayEngineStats, MiPlayStreamEngine};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Route {
    channel: u32,
    codec: AudioEncodeType,
    rate: u32,
    v2: bool,
}

struct LiveMember {
    id: u64,
    route: Route,
    media: MediaSender,
    queue: mpsc::SyncSender<(Arc<[u8]>, u64)>,
    worker: std::thread::JoinHandle<()>,
    last_broadcast: Option<Instant>,
    // A late joiner's TIME_OFFSET is relative to its own pre-warmed stream.
    next_pts: u64,
    last_source: Option<(u64, u64, u64)>,
    private: bool,
}

impl LiveMember {
    fn close(self) {
        drop(self.queue);
        let _ = self.worker.join();
    }

    fn target_pts(&mut self, source: u64, pts: u64, duration: u64) -> u64 {
        let mapped = match self.last_source {
            Some((id, input, output)) if id == source && pts > input =>
                output.saturating_add(pts - input).max(self.next_pts),
            _ => self.next_pts,
        };
        self.last_source = Some((source, pts, mapped));
        self.next_pts = mapped.saturating_add(duration);
        mapped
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

impl MiPlayGroupSession {
    pub fn new(late_join_backfill_us: u64) -> Self {
        Self {
            aac_history: AudioHistoryBuffer::default(),
            lpcm_history: AudioHistoryBuffer::default(),
            members: Vec::new(),
            live: Vec::new(),
            late_join_backfill_us,
        }
    }

    /// Attach a negotiated, pre-warmed stream. The host retains control ownership.
    /// Each channel/format has one producer. Other inputs stay hot for failover.
    pub fn attach_live(&mut self, id: u64, channel: u32, engine: &MiPlayStreamEngine,
                       first_pts_us: u64) -> Result<(), &'static str> {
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
        let output = media.clone();
        let (queue, rx) = mpsc::sync_channel::<(Arc<[u8]>, u64)>(3);
        let worker = std::thread::Builder::new().name(format!("miplay-{id}")).spawn(move || {
            while let Ok((bytes, pts)) = rx.recv() {
                if !output.active() { continue; }
                let result = match codec {
                    AudioEncodeType::Aac => output.push_adts(&bytes, pts),
                    AudioEncodeType::AacEld => output.push_aac_eld(&bytes, rate, pts),
                    AudioEncodeType::Lpcm => output.push_pcm16(&bytes, rate, pts),
                    _ => unreachable!(),
                };
                if result.is_err() { break; }
            }
        }).map_err(|_| "cannot start media worker")?;
        self.live.push(LiveMember {
            id, route, media, queue, worker, last_broadcast: None,
            next_pts: first_pts_us, last_source: None, private: false,
        });
        Ok(())
    }

    // Remove the route under the hub lock. The caller can join the socket writer
    // outside that lock, so a slow disconnect never stalls other speakers.
    pub fn take_live_writer(&mut self, id: u64) -> Option<std::thread::JoinHandle<()>> {
        let index = self.live.iter().position(|m| m.id == id)?;
        let member = self.live.remove(index);
        drop(member.queue);
        Some(member.worker)
    }

    pub fn detach_live(&mut self, id: u64) -> bool {
        let Some(worker) = self.take_live_writer(id) else { return false };
        let _ = worker.join();
        true
    }

    /// Submit an encoded AU or stereo PCM frame. A private input (latency probe)
    /// neither contributes to nor receives the common broadcast.
    pub fn broadcast_live(&mut self, id: u64, bytes: &[u8], pts: u64, samples: u32,
                          private: bool) -> Result<usize, &'static str> {
        let now = Instant::now();
        let source = self.live.iter_mut().find(|m| m.id == id).ok_or("unknown member")?;
        if source.worker.is_finished() { return Err("media worker stopped"); }
        if bytes.is_empty() || samples == 0 { return Err("empty frame"); }
        if !source.media.streaming() { return Err("member disconnected"); }
        if !source.media.active() { return Ok(0); }
        source.private = private;
        let route = source.route;
        if private {
            source.last_broadcast = None;
        } else {
            if self.live.iter().any(|m| m.id != id && m.route == route &&
                m.media.active() && !m.worker.is_finished() &&
                m.last_broadcast.is_some_and(|t| now.duration_since(t) < Duration::from_millis(100))) {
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
            if target.route != route { continue; }
            if !target.media.active() {
                // Resume re-anchors TIME_OFFSET at the last sent PTS. Exclude time
                // that passed on the producer while this receiver was paused.
                target.last_source = None;
                continue;
            }
            if (private || target.private) && target.id != id { continue; }
            let output_pts = target.target_pts(id, pts, duration);
            if target.queue.try_send((packet.clone(), output_pts)).is_ok() { delivered += 1; }
        }
        Ok(delivered)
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
        for member in self.live.drain(..) { member.close(); }
        self.members.clear();
        self.aac_history.clear();
        self.lpcm_history.clear();
    }
}

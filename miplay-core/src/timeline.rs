//! Bounded, zero-allocation-per-frame shared playout timeline for MiPlay group sessions.
//!
//! Maps host-assigned source PCM sample intervals `(source_epoch, first_sample, sample_count,
//! source_rate)` onto a shared physical playout deadline:
//!
//! `T(s) = T0 + floor((s - s0) * 1_000_000 / F_src)`
//!
//! using 128-bit integer arithmetic so long-running streams accumulate zero per-frame truncation
//! drift. Group members do NOT need equal `TIME_OFFSET` (`O_i`) or equal `PTS` (`P_i`); each
//! member independently satisfies `O_i + P_i(wire) ≈ T(s)` for the same source sample `s`.

/// Default ring capacity (~5.46 seconds at 48 kHz / 1024-sample AAC frames).
pub const DEFAULT_TIMELINE_RING_CAPACITY: usize = 256;

/// Maximum safe microsecond PTS before 33-bit 90 kHz MPEG-TS PTS wraps (~26.38 hours).
/// Keeps `pts_us * 9` well within `u64` and leaves ~7 minutes of wrap headroom.
pub const MAX_SAFE_PTS_US: u64 = 95_000_000_000;

/// Error returned by playout timeline calculations and monotonic validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimelineError {
    InvalidSampleRate,
    InvalidSampleCount,
    SampleOverflow,
    TimestampOverflow,
    StaleEpoch,
    SampleRateMismatch,
    Unsynchronized,
}

impl TimelineError {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidSampleRate => "invalid source sample rate",
            Self::InvalidSampleCount => "invalid source sample count",
            Self::SampleOverflow => "source sample index overflow",
            Self::TimestampOverflow => "playout timestamp overflow",
            Self::StaleEpoch => "stale source epoch",
            Self::SampleRateMismatch => "source sample rate changed within epoch",
            Self::Unsynchronized => "playout timeline is unsynchronized",
        }
    }
}

impl std::fmt::Display for TimelineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::error::Error for TimelineError {}

/// Host-assigned source PCM sample interval metadata for a synchronized group frame.
///
/// The host assigns `(source_epoch, first_sample, sample_count, source_rate)` at shared capture
/// and compensates any per-encoder startup sample offset before passing the frame into
/// `MiPlayGroupSession`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceFrameMeta {
    pub source_epoch: u64,
    pub first_sample: u64,
    pub sample_count: u32,
    pub source_rate: u32,
    /// Capture timestamp in the shared monotonic microsecond clock domain.
    /// When `None`, the core samples `crate::session::monotonic_clock_us()` when establishing a
    /// new epoch anchor.
    pub capture_clock_us: Option<u64>,
}

/// Immutable linear anchor establishing `T(s)` for a single source epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochAnchor {
    pub source_epoch: u64,
    pub anchor_sample: u64,
    pub anchor_playout_us: u64,
    pub source_rate: u32,
    pub playback_delay_us: u64,
}

impl EpochAnchor {
    /// Computes the shared physical playout deadline `T(sample_index)` in monotonic microseconds
    /// using 128-bit integer arithmetic with zero cumulative per-frame truncation drift.
    pub fn target_playout_us_for_sample(&self, sample_index: u64) -> Result<u64, TimelineError> {
        compute_target_playout_us(
            self.anchor_sample,
            self.anchor_playout_us,
            self.source_rate,
            sample_index,
        )
    }
}

/// Committed playout anchor for a source PCM interval recorded in the bounded timeline ring.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PlayoutAnchor {
    pub source_epoch: u64,
    pub first_sample: u64,
    pub sample_count: u32,
    pub source_rate: u32,
    /// Shared physical playout deadline `T(first_sample)` in monotonic microseconds.
    pub target_playout_us: u64,
    /// Capture clock timestamp (monotonic microseconds) associated with this frame.
    pub capture_clock_us: u64,
    /// Group playback delay (microseconds) active when this anchor was committed.
    pub playback_delay_us: u64,
}

impl PlayoutAnchor {
    /// Exclusive ending source sample index (`first_sample + sample_count`), or `None` on overflow.
    pub fn end_sample(&self) -> Option<u64> {
        self.first_sample.checked_add(self.sample_count as u64)
    }

    /// Computes the effective playout deadline `T(sample_index) + hw_delta_us` in monotonic
    /// microseconds using wide integer arithmetic. Returns `None` on zero rate or overflow/underflow.
    pub fn target_playout_us_for_sample(
        &self,
        sample_index: u64,
        hw_delta_us: i64,
    ) -> Option<u64> {
        let base = compute_target_playout_us(
            self.first_sample,
            self.target_playout_us,
            self.source_rate,
            sample_index,
        )
        .ok()?;
        let adjusted = (base as i128).checked_add(hw_delta_us as i128)?;
        u64::try_from(adjusted).ok()
    }

    /// Computes the fractional source sample index that should reach hardware output at
    /// `target_clock_us`, accounting for `hw_delta_us`. Inverse of `target_playout_us_for_sample`.
    pub fn target_sample_for_playout_us(
        &self,
        target_clock_us: u64,
        hw_delta_us: i64,
    ) -> Option<f64> {
        if self.source_rate == 0 {
            return None;
        }
        let effective_anchor = (self.target_playout_us as i128).checked_add(hw_delta_us as i128)?;
        let delta_us = (target_clock_us as i128).checked_sub(effective_anchor)?;
        Some((self.first_sample as f64) + (delta_us as f64) * (self.source_rate as f64) / 1_000_000.0)
    }

    /// Exact integer source sample index corresponding to `target_clock_us` (floored via Euclidean
    /// division) without `f64` precision loss for very large sample counters.
    pub fn target_sample_index_for_playout_us(
        &self,
        target_clock_us: u64,
        hw_delta_us: i64,
    ) -> Option<i128> {
        if self.source_rate == 0 {
            return None;
        }
        let effective_anchor = (self.target_playout_us as i128).checked_add(hw_delta_us as i128)?;
        let delta_us = (target_clock_us as i128).checked_sub(effective_anchor)?;
        let delta_samples = delta_us
            .checked_mul(self.source_rate as i128)?
            .div_euclid(1_000_000i128);
        (self.first_sample as i128).checked_add(delta_samples)
    }
}

/// Resolution result returned by [`PlayoutTimeline::resolve_playout_anchor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlayoutAnchorResolution {
    /// Synchronized playout timeline is disabled (`playback_delay_us == 0`) or no anchor has been
    /// committed yet in the current epoch.
    Unsynchronized,
    /// `target_clock_us` precedes the first committed playout deadline of the current epoch (and
    /// no earlier anchors of this epoch have been evicted).
    BeforeStart(PlayoutAnchor),
    /// Latest committed anchor whose effective deadline `target_playout_us + hw_delta_us <= target_clock_us`.
    Active(PlayoutAnchor),
    /// `target_clock_us` falls before the oldest anchor still retained in the bounded ring, and
    /// earlier anchors of this epoch were already evicted. Carries the oldest retained anchor.
    HistoryEvicted(PlayoutAnchor),
    /// Timeline is currently paused. Carries the latest committed anchor if one exists.
    Paused(Option<PlayoutAnchor>),
}

/// Computes `anchor_playout_us + floor((sample_index - anchor_sample) * 1_000_000 / source_rate)`
/// using 128-bit integer arithmetic so long streams suffer zero cumulative per-frame truncation drift.
pub fn compute_target_playout_us(
    anchor_sample: u64,
    anchor_playout_us: u64,
    source_rate: u32,
    sample_index: u64,
) -> Result<u64, TimelineError> {
    if source_rate == 0 {
        return Err(TimelineError::InvalidSampleRate);
    }
    let delta_samples = (sample_index as i128) - (anchor_sample as i128);
    let scaled = delta_samples
        .checked_mul(1_000_000i128)
        .ok_or(TimelineError::TimestampOverflow)?;
    let delta_us = scaled.div_euclid(source_rate as i128);
    let target = (anchor_playout_us as i128)
        .checked_add(delta_us)
        .ok_or(TimelineError::TimestampOverflow)?;
    u64::try_from(target).map_err(|_| TimelineError::TimestampOverflow)
}

/// Unforgeable prepared anchor tied to a specific [`PlayoutTimeline`] configuration version.
///
/// All trusted fields are read-only so callers cannot mutate `sample_count`, `first_sample`,
/// or `target_playout_us` between [`PlayoutTimeline::prepare_frame`] and
/// [`PlayoutTimeline::commit_prepared`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedAnchor {
    anchor: PlayoutAnchor,
    end_playout_us: u64,
    epoch_changed: bool,
    timeline_version: u64,
}

impl PreparedAnchor {
    pub fn anchor(&self) -> PlayoutAnchor {
        self.anchor
    }

    pub fn end_playout_us(&self) -> u64 {
        self.end_playout_us
    }

    pub fn epoch_changed(&self) -> bool {
        self.epoch_changed
    }
}

/// Bounded, pre-allocated committed playout anchor ring.
///
/// Allocates its fixed-size ring buffer once at construction time (`with_capacity` / `new`) and
/// performs zero heap allocations during steady-state frame preparation, commit, or anchor lookup.
pub struct PlayoutTimeline {
    playback_delay_us: u64,
    paused: bool,
    version: u64,
    current_epoch: Option<u64>,
    epoch_anchor: Option<EpochAnchor>,
    ring: Box<[PlayoutAnchor]>,
    head: usize,
    count: usize,
    evicted_in_epoch: bool,
    latest_first_sample: Option<u64>,
    latest_end_sample: Option<u64>,
}

impl Default for PlayoutTimeline {
    fn default() -> Self {
        Self::new(0)
    }
}

impl PlayoutTimeline {
    /// Creates a timeline with the default ring capacity ([`DEFAULT_TIMELINE_RING_CAPACITY`]).
    /// `playback_delay_us == 0` disables synchronization (direct pass-through).
    pub fn new(playback_delay_us: u64) -> Self {
        Self::with_capacity(playback_delay_us, DEFAULT_TIMELINE_RING_CAPACITY)
    }

    /// Creates a timeline with a pre-allocated ring of `capacity.max(1)` slots.
    pub fn with_capacity(playback_delay_us: u64, capacity: usize) -> Self {
        let cap = capacity.max(1);
        let ring = vec![PlayoutAnchor::default(); cap].into_boxed_slice();
        Self {
            playback_delay_us,
            paused: false,
            version: 1,
            current_epoch: None,
            epoch_anchor: None,
            ring,
            head: 0,
            count: 0,
            evicted_in_epoch: false,
            latest_first_sample: None,
            latest_end_sample: None,
        }
    }

    fn bump_version(&mut self) {
        self.version = self.version.wrapping_add(1).max(1);
    }

    /// Returns `true` when synchronized playout mode is enabled (`playback_delay_us > 0`).
    pub fn is_synchronized(&self) -> bool {
        self.playback_delay_us > 0
    }

    pub fn playback_delay_us(&self) -> u64 {
        self.playback_delay_us
    }

    /// Updates the configured playback delay. Setting `0` returns to unsynchronized pass-through.
    /// Changing the delay resets retained anchors so the next frame establishes a clean epoch anchor.
    pub fn set_playback_delay_us(&mut self, playback_delay_us: u64) {
        if self.playback_delay_us == playback_delay_us {
            return;
        }
        self.playback_delay_us = playback_delay_us;
        self.bump_version();
        self.current_epoch = None;
        self.epoch_anchor = None;
        self.clear_ring();
        if playback_delay_us == 0 {
            self.paused = false;
        }
    }

    pub fn is_paused(&self) -> bool {
        self.paused
    }

    pub fn set_paused(&mut self, paused: bool) {
        self.paused = paused;
    }

    pub fn current_epoch(&self) -> Option<u64> {
        self.current_epoch
    }

    pub fn epoch_anchor(&self) -> Option<EpochAnchor> {
        self.epoch_anchor
    }

    pub fn capacity(&self) -> usize {
        self.ring.len()
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Returns the most recently committed anchor in the current epoch, if any.
    pub fn latest(&self) -> Option<PlayoutAnchor> {
        if self.count == 0 {
            return None;
        }
        let idx = if self.head == 0 {
            self.ring.len() - 1
        } else {
            self.head - 1
        };
        Some(self.ring[idx])
    }

    /// Returns the highest committed exclusive ending sample index in the current epoch.
    pub fn latest_end_sample(&self) -> Option<u64> {
        self.latest_end_sample
    }

    /// Explicitly advances to a strictly newer `source_epoch` and clears retained anchors.
    /// Returns `Err(TimelineError::StaleEpoch)` if `source_epoch` is not newer than the current epoch.
    pub fn begin_epoch(&mut self, source_epoch: u64) -> Result<(), TimelineError> {
        if !self.is_synchronized() {
            return Err(TimelineError::Unsynchronized);
        }
        if let Some(cur) = self.current_epoch {
            if source_epoch <= cur {
                return Err(TimelineError::StaleEpoch);
            }
        }
        self.bump_version();
        self.current_epoch = Some(source_epoch);
        self.epoch_anchor = None;
        self.clear_ring();
        Ok(())
    }

    /// Drops retained anchors (e.g. on capture flush) without disabling synchronization.
    pub fn clear_history(&mut self) {
        self.bump_version();
        self.clear_ring();
    }

    /// Resets epoch, retained anchors, and pause state while keeping the configured delay.
    pub fn reset(&mut self) {
        self.paused = false;
        self.bump_version();
        self.current_epoch = None;
        self.epoch_anchor = None;
        self.clear_ring();
    }

    /// Validates a source frame and computes a version-bound [`PreparedAnchor`] without
    /// inserting into the committed ring yet.
    ///
    /// Separating preparation from [`Self::commit_prepared`] allows the group session to establish
    /// an epoch's linear mapping (for computing `ReanchorPlan`s) while only committing anchors
    /// to the ring when at least one member actually dispatches media.
    pub fn prepare_frame(
        &mut self,
        meta: SourceFrameMeta,
        fallback_clock_us: u64,
    ) -> Result<PreparedAnchor, TimelineError> {
        if !self.is_synchronized() {
            return Err(TimelineError::Unsynchronized);
        }
        if meta.source_rate == 0 {
            return Err(TimelineError::InvalidSampleRate);
        }
        if meta.sample_count == 0 {
            return Err(TimelineError::InvalidSampleCount);
        }
        let end_sample = meta
            .first_sample
            .checked_add(meta.sample_count as u64)
            .ok_or(TimelineError::SampleOverflow)?;

        let capture_clock_us = meta.capture_clock_us.unwrap_or(fallback_clock_us);

        if let Some(cur_epoch) = self.current_epoch {
            if meta.source_epoch < cur_epoch {
                return Err(TimelineError::StaleEpoch);
            }
        }

        let (anchor, epoch_changed) = match self.epoch_anchor {
            Some(existing) if meta.source_epoch == existing.source_epoch => {
                if meta.source_rate != existing.source_rate {
                    return Err(TimelineError::SampleRateMismatch);
                }
                (existing, false)
            }
            _ => {
                let anchor_playout_us = capture_clock_us
                    .checked_add(self.playback_delay_us)
                    .ok_or(TimelineError::TimestampOverflow)?;
                let new_anchor = EpochAnchor {
                    source_epoch: meta.source_epoch,
                    anchor_sample: meta.first_sample,
                    anchor_playout_us,
                    source_rate: meta.source_rate,
                    playback_delay_us: self.playback_delay_us,
                };
                // Validate end_sample deadline before mutating self.
                let _ = new_anchor.target_playout_us_for_sample(end_sample)?;
                self.bump_version();
                self.current_epoch = Some(meta.source_epoch);
                self.epoch_anchor = Some(new_anchor);
                self.clear_ring();
                (new_anchor, true)
            }
        };

        let target_playout_us = anchor.target_playout_us_for_sample(meta.first_sample)?;
        let end_playout_us = anchor.target_playout_us_for_sample(end_sample)?;
        let candidate = PlayoutAnchor {
            source_epoch: meta.source_epoch,
            first_sample: meta.first_sample,
            sample_count: meta.sample_count,
            source_rate: meta.source_rate,
            target_playout_us,
            capture_clock_us,
            playback_delay_us: anchor.playback_delay_us,
        };
        Ok(PreparedAnchor {
            anchor: candidate,
            end_playout_us,
            epoch_changed,
            timeline_version: self.version,
        })
    }

    /// Commits a [`PreparedAnchor`] produced by [`Self::prepare_frame`] into the ring.
    ///
    /// Returns:
    /// - `Ok(true)` if inserted as a new strictly monotonic anchor.
    /// - `Ok(false)` if valid for the current timeline version/epoch but deduplicated because
    ///   `first_sample <= latest_first_sample` (e.g. cross-route same-sample frame).
    /// - `Err(TimelineError::StaleEpoch)` / `Err(...)` if the timeline was reconfigured/reset or
    ///   advanced since preparation.
    pub fn commit_prepared(&mut self, prepared: PreparedAnchor) -> Result<bool, TimelineError> {
        if !self.is_synchronized() {
            return Err(TimelineError::Unsynchronized);
        }
        if prepared.timeline_version != self.version {
            return Err(TimelineError::StaleEpoch);
        }
        let epoch = self.epoch_anchor.ok_or(TimelineError::Unsynchronized)?;
        let end_sample = prepared
            .anchor
            .end_sample()
            .ok_or(TimelineError::SampleOverflow)?;
        let expected_end_t = epoch.target_playout_us_for_sample(end_sample)?;
        if expected_end_t != prepared.end_playout_us {
            return Err(TimelineError::StaleEpoch);
        }
        self.commit_validated_anchor(prepared.anchor, epoch)
    }

    /// Commits a [`PlayoutAnchor`] into the pre-allocated ring buffer after validating that it
    /// matches the currently active epoch anchor (`source_epoch`, `source_rate`,
    /// `playback_delay_us`, non-zero `sample_count`, exact `T(first_sample)`, and non-overflowing
    /// `T(end_sample)`).
    ///
    /// Enforces monotonic `first_sample` progression in the ring: duplicate or earlier cross-route
    /// anchors for the same epoch are safely deduplicated (returning `false`) while preserving
    /// strict ring ordering. Performs zero heap allocations.
    pub fn commit_anchor(&mut self, anchor: PlayoutAnchor) -> bool {
        let Some(epoch) = self.epoch_anchor else {
            return false;
        };
        matches!(self.commit_validated_anchor(anchor, epoch), Ok(true))
    }

    fn commit_validated_anchor(
        &mut self,
        anchor: PlayoutAnchor,
        epoch: EpochAnchor,
    ) -> Result<bool, TimelineError> {
        if anchor.source_rate == 0 {
            return Err(TimelineError::InvalidSampleRate);
        }
        if anchor.sample_count == 0 {
            return Err(TimelineError::InvalidSampleCount);
        }
        if anchor.source_epoch != epoch.source_epoch {
            return Err(TimelineError::StaleEpoch);
        }
        if anchor.source_rate != epoch.source_rate {
            return Err(TimelineError::SampleRateMismatch);
        }
        if anchor.playback_delay_us != epoch.playback_delay_us {
            return Err(TimelineError::StaleEpoch);
        }
        let end_sample = anchor.end_sample().ok_or(TimelineError::SampleOverflow)?;
        let expected_t = epoch.target_playout_us_for_sample(anchor.first_sample)?;
        if anchor.target_playout_us != expected_t {
            return Err(TimelineError::StaleEpoch);
        }
        // Validate T(end_sample) BEFORE mutating the ring or latest_end_sample watermark so
        // unmappable intervals near u64::MAX can never poison downstream deadline queries.
        let _ = epoch.target_playout_us_for_sample(end_sample)?;
        if let Some(prev_first) = self.latest_first_sample {
            if anchor.first_sample <= prev_first {
                return Ok(false);
            }
        }
        self.latest_first_sample = Some(anchor.first_sample);
        if self
            .latest_end_sample
            .is_none_or(|prev_end| end_sample > prev_end)
        {
            self.latest_end_sample = Some(end_sample);
        }
        if self.count == self.ring.len() {
            self.evicted_in_epoch = true;
        } else {
            self.count += 1;
        }
        self.ring[self.head] = anchor;
        self.head = (self.head + 1) % self.ring.len();
        Ok(true)
    }

    /// Convenience helper combining [`Self::prepare_frame`] and [`Self::commit_prepared`].
    pub fn record_frame(
        &mut self,
        meta: SourceFrameMeta,
        fallback_clock_us: u64,
    ) -> Result<PlayoutAnchor, TimelineError> {
        let prepared = self.prepare_frame(meta, fallback_clock_us)?;
        let _ = self.commit_prepared(prepared)?;
        Ok(prepared.anchor)
    }

    /// Computes `T(sample_index)` under the currently active epoch anchor.
    pub fn target_playout_us_for_sample(&self, sample_index: u64) -> Result<u64, TimelineError> {
        let anchor = self.epoch_anchor.ok_or(TimelineError::Unsynchronized)?;
        anchor.target_playout_us_for_sample(sample_index)
    }

    /// Resolves the committed anchor bracketing `target_clock_us` (adjusted by `hw_delta_us`).
    ///
    /// Distinguishes:
    /// - [`PlayoutAnchorResolution::Unsynchronized`] (sync disabled or no anchor committed yet)
    /// - [`PlayoutAnchorResolution::Paused`] (sync enabled and paused)
    /// - [`PlayoutAnchorResolution::Active`] (newest anchor with `target_playout_us + hw_delta_us <= target_clock_us`)
    /// - [`PlayoutAnchorResolution::BeforeStart`] (before first anchor of epoch, nothing evicted)
    /// - [`PlayoutAnchorResolution::HistoryEvicted`] (before oldest retained anchor after eviction)
    pub fn resolve_playout_anchor(
        &self,
        target_clock_us: u64,
        hw_delta_us: i64,
    ) -> PlayoutAnchorResolution {
        if !self.is_synchronized() {
            return PlayoutAnchorResolution::Unsynchronized;
        }
        if self.paused {
            return PlayoutAnchorResolution::Paused(self.latest());
        }
        if self.count == 0 {
            return PlayoutAnchorResolution::Unsynchronized;
        }

        let cap = self.ring.len();
        let oldest_idx = (self.head + cap - self.count) % cap;
        let target_wide = target_clock_us as i128;

        // Walk newest -> oldest so we pick the latest committed anchor at or before target_clock_us.
        for offset in (0..self.count).rev() {
            let idx = (oldest_idx + offset) % cap;
            let candidate = self.ring[idx];
            let effective_us = (candidate.target_playout_us as i128) + (hw_delta_us as i128);
            if effective_us <= target_wide {
                return PlayoutAnchorResolution::Active(candidate);
            }
        }

        let oldest = self.ring[oldest_idx];
        if self.evicted_in_epoch {
            PlayoutAnchorResolution::HistoryEvicted(oldest)
        } else {
            PlayoutAnchorResolution::BeforeStart(oldest)
        }
    }

    fn clear_ring(&mut self) {
        self.head = 0;
        self.count = 0;
        self.evicted_in_epoch = false;
        self.latest_first_sample = None;
        self.latest_end_sample = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wide_integer_deadline_has_zero_cumulative_truncation_drift() {
        // 3_000_000 AAC frames of 1024 samples at 48 kHz = exactly 64_000 seconds.
        // Naive per-frame truncation (21_333 us * 3_000_000) would drift by 1_000_000 us (1 full second).
        let t0 = 1_000_250_000u64;
        let s0 = 4_096u64;
        let total_samples = 3_000_000u64 * 1_024;
        let t_end = compute_target_playout_us(s0, t0, 48_000, s0 + total_samples).unwrap();
        assert_eq!(t_end, t0 + 64_000_000_000);

        // Also check 44.1 kHz over 44_100 seconds (exact multiple of 44_100 samples).
        let s_441 = 44_100u64 * 10_000;
        let t_441 = compute_target_playout_us(0, t0, 44_100, s_441).unwrap();
        assert_eq!(t_441, t0 + 10_000_000_000);

        // Negative sample delta (cross-route earlier sample < s0) uses Euclidean floor cleanly.
        let t_prev = compute_target_playout_us(3_072, t0, 48_000, 0).unwrap();
        assert_eq!(t_prev, t0 - 64_000);
    }

    #[test]
    fn rejects_zero_rate_zero_samples_and_overflow_without_panic() {
        assert_eq!(
            compute_target_playout_us(0, 1_000_000, 0, 1024),
            Err(TimelineError::InvalidSampleRate)
        );
        assert_eq!(
            compute_target_playout_us(100_000, 10, 48_000, 0),
            Err(TimelineError::TimestampOverflow)
        );
        assert_eq!(
            compute_target_playout_us(0, u64::MAX - 10, 48_000, 48_000),
            Err(TimelineError::TimestampOverflow)
        );

        let mut tl = PlayoutTimeline::with_capacity(250_000, 4);
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1024,
                    source_rate: 0,
                    capture_clock_us: Some(1_000_000_000),
                },
                1_000_000_000
            ),
            Err(TimelineError::InvalidSampleRate)
        );
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 0,
                    source_rate: 48_000,
                    capture_clock_us: Some(1_000_000_000),
                },
                1_000_000_000
            ),
            Err(TimelineError::InvalidSampleCount)
        );
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: u64::MAX - 10,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(1_000_000_000),
                },
                1_000_000_000
            ),
            Err(TimelineError::SampleOverflow)
        );
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1024,
                    source_rate: 48_000,
                    capture_clock_us: Some(u64::MAX - 100),
                },
                0
            ),
            Err(TimelineError::TimestampOverflow)
        );
    }

    #[test]
    fn resolve_distinguishes_all_five_states_and_epoch_transitions() {
        let mut tl = PlayoutTimeline::with_capacity(0, 3);
        assert_eq!(
            tl.resolve_playout_anchor(1_000_000_000, 0),
            PlayoutAnchorResolution::Unsynchronized
        );

        tl.set_playback_delay_us(250_000);
        // Sync enabled, no anchor committed yet -> Unsynchronized.
        assert_eq!(
            tl.resolve_playout_anchor(1_000_000_000, 0),
            PlayoutAnchorResolution::Unsynchronized
        );

        let base_cap = 1_000_000_000u64;
        let a0 = tl
            .record_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                base_cap,
            )
            .unwrap();
        assert_eq!(a0.target_playout_us, base_cap + 250_000);

        // BeforeStart when target_clock_us < a0.target_playout_us + hw_delta_us.
        assert_eq!(
            tl.resolve_playout_anchor(base_cap + 249_999, 0),
            PlayoutAnchorResolution::BeforeStart(a0)
        );
        // Exact match -> Active(a0).
        assert_eq!(
            tl.resolve_playout_anchor(base_cap + 250_000, 0),
            PlayoutAnchorResolution::Active(a0)
        );
        // Positive hw_delta_us shifts effective deadline later -> BeforeStart.
        assert_eq!(
            tl.resolve_playout_anchor(base_cap + 250_000, 5_000),
            PlayoutAnchorResolution::BeforeStart(a0)
        );
        // Negative hw_delta_us shifts effective deadline earlier -> Active.
        assert_eq!(
            tl.resolve_playout_anchor(base_cap + 245_000, -5_000),
            PlayoutAnchorResolution::Active(a0)
        );

        // Paused overrides Active/BeforeStart.
        tl.set_paused(true);
        assert_eq!(
            tl.resolve_playout_anchor(base_cap + 250_000, 0),
            PlayoutAnchorResolution::Paused(Some(a0))
        );
        tl.set_paused(false);

        // Fill capacity=3 and evict a0 with 4th frame (a3).
        let a1 = tl
            .record_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 21_333),
                },
                base_cap,
            )
            .unwrap();
        let _a2 = tl
            .record_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 2_048,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 42_666),
                },
                base_cap,
            )
            .unwrap();
        let a3 = tl
            .record_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 3_072,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 64_000),
                },
                base_cap,
            )
            .unwrap();
        assert_eq!(tl.len(), 3);
        // Querying time of evicted a0 must return HistoryEvicted(a1), NOT BeforeStart.
        assert_eq!(
            tl.resolve_playout_anchor(a0.target_playout_us, 0),
            PlayoutAnchorResolution::HistoryEvicted(a1)
        );
        // Querying after a3 returns Active(a3).
        assert_eq!(
            tl.resolve_playout_anchor(a3.target_playout_us + 1_000, 0),
            PlayoutAnchorResolution::Active(a3)
        );

        // Stale epoch and rate change within same epoch are rejected.
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 0,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap),
                },
                base_cap
            ),
            Err(TimelineError::StaleEpoch)
        );
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 4_096,
                    sample_count: 1_024,
                    source_rate: 44_100,
                    capture_clock_us: Some(base_cap),
                },
                base_cap
            ),
            Err(TimelineError::SampleRateMismatch)
        );

        // New epoch clears ring & eviction flag so BeforeStart works cleanly again.
        let e2_a0 = tl
            .record_frame(
                SourceFrameMeta {
                    source_epoch: 2,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 44_100,
                    capture_clock_us: Some(base_cap + 1_000_000),
                },
                base_cap,
            )
            .unwrap();
        assert_eq!(tl.len(), 1);
        assert_eq!(
            tl.resolve_playout_anchor(e2_a0.target_playout_us - 1, 0),
            PlayoutAnchorResolution::BeforeStart(e2_a0)
        );

        // Inverse sample/deadline math consistency check.
        let s_check = 44_100u64;
        let t_check = e2_a0.target_playout_us_for_sample(s_check, 12_000).unwrap();
        assert_eq!(
            e2_a0.target_sample_index_for_playout_us(t_check, 12_000),
            Some(s_check as i128)
        );
        let f_pos = e2_a0.target_sample_for_playout_us(t_check, 12_000).unwrap();
        assert!((f_pos - s_check as f64).abs() < 1e-6);

        // Explicit begin_epoch(5) must reject stale frames from epochs < 5 even before epoch 5's first frame arrives.
        tl.begin_epoch(5).unwrap();
        assert_eq!(tl.current_epoch(), Some(5));
        assert_eq!(tl.begin_epoch(5), Err(TimelineError::StaleEpoch));
        assert_eq!(tl.begin_epoch(4), Err(TimelineError::StaleEpoch));
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 3,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 2_000_000),
                },
                base_cap
            ),
            Err(TimelineError::StaleEpoch)
        );
        let prepared = tl
            .prepare_frame(
                SourceFrameMeta {
                    source_epoch: 5,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 2_000_000),
                },
                base_cap,
            )
            .unwrap();
        assert!(prepared.epoch_changed);
    }

    #[test]
    fn stale_prepared_anchor_after_delay_change_or_reset_is_rejected() {
        // [F12] regression: changing delay or resetting the timeline invalidates previously
        // prepared candidates so stale deadlines can never contaminate the new ring.
        let mut tl = PlayoutTimeline::with_capacity(250_000, 8);
        let stale = tl
            .prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(1_000_000),
                },
                1_000_000,
            )
            .unwrap();

        // Reconfigure delay and establish a fresh epoch 1 anchor at s = 0.
        tl.set_playback_delay_us(500_000);
        let fresh = tl
            .prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(2_000_000),
                },
                2_000_000,
            )
            .unwrap();
        assert_eq!(tl.commit_prepared(fresh), Ok(true));

        // Stale candidate from old delay/version MUST be rejected by both APIs!
        assert_eq!(tl.commit_prepared(stale), Err(TimelineError::StaleEpoch));
        assert!(!tl.commit_anchor(stale.anchor()));
        assert_eq!(tl.len(), 1);
        assert_eq!(tl.latest().unwrap().target_playout_us, 2_500_000);

        // Even after reset() with identical delay/epoch/T0, prior PreparedAnchor must fail version check.
        let before_reset = tl
            .prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(2_021_333),
                },
                2_021_333,
            )
            .unwrap();
        tl.reset();
        let after_reset = tl
            .prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(2_000_000),
                },
                2_000_000,
            )
            .unwrap();
        assert_eq!(tl.commit_prepared(after_reset), Ok(true));
        assert_eq!(tl.commit_prepared(before_reset), Err(TimelineError::StaleEpoch));
    }

    #[test]
    fn randomized_timeline_invariants_zero_drift_and_strict_ring_monotonicity() {
        // Deterministic xorshift64 PRNG so failures are 100% reproducible.
        let mut seed = 0x5EED_CAFE_BABE_1234u64;
        let mut next_u64 = || -> u64 {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };

        let rates = [44_100u32, 48_000u32, 96_000u32];
        let frame_sizes = [1u32, 480, 960, 1_024, 1_920];
        let mut tl = PlayoutTimeline::with_capacity(250_000, 16);

        let mut epoch = 1u64;
        let mut rate = 48_000u32;
        let mut cur_sample = 0u64;
        let mut cur_clock = 1_000_000_000u64;
        let mut committed_in_epoch = 0usize;
        let mut prev_committed_first: Option<u64> = None;
        let mut prev_committed_deadline: Option<u64> = None;
        let mut epoch_s0 = 0u64;
        let mut epoch_t0 = 0u64;

        for step in 0..2_500usize {
            let roll = next_u64() % 100;
            if roll < 4 {
                // Start a fresh epoch (possibly switching sample rate).
                epoch += 1;
                rate = rates[(next_u64() as usize) % rates.len()];
                cur_sample = next_u64() % 10_000;
                cur_clock = cur_clock.saturating_add(50_000 + (next_u64() % 500_000));
                committed_in_epoch = 0;
                prev_committed_first = None;
                prev_committed_deadline = None;
                if next_u64() % 2 == 0 {
                    tl.begin_epoch(epoch).unwrap();
                    // Stale epoch must always be rejected right after begin_epoch.
                    assert_eq!(
                        tl.prepare_frame(
                            SourceFrameMeta {
                                source_epoch: epoch - 1,
                                first_sample: cur_sample,
                                sample_count: 1_024,
                                source_rate: rate,
                                capture_clock_us: Some(cur_clock),
                            },
                            cur_clock
                        ),
                        Err(TimelineError::StaleEpoch)
                    );
                }
                continue;
            }
            if roll < 10 {
                // Toggle pause state and verify Paused resolution invariant.
                let paused = (next_u64() % 2) == 0;
                tl.set_paused(paused);
                if paused {
                    assert!(matches!(
                        tl.resolve_playout_anchor(cur_clock, 0),
                        PlayoutAnchorResolution::Paused(_)
                    ));
                }
                continue;
            }

            tl.set_paused(false);
            let sample_count = frame_sizes[(next_u64() as usize) % frame_sizes.len()];
            let is_cross_route_dup = prev_committed_first.is_some() && (next_u64() % 6 == 0);
            let first_sample = if is_cross_route_dup {
                prev_committed_first.unwrap()
            } else {
                let gap = if next_u64() % 8 == 0 {
                    next_u64() % 4_096
                } else {
                    0
                };
                cur_sample.saturating_add(gap)
            };

            let prepared = tl
                .prepare_frame(
                    SourceFrameMeta {
                        source_epoch: epoch,
                        first_sample,
                        sample_count,
                        source_rate: rate,
                        capture_clock_us: Some(cur_clock),
                    },
                    cur_clock,
                )
                .expect("valid randomized frame must prepare cleanly");
            let anchor = prepared.anchor();
            let end_us = prepared.end_playout_us();
            let epoch_changed = prepared.epoch_changed();

            if epoch_changed {
                epoch_s0 = first_sample;
                epoch_t0 = cur_clock + 250_000;
            }
            let expected_t = compute_target_playout_us(epoch_s0, epoch_t0, rate, first_sample).unwrap();
            let expected_end =
                compute_target_playout_us(epoch_s0, epoch_t0, rate, first_sample + sample_count as u64)
                    .unwrap();
            assert_eq!(anchor.target_playout_us, expected_t, "step {step} exact 128-bit deadline");
            assert_eq!(end_us, expected_end, "step {step} exact 128-bit end deadline");
            assert!(end_us >= anchor.target_playout_us);

            let inserted = tl.commit_prepared(prepared).unwrap();
            if is_cross_route_dup {
                assert!(!inserted, "duplicate cross-route sample must not pollute monotonic ring");
            } else {
                assert!(inserted);
                if let Some(pf) = prev_committed_first {
                    assert!(anchor.first_sample > pf);
                }
                if let Some(pd) = prev_committed_deadline {
                    assert!(anchor.target_playout_us >= pd);
                }
                prev_committed_first = Some(anchor.first_sample);
                prev_committed_deadline = Some(anchor.target_playout_us);
                committed_in_epoch += 1;
                cur_sample = first_sample + sample_count as u64;
                cur_clock = cur_clock.saturating_add(
                    (sample_count as u64 * 1_000_000) / (rate as u64),
                );
            }

            // Probe resolve_playout_anchor at before-start / evicted / active boundaries.
            let hw_delta = ((next_u64() % 20_001) as i64) - 10_000;
            let earliest_query = (epoch_t0 as i128 + hw_delta as i128 - 5_000).max(0) as u64;
            let res_early = tl.resolve_playout_anchor(earliest_query, hw_delta);
            if committed_in_epoch > tl.capacity() {
                assert!(
                    matches!(res_early, PlayoutAnchorResolution::HistoryEvicted(_)),
                    "step {step}: expected HistoryEvicted after ring wrap, got {res_early:?}"
                );
            } else {
                assert!(
                    matches!(res_early, PlayoutAnchorResolution::BeforeStart(_)),
                    "step {step}: expected BeforeStart before wrap, got {res_early:?}"
                );
            }

            let active_query = (anchor.target_playout_us as i128 + hw_delta as i128 + 1).max(0) as u64;
            match tl.resolve_playout_anchor(active_query, hw_delta) {
                PlayoutAnchorResolution::Active(found) => {
                    let eff = (found.target_playout_us as i128) + (hw_delta as i128);
                    assert!(eff <= active_query as i128);
                }
                other => panic!("step {step}: expected Active, got {other:?}"),
            }
        }
    }

    #[test]
    fn f12_commit_rejects_unmappable_end_sample_overflow_in_both_entries() {
        // [F12] regression:
        // 1. Near `u64::MAX`, a valid small frame (n=1) prepares & commits cleanly.
        // 2. An interval whose `T(end_sample)` overflows `u64::MAX` (n=100) is rejected by BOTH
        //    `prepare_frame` / `commit_prepared` and direct `commit_anchor` BEFORE mutating the
        //    ring or `latest_end_sample`.
        let mut tl = PlayoutTimeline::with_capacity(1, 8);
        let cap = u64::MAX - 101;
        let p_ok = tl
            .prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap),
                },
                cap,
            )
            .unwrap();
        assert_eq!(p_ok.anchor().target_playout_us, u64::MAX - 100);
        assert_eq!(p_ok.end_playout_us(), u64::MAX - 80);

        // `prepare_frame` rejects n=100 where T(100) > u64::MAX!
        assert_eq!(
            tl.prepare_frame(
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 100,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap),
                },
                cap,
            ),
            Err(TimelineError::TimestampOverflow)
        );

        // Direct `commit_anchor` with forged `sample_count = 100` (matching T(first_sample) but
        // overflowing T(end_sample)) MUST also reject cleanly without mutating ring/watermark!
        let mut bad_anchor = p_ok.anchor();
        bad_anchor.sample_count = 100;
        assert!(!tl.commit_anchor(bad_anchor));
        assert_eq!(tl.len(), 0);
        assert_eq!(tl.latest_end_sample(), None);

        // Forged internal `PreparedAnchor` (tested inside module) is also rejected by `commit_prepared`.
        let mut bad_prepared = p_ok;
        bad_prepared.anchor.sample_count = 100;
        assert_eq!(
            tl.commit_prepared(bad_prepared),
            Err(TimelineError::TimestampOverflow)
        );
        assert_eq!(tl.len(), 0);
        assert_eq!(tl.latest_end_sample(), None);

        // Valid prepared anchor still commits cleanly and keeps T(latest_end_sample) mappable!
        assert_eq!(tl.commit_prepared(p_ok), Ok(true));
        assert_eq!(tl.len(), 1);
        assert_eq!(tl.latest_end_sample(), Some(1));
        assert_eq!(tl.target_playout_us_for_sample(1), Ok(u64::MAX - 80));
    }
}

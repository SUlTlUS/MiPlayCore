//! Legacy/HyperOS MiPlay TCP control channel (`8899`).
//! Wire framing matches `MiPlayCommandFrameCodec.cs`:
//! `'$' (0x24) + command(u16 BE) + sequence(u16 BE) + length(u32 BE) + payload`.

use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddrV4, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::safety::{
    hmac_sha1, md5_hex_lower, select_derived_aes_material, to_lower_hex, SafetyAuthAck,
    SafetyAuthChallenge, SafetyDataSessionCipher, SafetyEnvelope, SafetyHashAlgorithm,
    SafetyInfoAck, SafetyInfoOffer, AES_BLOCK_LEN, SAFETY_VALUE_TYPE,
};

pub const COMMAND_FRAME_MAGIC: u8 = 0x24;
pub const COMMAND_HEADER_LEN: usize = 9;
pub const MAX_PAYLOAD_LEN: usize = 4 * 1024 * 1024;
pub const DEFAULT_CONTROL_PORT: u16 = 8899;

pub const CMD_OPEN_DEVICE: u16 = 0x0000;
pub const CMD_OPEN_DEVICE_ACK: u16 = 0x0001;
pub const CMD_CLOSE_DEVICE: u16 = 0x0002;
pub const CMD_CLOSE_DEVICE_ACK: u16 = 0x0003;
pub const CMD_PAUSE: u16 = 0x0004;
pub const CMD_PAUSE_ACK: u16 = 0x0005;
pub const CMD_RESUME: u16 = 0x0006;
pub const CMD_RESUME_ACK: u16 = 0x0007;
pub const CMD_SET_VOLUME: u16 = 0x000C;
pub const CMD_SET_VOLUME_ACK: u16 = 0x000D;
pub const CMD_GET_VOLUME: u16 = 0x000E;
pub const CMD_GET_VOLUME_ACK: u16 = 0x000F;
pub const CMD_GET_POSITION: u16 = 0x0010;
pub const CMD_GET_POSITION_ACK: u16 = 0x0011;
pub const CMD_SET_MEDIA_INFO: u16 = 0x0012;
pub const CMD_SET_MEDIA_INFO_ACK: u16 = 0x0013;
pub const CMD_GET_MEDIA_INFO: u16 = 0x0014;
pub const CMD_GET_MEDIA_INFO_ACK: u16 = 0x0015;
pub const CMD_HEARTBEAT: u16 = 0x001A;
pub const CMD_HEARTBEAT_ACK: u16 = 0x001B;
pub const CMD_GET_STATE: u16 = 0x001C;
pub const CMD_GET_STATE_ACK: u16 = 0x001D;
pub const CMD_GET_DEVICE_INFO: u16 = 0x001E;
pub const CMD_GET_DEVICE_INFO_ACK: u16 = 0x001F;
pub const CMD_NOTIFY: u16 = 0x0022;
pub const CMD_LEGACY_SAFETY_CHALLENGE: u16 = 0x0028;
pub const CMD_LEGACY_SAFETY_ACK: u16 = 0x0029;
pub const CMD_ADD_MIRROR: u16 = 0x002E;
pub const CMD_ADD_MIRROR_ACK: u16 = 0x002F;
pub const CMD_GET_MIRROR_MODE: u16 = 0x0034;
pub const CMD_GET_MIRROR_MODE_ACK: u16 = 0x0035;
pub const CMD_NATIVE_SOURCE_VERSION: u16 = 0x0036;
pub const CMD_NATIVE_SOURCE_VERSION_ACK: u16 = 0x0037;
pub const CMD_SET_PLAY_SOURCE: u16 = 0x0040;
pub const CMD_SET_PLAY_SOURCE_ACK: u16 = 0x0041;
pub const CMD_SET_LOCAL_DEVICE_INFO: u16 = 0x0058;
pub const CMD_SET_LOCAL_DEVICE_INFO_ACK: u16 = 0x0059;
pub const CMD_SAFETY_INFO: u16 = 0x1400;
pub const CMD_SAFETY_INFO_ACK: u16 = 0x1401;
pub const CMD_SAFETY_AUTH: u16 = 0x1402;
pub const CMD_SAFETY_AUTH_ACK: u16 = 0x1403;

pub const NATIVE_SOURCE_VERSION_PAYLOAD: &[u8] = b"1.0.1123012\0";
pub const NATIVE_SOURCE_VERSION_18_0_0_3_PAYLOAD: &[u8] = b"3.1.6030516\0";

pub const DEFAULT_MEDIA_ARTIST: &str = "MiPlay";
pub const DEFAULT_MEDIA_TITLE: &str = "System Audio";
pub const DEFAULT_SOURCE_NAME: &str = "MiPlay Audio";

#[inline]
pub fn is_clear_handshake_command(command: u16) -> bool {
    matches!(
        command,
        CMD_NOTIFY
            | CMD_LEGACY_SAFETY_CHALLENGE
            | CMD_LEGACY_SAFETY_ACK
            | CMD_NATIVE_SOURCE_VERSION
            | CMD_NATIVE_SOURCE_VERSION_ACK
            | CMD_SAFETY_INFO
            | CMD_SAFETY_INFO_ACK
            | CMD_SAFETY_AUTH
            | CMD_SAFETY_AUTH_ACK
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandFrame {
    pub command: u16,
    pub sequence: u16,
    pub payload: Vec<u8>,
}

impl CommandFrame {
    pub fn encode(command: u16, sequence: u16, payload: &[u8]) -> Result<Vec<u8>, &'static str> {
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err("MiPlay command payload exceeds maximum length");
        }
        let mut frame = Vec::with_capacity(COMMAND_HEADER_LEN + payload.len());
        frame.push(COMMAND_FRAME_MAGIC);
        frame.extend_from_slice(&command.to_be_bytes());
        frame.extend_from_slice(&sequence.to_be_bytes());
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        Ok(frame)
    }

    pub fn try_decode(data: &[u8]) -> Option<(Self, usize)> {
        if data.len() < COMMAND_HEADER_LEN || data[0] != COMMAND_FRAME_MAGIC {
            return None;
        }
        let command = u16::from_be_bytes([data[1], data[2]]);
        let sequence = u16::from_be_bytes([data[3], data[4]]);
        let len = u32::from_be_bytes([data[5], data[6], data[7], data[8]]) as usize;
        if len > MAX_PAYLOAD_LEN {
            return None;
        }
        let total = COMMAND_HEADER_LEN.checked_add(len)?;
        if data.len() < total {
            return None;
        }
        Some((
            Self {
                command,
                sequence,
                payload: data[COMMAND_HEADER_LEN..total].to_vec(),
            },
            total,
        ))
    }
}

pub fn encode_open_device_payload(sender_ipv4: Ipv4Addr, media_port: u16, mirror_mode: u32) -> Vec<u8> {
    format!("wfd://{}:{}?mirrorMode={}\0", sender_ipv4, media_port, mirror_mode).into_bytes()
}

pub fn encode_set_play_source_payload(ref_channel: &str, ref_function: &str, ref_content: &str) -> Vec<u8> {
    format!(
        "{{\"refChannel\":\"{}\",\"refFunction\":\"{}\",\"refContent\":\"{}\"}}",
        json_escape(ref_channel),
        json_escape(ref_function),
        json_escape(ref_content),
    )
    .into_bytes()
}

pub fn encode_set_volume_payload(volume: u32) -> Result<[u8; 4], &'static str> {
    if volume > 100 {
        return Err("volume must be in 0..=100");
    }
    Ok(volume.to_be_bytes())
}

/// Exact 11-field JSON payload for legacy `Cmd_SetMediaInfo` (`0x0012`),
/// matching `MiPlaySetMediaInfoPayloadCodec.cs`.
pub fn encode_set_media_info_payload(
    artist: &str,
    album: &str,
    title: &str,
    duration_ms: i32,
    source_name: &str,
    volume: u32,
) -> Vec<u8> {
    let clamped_vol = volume.min(100);
    format!(
        "{{\"mArtist\":\"{}\",\"mAlbum\":\"{}\",\"mTitle\":\"{}\",\"mDuration\":{},\"id\":\"\",\"mCoverUrl\":\"\",\"status\":0,\"volume\":{},\"mArt\":\"\",\"mSourceName\":\"{}\",\"mDeviceState\":2}}",
        json_escape(artist),
        json_escape(album),
        json_escape(title),
        duration_ms,
        clamped_vol,
        json_escape(source_name),
    )
    .into_bytes()
}

pub const DEVICE_INFO_HEADER_LEN: usize = 3;
pub const DEVICE_INFO_STRING_VALUE_TYPE: u8 = 0x0C;
pub const DEVICE_INFO_MAX_BODY_LEN: usize = 0x00FF_FFFF;

/// Encodes the legacy/post-auth `0x001F` device-info string map:
/// `bodyLen(3 BE) + repeated [keyLen(1) + printable ASCII key + 0x0C + valLen(2 BE) + UTF-8 value]`.
pub fn encode_device_info_map(fields: &[(&str, &str)]) -> Result<Vec<u8>, &'static str> {
    if fields.is_empty() {
        return Err("at least one device-info field is required");
    }
    let mut seen = HashSet::new();
    let mut body = Vec::new();
    for &(name, value) in fields {
        let nb = name.as_bytes();
        if nb.is_empty() || nb.len() > u8::MAX as usize || nb.iter().any(|&b| !(0x21..=0x7E).contains(&b)) {
            return Err("device-info field name must be 1..=255 printable ASCII bytes");
        }
        if !seen.insert(name) {
            return Err("duplicate device-info field name");
        }
        let vb = value.as_bytes();
        if vb.len() > u16::MAX as usize {
            return Err("device-info field value exceeds u16 length");
        }
        body.push(nb.len() as u8);
        body.extend_from_slice(nb);
        body.push(DEVICE_INFO_STRING_VALUE_TYPE);
        body.extend_from_slice(&(vb.len() as u16).to_be_bytes());
        body.extend_from_slice(vb);
    }
    if body.len() > DEVICE_INFO_MAX_BODY_LEN {
        return Err("device-info body exceeds 24-bit length");
    }
    let mut out = Vec::with_capacity(DEVICE_INFO_HEADER_LEN + body.len());
    out.push(((body.len() >> 16) & 0xFF) as u8);
    out.push(((body.len() >> 8) & 0xFF) as u8);
    out.push((body.len() & 0xFF) as u8);
    out.extend_from_slice(&body);
    Ok(out)
}

pub fn try_decode_device_info_map(payload: &[u8]) -> Option<(Vec<(String, String)>, usize)> {
    if payload.len() < DEVICE_INFO_HEADER_LEN {
        return None;
    }
    let body_len = ((payload[0] as usize) << 16) | ((payload[1] as usize) << 8) | (payload[2] as usize);
    let total = DEVICE_INFO_HEADER_LEN.checked_add(body_len)?;
    if payload.len() < total {
        return None;
    }
    let body = &payload[DEVICE_INFO_HEADER_LEN..total];
    let mut fields = Vec::new();
    let mut offset = 0usize;
    while offset < body.len() {
        let key_len = *body.get(offset)? as usize;
        offset += 1;
        if key_len == 0 || offset + key_len + 3 > body.len() {
            return None;
        }
        let key_bytes = &body[offset..offset + key_len];
        if key_bytes.iter().any(|&b| b > 0x7F) {
            return None;
        }
        let key = std::str::from_utf8(key_bytes).ok()?.to_string();
        offset += key_len;
        if body[offset] != DEVICE_INFO_STRING_VALUE_TYPE {
            return None;
        }
        offset += 1;
        let val_len = u16::from_be_bytes([body[offset], body[offset + 1]]) as usize;
        offset += 2;
        if offset + val_len > body.len() {
            return None;
        }
        let val = std::str::from_utf8(&body[offset..offset + val_len]).ok()?.to_string();
        offset += val_len;
        fields.push((key, val));
    }
    Some((fields, total))
}

pub fn device_info_to_json(fields: &[(String, String)]) -> String {
    let mut out = String::from("{");
    for (i, (k, v)) in fields.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(&json_escape(k));
        out.push_str("\":\"");
        out.push_str(&json_escape(v));
        out.push('"');
    }
    out.push('}');
    out
}

pub fn encode_add_mirror_payload(sender_ipv4: Ipv4Addr, media_port: u16) -> Vec<u8> {
    format!("{}:{}&from:{}&islocal:1", sender_ipv4, media_port, sender_ipv4).into_bytes()
}

pub fn encode_bt_mac_md5_hex(bluetooth_mac: &str) -> String {
    if bluetooth_mac.is_empty() {
        return String::new();
    }
    let normalized: String = bluetooth_mac.chars().filter(|&c| c != ':').collect();
    let hex = md5_hex_lower(normalized.as_bytes());
    String::from_utf8(hex.to_vec()).unwrap()
}

pub fn encode_local_source_name_json(
    source_name: &str,
    bt_mac_hash: &str,
    can_alone_play_ctrl: &str,
    include_control_fields: bool,
) -> Result<Vec<u8>, &'static str> {
    if source_name.is_empty() {
        return Err("source_name must not be empty");
    }
    let mut s = format!(
        "{{\"sourceName\":\"{}\",\"mSourceBtMac\":\"{}\"",
        json_escape(source_name),
        json_escape(bt_mac_hash)
    );
    if include_control_fields {
        s.push_str(&format!(
            ",\"canAlonePlayCtrl\":\"{}\",\"canHeadsetCtrl\":\"1\"",
            json_escape(can_alone_play_ctrl)
        ));
    }
    s.push('}');
    Ok(s.into_bytes())
}

pub fn encode_can_alone_play_ctrl_json(value: &str) -> Vec<u8> {
    format!("{{\"canAlonePlayCtrl\":\"{}\"}}", json_escape(value)).into_bytes()
}

pub fn encode_alone_play_capacity_json(value: &str) -> Vec<u8> {
    format!("{{\"alonePlayCapacity\":\"{}\"}}", json_escape(value)).into_bytes()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SafetyHandshakeResult {
    pub algorithm: SafetyHashAlgorithm,
    pub aes_key_type: u32,
    pub aes_iv_type: u32,
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c => out.push(c),
        }
    }
    out
}

const MAX_INBOX_FRAMES: usize = 64;
const RESUME_REPEAT_DELAY: Duration = Duration::from_millis(30);

fn is_queued_response_command(command: u16) -> bool {
    matches!(
        command,
        CMD_NATIVE_SOURCE_VERSION_ACK
            | CMD_LEGACY_SAFETY_ACK
            | CMD_SAFETY_INFO_ACK
            | CMD_SAFETY_AUTH
            | CMD_SAFETY_AUTH_ACK
            | CMD_GET_DEVICE_INFO_ACK
            | CMD_GET_MIRROR_MODE_ACK
            | CMD_GET_STATE_ACK
            | CMD_SET_LOCAL_DEVICE_INFO_ACK
            | CMD_ADD_MIRROR_ACK
    )
}

struct ControlShared {
    peer_addr: SocketAddrV4,
    stop: AtomicBool,
    paused: AtomicBool,
    has_volume: AtomicBool,
    last_volume: AtomicU32,
    notify_count: AtomicU64,
    next_seq: AtomicU16,
    stream: Mutex<Option<TcpStream>>,
    safety_cipher: Mutex<Option<SafetyDataSessionCipher>>,
    inbox: Mutex<VecDeque<CommandFrame>>,
    inbox_cv: Condvar,
}

impl ControlShared {
    fn write_frame(
        &self,
        stream: &mut TcpStream,
        command: u16,
        seq: u16,
        payload: &[u8],
    ) -> Result<(), std::io::Error> {
        let encrypted_payload = if is_clear_handshake_command(command) {
            None
        } else {
            let mut cipher_slot = self
                .safety_cipher
                .lock()
                .map_err(|_| std::io::Error::new(ErrorKind::Other, "safety cipher lock poisoned"))?;
            cipher_slot.as_mut().map(|c| c.encrypt_v1(payload))
        };
        let wire_payload = encrypted_payload.as_deref().unwrap_or(payload);
        let frame = CommandFrame::encode(command, seq, wire_payload)
            .map_err(|e| std::io::Error::new(ErrorKind::InvalidInput, e.to_string()))?;
        write_all_nonblocking(stream, &frame, Duration::from_secs(5))
    }

    fn reconnect_stream(&self) -> Result<TcpStream, String> {
        let mut stream = TcpStream::connect_timeout(&self.peer_addr.into(), Duration::from_secs(3))
            .map_err(|e| format!("failed to reconnect MiPlay control {}: {}", self.peer_addr, e))?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_nonblocking(true);
        try_answer_initial_legacy_challenge(&mut stream, Duration::from_millis(150));
        Ok(stream)
    }

    fn send_command(&self, command: u16, payload: &[u8]) -> Result<u16, String> {
        let seq = self.next_seq.fetch_add(1, Ordering::Relaxed);
        // Lock `stream` BEFORE `safety_cipher` so wire transmission order always
        // matches the rolling AES-128-CBC encrypt IV chain.
        let mut slot = self.stream.lock().map_err(|_| "control stream lock poisoned".to_string())?;
        if let Some(stream) = slot.as_mut() {
            match self.write_frame(stream, command, seq, payload) {
                Ok(()) => return Ok(seq),
                Err(e) if self.stop.load(Ordering::Acquire) => {
                    return Err(format!("control write failed: {}", e));
                }
                Err(_) => {
                    // Fall through to reconnect once if the receiver closed port 5000.
                }
            }
        } else if self.stop.load(Ordering::Acquire) {
            return Err("control channel is closed".to_string());
        }

        let mut new_stream = self.reconnect_stream()?;
        // A freshly reconnected plaintext TCP control socket must not inherit stale cipher state.
        if let Ok(mut cipher_slot) = self.safety_cipher.lock() {
            *cipher_slot = None;
        }
        self.write_frame(&mut new_stream, command, seq, payload)
            .map_err(|e| format!("control write failed after reconnect: {}", e))?;
        *slot = Some(new_stream);
        Ok(seq)
    }

    fn wait_for_frame(
        &self,
        expected_cmd: u16,
        expected_seq: Option<u16>,
        timeout: Duration,
    ) -> Result<CommandFrame, String> {
        let deadline = Instant::now() + timeout;
        let mut guard = self.inbox.lock().map_err(|_| "control inbox lock poisoned".to_string())?;
        loop {
            if let Some(pos) = guard.iter().position(|f| {
                f.command == expected_cmd && expected_seq.map_or(true, |s| f.sequence == s)
            }) {
                return Ok(guard.remove(pos).unwrap());
            }
            if self.stop.load(Ordering::Acquire) {
                return Err("control channel closed while waiting for response".to_string());
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(format!("timed out waiting for MiPlay command 0x{:04X}", expected_cmd));
            }
            let remaining = deadline - now;
            let (next_guard, _) = self
                .inbox_cv
                .wait_timeout(guard, remaining)
                .map_err(|_| "control inbox wait failed".to_string())?;
            guard = next_guard;
        }
    }

    fn try_take_frame(&self, expected_cmd: u16) -> Option<CommandFrame> {
        let mut guard = self.inbox.lock().ok()?;
        let pos = guard.iter().position(|f| f.command == expected_cmd)?;
        guard.remove(pos)
    }
}

#[derive(Default)]
struct EndpointSlotState {
    session_owned: bool,
    active_transients: usize,
}

struct EndpointSlot {
    state: Mutex<EndpointSlotState>,
    cv: Condvar,
}

impl EndpointSlot {
    fn new() -> Self {
        Self {
            state: Mutex::new(EndpointSlotState::default()),
            cv: Condvar::new(),
        }
    }
}

/// Process-wide per-`(Ipv4Addr, port)` arbiter for MiPlay TCP control connections (default 8899).
/// Ensures active streaming sessions hold exclusive ownership and transient discovery/volume calls
/// skip active sessions and serialize among themselves.
pub struct EndpointArbiter;

fn arbiter_slots() -> &'static Mutex<HashMap<(Ipv4Addr, u16), Arc<EndpointSlot>>> {
    static SLOTS: OnceLock<Mutex<HashMap<(Ipv4Addr, u16), Arc<EndpointSlot>>>> = OnceLock::new();
    SLOTS.get_or_init(|| Mutex::new(HashMap::new()))
}

fn get_or_create_slot(addr: Ipv4Addr, port: u16) -> Arc<EndpointSlot> {
    let mut map = arbiter_slots().lock().unwrap_or_else(|e| e.into_inner());
    Arc::clone(map.entry((addr, port)).or_insert_with(|| Arc::new(EndpointSlot::new())))
}

pub struct SessionEndpointLease {
    slot: Arc<EndpointSlot>,
    released: bool,
}

impl Drop for SessionEndpointLease {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut st = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
        st.session_owned = false;
        self.slot.cv.notify_all();
    }
}

pub struct TransientEndpointLease {
    slot: Arc<EndpointSlot>,
    released: bool,
}

impl Drop for TransientEndpointLease {
    fn drop(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut st = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
        st.active_transients = st.active_transients.saturating_sub(1);
        self.slot.cv.notify_all();
    }
}

impl EndpointArbiter {
    pub fn acquire_session(
        addr: Ipv4Addr,
        port: u16,
        timeout: Duration,
    ) -> Result<SessionEndpointLease, String> {
        let slot = get_or_create_slot(addr, port);
        let deadline = Instant::now() + timeout;
        let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.session_owned {
            return Err(format!("another active MiPlay session already owns {}:{}", addr, port));
        }
        st.session_owned = true;
        while st.active_transients > 0 {
            let now = Instant::now();
            if now >= deadline {
                st.session_owned = false;
                slot.cv.notify_all();
                return Err(format!(
                    "timed out waiting for transient probe on {}:{} to drain",
                    addr, port
                ));
            }
            let (guard, _) = slot
                .cv
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
        }
        Ok(SessionEndpointLease {
            slot: Arc::clone(&slot),
            released: false,
        })
    }

    pub fn try_acquire_transient(
        addr: Ipv4Addr,
        port: u16,
        timeout: Duration,
    ) -> Option<TransientEndpointLease> {
        let slot = get_or_create_slot(addr, port);
        let deadline = Instant::now() + timeout;
        let mut st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if st.session_owned {
                return None;
            }
            if st.active_transients == 0 {
                st.active_transients = 1;
                return Some(TransientEndpointLease {
                    slot: Arc::clone(&slot),
                    released: false,
                });
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            let (guard, _) = slot
                .cv
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(|e| e.into_inner());
            st = guard;
        }
    }

    pub fn is_session_owned(addr: Ipv4Addr, port: u16) -> bool {
        let map = arbiter_slots().lock().unwrap_or_else(|e| e.into_inner());
        let Some(slot) = map.get(&(addr, port)) else {
            return false;
        };
        let st = slot.state.lock().unwrap_or_else(|e| e.into_inner());
        st.session_owned
    }
}

fn read_exact_nonblocking(
    stream: &mut TcpStream,
    buf: &mut [u8],
    deadline: Instant,
) -> std::io::Result<()> {
    let mut read_total = 0usize;
    while read_total < buf.len() {
        match stream.read(&mut buf[read_total..]) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    ErrorKind::UnexpectedEof,
                    "connection closed",
                ))
            }
            Ok(n) => read_total += n,
            Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(ref e)
                if e.kind() == ErrorKind::WouldBlock
                    || e.kind() == ErrorKind::TimedOut
                    || e.raw_os_error() == Some(997) =>
            {
                if Instant::now() >= deadline {
                    return Err(std::io::Error::new(
                        ErrorKind::TimedOut,
                        "TCP read timed out",
                    ));
                }
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn read_command_frame_deadline(
    stream: &mut TcpStream,
    deadline: Instant,
) -> Result<CommandFrame, String> {
    let mut header = [0u8; COMMAND_HEADER_LEN];
    read_exact_nonblocking(stream, &mut header, deadline)
        .map_err(|e| format!("failed to read frame header: {}", e))?;
    if header[0] != COMMAND_FRAME_MAGIC {
        return Err("invalid MiPlay command frame magic".to_string());
    }
    let command = u16::from_be_bytes([header[1], header[2]]);
    let sequence = u16::from_be_bytes([header[3], header[4]]);
    let len = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
    if len > MAX_PAYLOAD_LEN {
        return Err(format!("MiPlay frame payload too large: {}", len));
    }
    let mut payload = vec![0u8; len];
    if len > 0 {
        read_exact_nonblocking(stream, &mut payload, deadline)
            .map_err(|e| format!("failed to read frame payload: {}", e))?;
    }
    Ok(CommandFrame {
        command,
        sequence,
        payload,
    })
}

fn compute_legacy_challenge_response(challenge: &[u8]) -> Vec<u8> {
    let key_hex = md5_hex_lower(b"0.0.0.0");
    let mac = hmac_sha1(&key_hex, challenge);
    to_lower_hex(&mac).into_bytes()
}

fn open_transient_legacy_session(
    addr: Ipv4Addr,
    port: u16,
    deadline: Instant,
) -> Result<TcpStream, String> {
    let now = Instant::now();
    if now >= deadline {
        return Err("timed out before connecting".to_string());
    }
    let sock_addr = SocketAddrV4::new(addr, port);
    let mut stream = TcpStream::connect_timeout(&sock_addr.into(), deadline - now)
        .map_err(|e| format!("failed to connect {}: {}", sock_addr, e))?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_nonblocking(true);

    let mut challenge_frame = None;
    for _ in 0..4 {
        let frame = read_command_frame_deadline(&mut stream, deadline)?;
        if frame.command == CMD_LEGACY_SAFETY_CHALLENGE && !frame.payload.is_empty() {
            challenge_frame = Some(frame);
            break;
        }
    }
    let challenge = challenge_frame
        .ok_or_else(|| "MiPlay speaker did not send legacy challenge".to_string())?;
    let ver_frame = CommandFrame::encode(CMD_NATIVE_SOURCE_VERSION, 0, NATIVE_SOURCE_VERSION_PAYLOAD)
        .map_err(|e| e.to_string())?;
    let ack_bytes = compute_legacy_challenge_response(&challenge.payload);
    let ack_frame =
        CommandFrame::encode(CMD_LEGACY_SAFETY_ACK, challenge.sequence, &ack_bytes)
            .map_err(|e| e.to_string())?;
    let mut batch = Vec::with_capacity(ver_frame.len() + ack_frame.len());
    batch.extend_from_slice(&ver_frame);
    batch.extend_from_slice(&ack_frame);
    let remaining = deadline.saturating_duration_since(Instant::now());
    write_all_nonblocking(&mut stream, &batch, remaining)
        .map_err(|e| format!("failed to write legacy handshake: {}", e))?;
    Ok(stream)
}

/// Opens a transient TCP control connection (guarded by `EndpointArbiter`), completes the
/// legacy `0x0028` challenge handshake, sends `CMD_GET_DEVICE_INFO`, and closes TCP cleanly
/// without sending `CMD_CLOSE_DEVICE`. Returns `Ok(None)` if an active session owns the endpoint.
pub fn probe_device_info(
    addr: Ipv4Addr,
    port: u16,
    timeout: Duration,
) -> Result<Option<Vec<(String, String)>>, String> {
    let deadline = Instant::now() + timeout;
    let Some(_lease) = EndpointArbiter::try_acquire_transient(addr, port, timeout) else {
        return Ok(None);
    };
    let mut stream = open_transient_legacy_session(addr, port, deadline)?;
    let get_info = CommandFrame::encode(CMD_GET_DEVICE_INFO, 1, &[]).map_err(|e| e.to_string())?;
    write_all_nonblocking(
        &mut stream,
        &get_info,
        deadline.saturating_duration_since(Instant::now()),
    )
    .map_err(|e| format!("failed to send GetDeviceInfo: {}", e))?;

    for _ in 0..8 {
        let frame = read_command_frame_deadline(&mut stream, deadline)?;
        if frame.command == CMD_GET_DEVICE_INFO_ACK {
            let (fields, _) = try_decode_device_info_map(&frame.payload)
                .ok_or_else(|| "invalid GetDeviceInfoAck payload".to_string())?;
            let _ = stream.shutdown(Shutdown::Both);
            return Ok(Some(fields));
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
    Err("did not receive GetDeviceInfoAck".to_string())
}

/// Reads speaker volume (`0..=100`) over a transient TCP control connection without sending
/// `CMD_CLOSE_DEVICE`. Returns `Ok(None)` if an active session owns the endpoint.
pub fn get_idle_volume(
    addr: Ipv4Addr,
    port: u16,
    timeout: Duration,
) -> Result<Option<u32>, String> {
    let deadline = Instant::now() + timeout;
    let Some(_lease) = EndpointArbiter::try_acquire_transient(addr, port, timeout) else {
        return Ok(None);
    };
    let mut stream = open_transient_legacy_session(addr, port, deadline)?;
    let req = CommandFrame::encode(CMD_GET_VOLUME, 1, &[]).map_err(|e| e.to_string())?;
    write_all_nonblocking(
        &mut stream,
        &req,
        deadline.saturating_duration_since(Instant::now()),
    )
    .map_err(|e| format!("failed to send GetVolume: {}", e))?;

    for _ in 0..8 {
        let frame = read_command_frame_deadline(&mut stream, deadline)?;
        if frame.command == CMD_GET_VOLUME_ACK && frame.sequence == 1 && frame.payload.len() >= 4 {
            let tail = &frame.payload[frame.payload.len() - 4..];
            let vol = u32::from_be_bytes([tail[0], tail[1], tail[2], tail[3]]);
            let _ = stream.shutdown(Shutdown::Both);
            if vol <= 100 {
                return Ok(Some(vol));
            }
            return Err(format!("invalid volume value: {}", vol));
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
    Err("did not receive GetVolumeAck".to_string())
}

/// Sets speaker volume (`0..=100`) over a transient TCP control connection without sending
/// `CMD_CLOSE_DEVICE`. Returns `Ok(false)` if an active session owns the endpoint.
pub fn set_idle_volume(
    addr: Ipv4Addr,
    port: u16,
    volume: u32,
    timeout: Duration,
) -> Result<bool, String> {
    let clamped = volume.min(100);
    let deadline = Instant::now() + timeout;
    let Some(_lease) = EndpointArbiter::try_acquire_transient(addr, port, timeout) else {
        return Ok(false);
    };
    let mut stream = open_transient_legacy_session(addr, port, deadline)?;
    let payload = encode_set_volume_payload(clamped).map_err(|e| e.to_string())?;
    let req = CommandFrame::encode(CMD_SET_VOLUME, 1, &payload).map_err(|e| e.to_string())?;
    write_all_nonblocking(
        &mut stream,
        &req,
        deadline.saturating_duration_since(Instant::now()),
    )
    .map_err(|e| format!("failed to send SetVolume: {}", e))?;

    for _ in 0..8 {
        let frame = read_command_frame_deadline(&mut stream, deadline)?;
        if frame.command == CMD_SET_VOLUME_ACK && frame.sequence == 1 && frame.payload.len() >= 4 {
            let _ = stream.shutdown(Shutdown::Both);
            return Ok(true);
        }
    }
    let _ = stream.shutdown(Shutdown::Both);
    Err("did not receive SetVolumeAck".to_string())
}

pub struct MiPlayControlClient {
    shared: Arc<ControlShared>,
    reader_thread: Option<JoinHandle<()>>,
    heartbeat_thread: Option<JoinHandle<()>>,
    // Declared last so `MiPlayControlClient::drop` closes TCP 8899 and joins threads
    // BEFORE releasing the endpoint lease.
    _endpoint_lease: SessionEndpointLease,
}

fn write_all_nonblocking(
    stream: &mut TcpStream,
    mut data: &[u8],
    timeout: Duration,
) -> std::io::Result<()> {
    let deadline = Instant::now() + timeout;
    while !data.is_empty() {
        match stream.write(data) {
            Ok(0) => return Err(std::io::Error::new(ErrorKind::WriteZero, "stream closed")),
            Ok(n) => data = &data[n..],
            Err(ref e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(ref e) if e.kind() == ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    return Err(std::io::Error::new(ErrorKind::TimedOut, "TCP write timed out"));
                }
                thread::sleep(Duration::from_millis(1));
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

impl MiPlayControlClient {
    pub fn connect(receiver_addr: Ipv4Addr, control_port: u16) -> Result<Self, String> {
        let endpoint_lease =
            EndpointArbiter::acquire_session(receiver_addr, control_port, Duration::from_secs(3))?;
        let addr = SocketAddrV4::new(receiver_addr, control_port);
        let mut stream = TcpStream::connect_timeout(&addr.into(), Duration::from_secs(5))
            .map_err(|e| format!("failed to connect MiPlay control {}: {}", addr, e))?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_nonblocking(true);
        // HyperOS 2.0 / OH2P speakers send an immediate 0x0028 legacy safety challenge on TCP 8899
        // and close the control socket (~0.5s after OpenDevice) if 0x0029 is not answered.
        try_answer_initial_legacy_challenge(&mut stream, Duration::from_millis(150));

        let shared = Arc::new(ControlShared {
            peer_addr: addr,
            stop: AtomicBool::new(false),
            paused: AtomicBool::new(false),
            has_volume: AtomicBool::new(false),
            last_volume: AtomicU32::new(0),
            notify_count: AtomicU64::new(0),
            next_seq: AtomicU16::new(1),
            stream: Mutex::new(Some(stream)),
            safety_cipher: Mutex::new(None),
            inbox: Mutex::new(VecDeque::with_capacity(16)),
            inbox_cv: Condvar::new(),
        });

        let shared_rx = Arc::clone(&shared);
        let reader_thread = thread::spawn(move || {
            enum ReadStep {
                NoStream,
                Disconnected,
                Bytes(usize),
                WouldBlock,
                IoPending,
            }

            let mut rx_buf = Vec::with_capacity(2048);
            let mut tmp = [0u8; 1024];
            while !shared_rx.stop.load(Ordering::Acquire) {
                let step = {
                    let Ok(mut slot) = shared_rx.stream.lock() else {
                        break;
                    };
                    match slot.as_mut() {
                        None => ReadStep::NoStream,
                        Some(stream) => match stream.read(&mut tmp) {
                            Ok(0) => {
                                // Drop the dead socket while still holding `slot` so we never
                                // evict a freshly reconnected stream installed by send_command().
                                slot.take();
                                ReadStep::Disconnected
                            }
                            Ok(n) => ReadStep::Bytes(n),
                            Err(ref e)
                                if e.kind() == ErrorKind::WouldBlock
                                    || e.kind() == ErrorKind::TimedOut
                                    || e.kind() == ErrorKind::Interrupted =>
                            {
                                ReadStep::WouldBlock
                            }
                            Err(ref e) if e.raw_os_error() == Some(997) => ReadStep::IoPending,
                            Err(_) => {
                                slot.take();
                                ReadStep::Disconnected
                            }
                        },
                    }
                };
                match step {
                    ReadStep::NoStream => {
                        thread::sleep(Duration::from_millis(20));
                    }
                    ReadStep::Disconnected => {
                        rx_buf.clear();
                        thread::sleep(Duration::from_millis(20));
                    }
                    ReadStep::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    ReadStep::IoPending => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    ReadStep::Bytes(n) => {
                        rx_buf.extend_from_slice(&tmp[..n]);
                        while let Some((mut frame, consumed)) = CommandFrame::try_decode(&rx_buf) {
                            rx_buf.drain(..consumed);
                            if !is_clear_handshake_command(frame.command) {
                                if let Ok(mut cipher_slot) = shared_rx.safety_cipher.lock() {
                                    if let Some(cipher) = cipher_slot.as_mut() {
                                        if let Ok(plain) = cipher.decrypt_v1(&frame.payload) {
                                            frame.payload = plain;
                                        }
                                    }
                                }
                            }
                            match frame.command {
                                CMD_LEGACY_SAFETY_CHALLENGE if !frame.payload.is_empty() => {
                                    let ack_bytes = compute_legacy_challenge_response(&frame.payload);
                                    if let Ok(mut slot) = shared_rx.stream.lock() {
                                        if let Some(stream) = slot.as_mut() {
                                            let _ = shared_rx.write_frame(
                                                stream,
                                                CMD_LEGACY_SAFETY_ACK,
                                                frame.sequence,
                                                &ack_bytes,
                                            );
                                        }
                                    }
                                }
                                CMD_PAUSE_ACK => {
                                    shared_rx.paused.store(true, Ordering::Release);
                                }
                                CMD_RESUME_ACK => {
                                    shared_rx.paused.store(false, Ordering::Release);
                                }
                                CMD_SET_VOLUME_ACK => {
                                    // OH2P returns 5 bytes (status=0 + 4-byte BE volume);
                                    // legacy receivers return 4 bytes (BE volume).
                                    let vol_bytes = match frame.payload.as_slice() {
                                        [b0, b1, b2, b3] | [0, b0, b1, b2, b3] => {
                                            Some([*b0, *b1, *b2, *b3])
                                        }
                                        _ => None,
                                    };
                                    if let Some(bytes) = vol_bytes {
                                        let vol = u32::from_be_bytes(bytes);
                                        if vol <= 100 {
                                            shared_rx.last_volume.store(vol, Ordering::Release);
                                            shared_rx.has_volume.store(true, Ordering::Release);
                                        }
                                    }
                                }
                                CMD_GET_VOLUME_ACK => {
                                    if frame.payload.len() >= 4 {
                                        let slice = &frame.payload[frame.payload.len() - 4..];
                                        let vol = u32::from_be_bytes([
                                            slice[0], slice[1], slice[2], slice[3],
                                        ]);
                                        if vol <= 100 {
                                            shared_rx.last_volume.store(vol, Ordering::Release);
                                            shared_rx.has_volume.store(true, Ordering::Release);
                                        }
                                    }
                                }
                                CMD_NOTIFY => {
                                    shared_rx.notify_count.fetch_add(1, Ordering::Relaxed);
                                    if let Some(paused) = decode_notify_paused_state(&frame.payload) {
                                        shared_rx.paused.store(paused, Ordering::Release);
                                    }
                                    if let Some(vol) = decode_notify_volume(&frame.payload) {
                                        shared_rx.last_volume.store(vol, Ordering::Release);
                                        shared_rx.has_volume.store(true, Ordering::Release);
                                    }
                                }
                                _ => {}
                            }
                            if is_queued_response_command(frame.command) {
                                if let Ok(mut inbox) = shared_rx.inbox.lock() {
                                    if inbox.len() >= MAX_INBOX_FRAMES {
                                        inbox.pop_front();
                                    }
                                    inbox.push_back(frame);
                                    shared_rx.inbox_cv.notify_all();
                                }
                            }
                        }
                    }
                }
            }
        });

        let shared_hb = Arc::clone(&shared);
        let heartbeat_thread = thread::spawn(move || {
            let mut ticks = 0u32;
            while !shared_hb.stop.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(100));
                ticks += 1;
                if ticks >= 50 {
                    ticks = 0;
                    if shared_hb.send_command(CMD_HEARTBEAT, &[]).is_err() {
                        break;
                    }
                }
            }
        });

        Ok(Self {
            shared,
            reader_thread: Some(reader_thread),
            heartbeat_thread: Some(heartbeat_thread),
            _endpoint_lease: endpoint_lease,
        })
    }

    pub fn send_bootstrap_and_open(&self, sender_ipv4: Ipv4Addr, rtsp_port: u16) -> Result<(), String> {
        self.shared.send_command(CMD_NATIVE_SOURCE_VERSION, NATIVE_SOURCE_VERSION_PAYLOAD)?;
        let play_source = encode_set_play_source_payload("dlnacast", "", "");
        self.shared.send_command(CMD_SET_PLAY_SOURCE, &play_source)?;
        self.send_set_media_info(DEFAULT_SOURCE_NAME, 24)?;
        let open = encode_open_device_payload(sender_ipv4, rtsp_port, 1);
        self.shared.send_command(CMD_OPEN_DEVICE, &open)?;
        Ok(())
    }

    pub(crate) fn spawn_open_retry_sender(
        &self,
        sender_ipv4: Ipv4Addr,
        rtsp_port: u16,
    ) -> impl FnOnce() + Send + 'static {
        let shared = Arc::clone(&self.shared);
        move || {
            if shared.stop.load(Ordering::Acquire) {
                return;
            }
            let _ = shared.send_command(CMD_CLOSE_DEVICE, &[]);
            thread::sleep(Duration::from_millis(250));
            if shared.stop.load(Ordering::Acquire) {
                return;
            }
            let _ = shared.send_command(CMD_NATIVE_SOURCE_VERSION, NATIVE_SOURCE_VERSION_PAYLOAD);
            let play_source = encode_set_play_source_payload("dlnacast", "", "");
            let _ = shared.send_command(CMD_SET_PLAY_SOURCE, &play_source);
            let media_info = encode_set_media_info_payload(
                DEFAULT_MEDIA_ARTIST,
                "",
                DEFAULT_MEDIA_TITLE,
                0,
                DEFAULT_SOURCE_NAME,
                24,
            );
            let _ = shared.send_command(CMD_SET_MEDIA_INFO, &media_info);
            let open = encode_open_device_payload(sender_ipv4, rtsp_port, 1);
            let _ = shared.send_command(CMD_OPEN_DEVICE, &open);
        }
    }

    pub fn send_set_media_info(&self, source_name: &str, volume: u32) -> Result<(), String> {
        self.send_media_metadata(DEFAULT_MEDIA_ARTIST, "", DEFAULT_MEDIA_TITLE, 0, source_name, volume)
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
        let payload = encode_set_media_info_payload(artist, album, title, duration_ms, source_name, volume);
        self.shared.send_command(CMD_SET_MEDIA_INFO, &payload)?;
        Ok(())
    }

    pub fn enable_safety_cipher(
        &self,
        key: [u8; AES_BLOCK_LEN],
        encrypt_iv: [u8; AES_BLOCK_LEN],
        decrypt_iv: [u8; AES_BLOCK_LEN],
    ) -> Result<(), String> {
        let mut slot = self
            .shared
            .safety_cipher
            .lock()
            .map_err(|_| "safety cipher lock poisoned".to_string())?;
        *slot = Some(SafetyDataSessionCipher::new(key, encrypt_iv, decrypt_iv));
        Ok(())
    }

    pub fn disable_safety_cipher(&self) -> Result<(), String> {
        let mut slot = self
            .shared
            .safety_cipher
            .lock()
            .map_err(|_| "safety cipher lock poisoned".to_string())?;
        *slot = None;
        Ok(())
    }

    pub fn send_raw_command(&self, command: u16, payload: &[u8]) -> Result<u16, String> {
        self.shared.send_command(command, payload)
    }

    pub fn notify_count(&self) -> u64 {
        self.shared.notify_count.load(Ordering::Relaxed)
    }

    /// Executes the modern MiPlay Safety handshake:
    /// `0x0036 (3.1.6030516)` -> `0x1400/0x1401 SafetyInfo` -> `0x1402/0x1403 SafetyAuth`
    /// -> verifies peer HMAC -> enables rolling `SafetyData v1` AES-128-CBC cipher.
    pub fn perform_safety_handshake(
        &self,
        auth_key: &str,
        timestamp_us: u64,
        timeout: Duration,
    ) -> Result<SafetyHandshakeResult, String> {
        if auth_key.len() != 16 && auth_key.len() != 32 {
            return Err("auth_key must be 16 or 32 ASCII bytes".to_string());
        }

        // 1. NativeSourceVersion (18.0.0.3)
        let ver_seq = self
            .shared
            .send_command(CMD_NATIVE_SOURCE_VERSION, NATIVE_SOURCE_VERSION_18_0_0_3_PAYLOAD)?;
        let _ = self
            .shared
            .wait_for_frame(CMD_NATIVE_SOURCE_VERSION_ACK, Some(ver_seq), timeout)?;

        // 2. SafetyInfo offer (0x1400) -> ack (0x1401)
        let offer_json = SafetyInfoOffer::NATIVE_18_0_0_3.encode_json();
        let offer_env = SafetyEnvelope::encode(false, SAFETY_VALUE_TYPE, &offer_json)
            .map_err(|e| e.to_string())?;
        let info_seq = self.shared.send_command(CMD_SAFETY_INFO, &offer_env)?;
        let info_ack_frame = self
            .shared
            .wait_for_frame(CMD_SAFETY_INFO_ACK, Some(info_seq), timeout)?;
        let (info_env, consumed) = SafetyEnvelope::try_decode(&info_ack_frame.payload)
            .ok_or_else(|| "invalid SafetyInfoAck OPack envelope".to_string())?;
        if consumed != info_ack_frame.payload.len() || !info_env.is_ack {
            return Err("unexpected SafetyInfoAck envelope framing".to_string());
        }
        let info_ack = SafetyInfoAck::try_decode_json(&info_env.payload)
            .ok_or_else(|| "invalid SafetyInfoAck JSON payload".to_string())?;
        if info_ack.result != "0" {
            return Err(format!("receiver rejected SafetyInfo with result {}", info_ack.result));
        }

        let alg = info_ack
            .selection
            .auth_algorithm_type
            .and_then(SafetyHashAlgorithm::from_u32)
            .unwrap_or(SafetyHashAlgorithm::Sha256);
        let aes_key_type = info_ack.selection.aes_key_type.unwrap_or(1);
        let aes_iv_type = info_ack.selection.aes_iv_type.unwrap_or(2);

        // 3. SafetyAuth challenge (0x1402) -> ack (0x1403)
        let challenge = SafetyAuthChallenge::create(timestamp_us);
        let ch_json = challenge.encode_json().map_err(|e| e.to_string())?;
        let ch_env = SafetyEnvelope::encode(false, SAFETY_VALUE_TYPE, &ch_json)
            .map_err(|e| e.to_string())?;
        let auth_seq = self.shared.send_command(CMD_SAFETY_AUTH, &ch_env)?;
        let auth_ack_frame = self
            .shared
            .wait_for_frame(CMD_SAFETY_AUTH_ACK, Some(auth_seq), timeout)?;
        let (auth_env, auth_consumed) = SafetyEnvelope::try_decode(&auth_ack_frame.payload)
            .ok_or_else(|| "invalid SafetyAuthAck OPack envelope".to_string())?;
        if auth_consumed != auth_ack_frame.payload.len() || !auth_env.is_ack {
            return Err("unexpected SafetyAuthAck envelope framing".to_string());
        }
        let auth_ack = SafetyAuthAck::try_decode_json(&auth_env.payload)
            .ok_or_else(|| "invalid SafetyAuthAck JSON payload".to_string())?;
        if !auth_ack.verify(&challenge.auth_message, auth_key, alg) {
            return Err("SafetyAuthAck HMAC verification failed".to_string());
        }

        // Answer interleaved peer SafetyAuth challenge if one arrived.
        if let Some(peer_ch_frame) = self.shared.try_take_frame(CMD_SAFETY_AUTH) {
            if let Some((peer_env, peer_len)) = SafetyEnvelope::try_decode(&peer_ch_frame.payload) {
                if peer_len == peer_ch_frame.payload.len() && !peer_env.is_ack {
                    if let Some(peer_ch) = SafetyAuthChallenge::try_decode_json(&peer_env.payload) {
                        let reply = SafetyAuthAck::create(&peer_ch.auth_message, auth_key, alg);
                        if let Ok(reply_json) = reply.encode_json() {
                            if let Ok(reply_env) =
                                SafetyEnvelope::encode(true, SAFETY_VALUE_TYPE, &reply_json)
                            {
                                let _ = self.shared.send_command(CMD_SAFETY_AUTH_ACK, &reply_env);
                            }
                        }
                    }
                }
            }
        }

        // 4. Derive AES-128-CBC key and IV and activate SafetyData v1.
        let (key_slice, iv_slice) = if auth_key.len() == 16 {
            if aes_key_type != 1 || aes_iv_type != 1 {
                return Err("16-byte auth_key requires aes_key_type=1 and aes_iv_type=1".to_string());
            }
            (auth_key, auth_key)
        } else {
            let k = select_derived_aes_material(auth_key, aes_key_type).map_err(|e| e.to_string())?;
            let v = select_derived_aes_material(auth_key, aes_iv_type).map_err(|e| e.to_string())?;
            (k, v)
        };
        let key: [u8; AES_BLOCK_LEN] = key_slice
            .as_bytes()
            .try_into()
            .map_err(|_| "derived AES key must be 16 bytes".to_string())?;
        let iv: [u8; AES_BLOCK_LEN] = iv_slice
            .as_bytes()
            .try_into()
            .map_err(|_| "derived AES IV must be 16 bytes".to_string())?;
        self.enable_safety_cipher(key, iv, iv)?;

        Ok(SafetyHandshakeResult {
            algorithm: alg,
            aes_key_type,
            aes_iv_type,
        })
    }

    pub fn get_device_info(&self, timeout: Duration) -> Result<Vec<(String, String)>, String> {
        let seq = self.shared.send_command(CMD_GET_DEVICE_INFO, &[])?;
        let ack = self
            .shared
            .wait_for_frame(CMD_GET_DEVICE_INFO_ACK, Some(seq), timeout)?;
        let (fields, consumed) = try_decode_device_info_map(&ack.payload)
            .ok_or_else(|| "invalid GetDeviceInfoAck payload".to_string())?;
        if consumed != ack.payload.len() {
            return Err("GetDeviceInfoAck contained trailing bytes".to_string());
        }
        Ok(fields)
    }

    pub fn set_local_device_info(&self, json_payload: &[u8]) -> Result<(), String> {
        self.shared.send_command(CMD_SET_LOCAL_DEVICE_INFO, json_payload)?;
        Ok(())
    }

    pub fn get_mirror_mode(&self, timeout: Duration) -> Result<u32, String> {
        let seq = self.shared.send_command(CMD_GET_MIRROR_MODE, &[])?;
        let ack = self
            .shared
            .wait_for_frame(CMD_GET_MIRROR_MODE_ACK, Some(seq), timeout)?;
        if ack.payload.len() != 5 || ack.payload[0] != 0 {
            return Err("invalid GetMirrorModeAck payload".to_string());
        }
        Ok(u32::from_be_bytes([
            ack.payload[1],
            ack.payload[2],
            ack.payload[3],
            ack.payload[4],
        ]))
    }

    pub fn add_mirror(&self, sender_ipv4: Ipv4Addr, media_port: u16) -> Result<(), String> {
        let payload = encode_add_mirror_payload(sender_ipv4, media_port);
        self.shared.send_command(CMD_ADD_MIRROR, &payload)?;
        Ok(())
    }

    pub fn get_state(&self, timeout: Duration) -> Result<Vec<u8>, String> {
        let seq = self.shared.send_command(CMD_GET_STATE, &[])?;
        let ack = self.shared.wait_for_frame(CMD_GET_STATE_ACK, Some(seq), timeout)?;
        Ok(ack.payload)
    }

    pub fn pause(&self) -> Result<(), String> {
        self.shared.send_command(CMD_PAUSE, &[])?;
        self.shared.paused.store(true, Ordering::Release);
        Ok(())
    }

    pub fn resume(&self) -> Result<(), String> {
        self.shared.send_command(CMD_RESUME, &[])?;
        thread::sleep(RESUME_REPEAT_DELAY);
        self.shared.send_command(CMD_RESUME, &[])?;
        self.shared.paused.store(false, Ordering::Release);
        Ok(())
    }

    pub fn set_volume(&self, volume: u32) -> Result<(), String> {
        let payload = encode_set_volume_payload(volume).map_err(|e| e.to_string())?;
        self.shared.send_command(CMD_SET_VOLUME, &payload)?;
        self.shared.last_volume.store(volume, Ordering::Release);
        self.shared.has_volume.store(true, Ordering::Release);
        Ok(())
    }

    pub fn is_paused(&self) -> bool {
        self.shared.paused.load(Ordering::Acquire)
    }

    pub fn last_volume(&self) -> Option<u32> {
        if self.shared.has_volume.load(Ordering::Acquire) {
            Some(self.shared.last_volume.load(Ordering::Acquire))
        } else {
            None
        }
    }

    pub fn close(&mut self) {
        if self.shared.stop.swap(true, Ordering::AcqRel) {
            return;
        }
        self.shared.inbox_cv.notify_all();
        let _ = self.shared.send_command(CMD_CLOSE_DEVICE, &[]);
        if let Ok(mut slot) = self.shared.stream.lock() {
            if let Some(s) = slot.take() {
                let _ = s.shutdown(Shutdown::Both);
            }
        }
        if let Some(h) = self.reader_thread.take() {
            let _ = h.join();
        }
        if let Some(h) = self.heartbeat_thread.take() {
            let _ = h.join();
        }
    }
}

impl Drop for MiPlayControlClient {
    fn drop(&mut self) {
        self.close();
    }
}

fn try_answer_initial_legacy_challenge(stream: &mut TcpStream, wait: Duration) {
    // Only apply the short `wait` budget before the first byte arrives; once a frame has
    // started, use a generous completion deadline so we never truncate a frame mid-stream
    // and desync subsequent reads on the same TcpStream.
    let first_byte_deadline = Instant::now() + wait;
    let mut header = [0u8; COMMAND_HEADER_LEN];
    loop {
        match stream.read(&mut header[..1]) {
            Ok(0) => return,
            Ok(_) => break,
            Err(ref e)
                if e.kind() == ErrorKind::WouldBlock
                    || e.kind() == ErrorKind::TimedOut
                    || e.kind() == ErrorKind::Interrupted
                    || e.raw_os_error() == Some(997) =>
            {
                if Instant::now() >= first_byte_deadline {
                    return;
                }
                thread::sleep(Duration::from_millis(2));
            }
            Err(_) => return,
        }
    }

    if header[0] != COMMAND_FRAME_MAGIC {
        return;
    }
    let frame_deadline = Instant::now() + Duration::from_secs(2);
    if read_exact_nonblocking(stream, &mut header[1..], frame_deadline).is_err() {
        return;
    }
    let command = u16::from_be_bytes([header[1], header[2]]);
    let sequence = u16::from_be_bytes([header[3], header[4]]);
    let len = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
    if len > MAX_PAYLOAD_LEN {
        return;
    }
    let mut payload = vec![0u8; len];
    if len > 0 && read_exact_nonblocking(stream, &mut payload, frame_deadline).is_err() {
        return;
    }

    if command == CMD_LEGACY_SAFETY_CHALLENGE && !payload.is_empty() {
        let ver_frame = match CommandFrame::encode(
            CMD_NATIVE_SOURCE_VERSION,
            0,
            NATIVE_SOURCE_VERSION_PAYLOAD,
        ) {
            Ok(f) => f,
            Err(_) => return,
        };
        let ack_bytes = compute_legacy_challenge_response(&payload);
        let ack_frame = match CommandFrame::encode(CMD_LEGACY_SAFETY_ACK, sequence, &ack_bytes) {
            Ok(f) => f,
            Err(_) => return,
        };
        let mut batch = Vec::with_capacity(ver_frame.len() + ack_frame.len());
        batch.extend_from_slice(&ver_frame);
        batch.extend_from_slice(&ack_frame);
        let _ = write_all_nonblocking(stream, &batch, Duration::from_secs(2));
    }
}

fn decode_notify_paused_state(payload: &[u8]) -> Option<bool> {
    if payload.is_empty() {
        return None;
    }
    let label_len = payload[0] as usize;
    if label_len == 0 || payload.len() < label_len + 3 {
        return None;
    }
    let label = std::str::from_utf8(&payload[1..1 + label_len]).ok()?;
    if label != "state" {
        return None;
    }
    let type_offset = 1 + label_len;
    if payload[type_offset] != 0x03 {
        return None;
    }
    match payload[type_offset + 1] {
        2 => Some(false),
        3 => Some(true),
        _ => None,
    }
}

fn decode_notify_volume(payload: &[u8]) -> Option<u32> {
    if payload.is_empty() {
        return None;
    }
    let label_len = payload[0] as usize;
    if label_len == 0 || payload.len() < 1 + label_len + 5 {
        return None;
    }
    let label = std::str::from_utf8(&payload[1..1 + label_len]).ok()?;
    if label != "volume" {
        return None;
    }
    let type_offset = 1 + label_len;
    if payload[type_offset] != 0x07 {
        return None;
    }
    let vol = u32::from_be_bytes([
        payload[type_offset + 1],
        payload[type_offset + 2],
        payload[type_offset + 3],
        payload[type_offset + 4],
    ]);
    if vol <= 100 { Some(vol) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn endpoint_arbiter_enforces_mutual_exclusion_and_drains_transient() {
        let ip = Ipv4Addr::new(198, 51, 100, 10);
        let port = 28899;

        let t1 = EndpointArbiter::try_acquire_transient(ip, port, Duration::from_millis(200))
            .expect("first transient should succeed");
        let ip_bg = ip;
        let session_thread = thread::spawn(move || {
            EndpointArbiter::acquire_session(ip_bg, port, Duration::from_secs(2))
        });
        thread::sleep(Duration::from_millis(30));

        // While session is waiting, new transients are blocked immediately.
        assert!(EndpointArbiter::try_acquire_transient(ip, port, Duration::from_millis(50)).is_none());
        drop(t1);

        let s1 = session_thread
            .join()
            .unwrap()
            .expect("session should acquire after transient drains");
        assert!(EndpointArbiter::is_session_owned(ip, port));
        assert!(EndpointArbiter::acquire_session(ip, port, Duration::from_millis(50)).is_err());
        assert!(EndpointArbiter::try_acquire_transient(ip, port, Duration::from_millis(50)).is_none());

        // Different port is independent.
        let s_other = EndpointArbiter::acquire_session(ip, port + 1, Duration::from_millis(50))
            .expect("different port should be independent");
        assert!(EndpointArbiter::is_session_owned(ip, port + 1));
        drop(s_other);
        drop(s1);
        assert!(!EndpointArbiter::is_session_owned(ip, port));
    }

    #[test]
    fn transient_probe_and_idle_volume_skip_close_device_and_respect_session_lease() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let received_close = Arc::new(AtomicBool::new(false));
        let received_close_srv = Arc::clone(&received_close);
        let volume_state = Arc::new(AtomicU32::new(42));
        let volume_state_srv = Arc::clone(&volume_state);

        let server = thread::spawn(move || {
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
                let challenge = CommandFrame::encode(CMD_LEGACY_SAFETY_CHALLENGE, 7, b"nonce-123").unwrap();
                stream.write_all(&challenge).unwrap();
                let mut rx = Vec::new();
                let mut tmp = [0u8; 512];
                loop {
                    match stream.read(&mut tmp) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            rx.extend_from_slice(&tmp[..n]);
                            while let Some((frame, consumed)) = CommandFrame::try_decode(&rx) {
                                rx.drain(..consumed);
                                match frame.command {
                                    CMD_CLOSE_DEVICE => {
                                        received_close_srv.store(true, Ordering::Release);
                                    }
                                    CMD_GET_DEVICE_INFO => {
                                        let payload = encode_device_info_map(&[
                                            ("miName", "OH2P Test"),
                                            ("model", "OH2P"),
                                            ("deviceId", "dev-01"),
                                            ("support", "audio"),
                                        ])
                                        .unwrap();
                                        let ack = CommandFrame::encode(
                                            CMD_GET_DEVICE_INFO_ACK,
                                            frame.sequence,
                                            &payload,
                                        )
                                        .unwrap();
                                        stream.write_all(&ack).unwrap();
                                    }
                                    CMD_GET_VOLUME => {
                                        let vol = volume_state_srv.load(Ordering::Acquire).to_be_bytes();
                                        let ack = CommandFrame::encode(
                                            CMD_GET_VOLUME_ACK,
                                            frame.sequence,
                                            &vol,
                                        )
                                        .unwrap();
                                        stream.write_all(&ack).unwrap();
                                    }
                                    CMD_SET_VOLUME => {
                                        let vol = u32::from_be_bytes(
                                            frame.payload[..4].try_into().unwrap(),
                                        );
                                        volume_state_srv.store(vol, Ordering::Release);
                                        let ack = CommandFrame::encode(
                                            CMD_SET_VOLUME_ACK,
                                            frame.sequence,
                                            &vol.to_be_bytes(),
                                        )
                                        .unwrap();
                                        stream.write_all(&ack).unwrap();
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        });

        let fields = probe_device_info(Ipv4Addr::LOCALHOST, port, Duration::from_secs(2))
            .unwrap()
            .expect("probe should succeed when idle");
        let json = device_info_to_json(&fields);
        assert!(json.contains("OH2P Test"));
        assert!(json.contains("dev-01"));

        let vol = get_idle_volume(Ipv4Addr::LOCALHOST, port, Duration::from_secs(2))
            .unwrap()
            .expect("get_idle_volume should succeed");
        assert_eq!(vol, 42);

        let updated = set_idle_volume(Ipv4Addr::LOCALHOST, port, 67, Duration::from_secs(2))
            .unwrap();
        assert!(updated);
        assert_eq!(volume_state.load(Ordering::Acquire), 67);

        // When session owns endpoint, transient helpers return Ok(None) / Ok(false) immediately.
        let lease = EndpointArbiter::acquire_session(Ipv4Addr::LOCALHOST, port, Duration::from_secs(1))
            .unwrap();
        assert!(probe_device_info(Ipv4Addr::LOCALHOST, port, Duration::from_millis(100))
            .unwrap()
            .is_none());
        assert!(get_idle_volume(Ipv4Addr::LOCALHOST, port, Duration::from_millis(100))
            .unwrap()
            .is_none());
        assert!(!set_idle_volume(Ipv4Addr::LOCALHOST, port, 10, Duration::from_millis(100)).unwrap());
        drop(lease);

        server.join().unwrap();
        assert!(!received_close.load(Ordering::Acquire));
    }

    #[test]
    fn active_control_client_answers_legacy_challenge_and_parses_five_byte_volume_ack() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let challenge_acked = Arc::new(AtomicBool::new(false));
        let challenge_acked_srv = Arc::clone(&challenge_acked);
        let applied_volume = Arc::new(AtomicU32::new(80));
        let applied_volume_srv = Arc::clone(&applied_volume);

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let nonce = b"1234567890123456";
            let expected_ack = compute_legacy_challenge_response(nonce);
            let challenge = CommandFrame::encode(CMD_LEGACY_SAFETY_CHALLENGE, 42, nonce).unwrap();
            stream.write_all(&challenge).unwrap();

            let mut rx = Vec::new();
            let mut tmp = [0u8; 512];
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        rx.extend_from_slice(&tmp[..n]);
                        while let Some((frame, consumed)) = CommandFrame::try_decode(&rx) {
                            rx.drain(..consumed);
                            match frame.command {
                                CMD_LEGACY_SAFETY_ACK => {
                                    if frame.sequence == 42 && frame.payload == expected_ack {
                                        challenge_acked_srv.store(true, Ordering::Release);
                                    }
                                }
                                CMD_SET_VOLUME => {
                                    // Mirror OH2P: reject/close if 0x0029 challenge was not answered.
                                    if !challenge_acked_srv.load(Ordering::Acquire) {
                                        let _ = stream.shutdown(Shutdown::Both);
                                        return;
                                    }
                                    let vol = u32::from_be_bytes(frame.payload[..4].try_into().unwrap());
                                    applied_volume_srv.store(vol, Ordering::Release);
                                    // Mirror OH2P 5-byte SetVolumeAck (status=0 + u32 BE volume).
                                    let mut ack_payload = vec![0u8];
                                    ack_payload.extend_from_slice(&vol.to_be_bytes());
                                    let ack = CommandFrame::encode(
                                        CMD_SET_VOLUME_ACK,
                                        frame.sequence,
                                        &ack_payload,
                                    )
                                    .unwrap();
                                    let _ = stream.write_all(&ack);
                                }
                                CMD_CLOSE_DEVICE => return,
                                _ => {}
                            }
                        }
                    }
                }
            }
        });

        let mut client = MiPlayControlClient::connect(Ipv4Addr::LOCALHOST, port).unwrap();
        client.set_volume(0).unwrap();
        thread::sleep(Duration::from_millis(80));
        assert!(challenge_acked.load(Ordering::Acquire));
        assert_eq!(applied_volume.load(Ordering::Acquire), 0);
        assert_eq!(client.last_volume(), Some(0));
        client.close();
        server.join().unwrap();
    }

    #[test]
    fn initial_legacy_challenge_reads_split_frame_without_desync() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let challenge_acked = Arc::new(AtomicBool::new(false));
        let challenge_acked_srv = Arc::clone(&challenge_acked);

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let nonce = b"abcdef0123456789";
            let expected_ack = compute_legacy_challenge_response(nonce);
            let challenge = CommandFrame::encode(CMD_LEGACY_SAFETY_CHALLENGE, 7, nonce).unwrap();

            // Send the first byte before the 150 ms initial wait expires, then delay the
            // rest past 150 ms so a single-deadline frame read would truncate and desync.
            thread::sleep(Duration::from_millis(60));
            stream.write_all(&challenge[..1]).unwrap();
            stream.flush().unwrap();
            thread::sleep(Duration::from_millis(150));
            stream.write_all(&challenge[1..]).unwrap();
            stream.flush().unwrap();

            let mut rx = Vec::new();
            let mut tmp = [0u8; 512];
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        rx.extend_from_slice(&tmp[..n]);
                        while let Some((frame, consumed)) = CommandFrame::try_decode(&rx) {
                            rx.drain(..consumed);
                            match frame.command {
                                CMD_LEGACY_SAFETY_ACK => {
                                    if frame.sequence == 7 && frame.payload == expected_ack {
                                        challenge_acked_srv.store(true, Ordering::Release);
                                    }
                                }
                                CMD_SET_VOLUME => {
                                    let vol =
                                        u32::from_be_bytes(frame.payload[..4].try_into().unwrap());
                                    let mut ack_payload = vec![0u8];
                                    ack_payload.extend_from_slice(&vol.to_be_bytes());
                                    let ack = CommandFrame::encode(
                                        CMD_SET_VOLUME_ACK,
                                        frame.sequence,
                                        &ack_payload,
                                    )
                                    .unwrap();
                                    let _ = stream.write_all(&ack);
                                }
                                CMD_CLOSE_DEVICE => return,
                                _ => {}
                            }
                        }
                    }
                }
            }
        });

        let mut client = MiPlayControlClient::connect(Ipv4Addr::LOCALHOST, port).unwrap();
        assert!(challenge_acked.load(Ordering::Acquire));
        client.set_volume(25).unwrap();
        thread::sleep(Duration::from_millis(80));
        assert_eq!(client.last_volume(), Some(25));
        client.close();
        server.join().unwrap();
    }

    #[test]
    fn set_volume_ack_ignores_nonzero_status_byte() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let port = listener.local_addr().unwrap().port();
        let server_done = Arc::new(AtomicBool::new(false));
        let server_done_srv = Arc::clone(&server_done);

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
            let mut rx = Vec::new();
            let mut tmp = [0u8; 512];
            loop {
                match stream.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        rx.extend_from_slice(&tmp[..n]);
                        while let Some((frame, consumed)) = CommandFrame::try_decode(&rx) {
                            rx.drain(..consumed);
                            match frame.command {
                                CMD_SET_VOLUME => {
                                    // First emit a 5-byte ACK with non-zero error status carrying 50.
                                    let err_ack = CommandFrame::encode(
                                        CMD_SET_VOLUME_ACK,
                                        frame.sequence,
                                        &[1u8, 0, 0, 0, 50],
                                    )
                                    .unwrap();
                                    let _ = stream.write_all(&err_ack);
                                    server_done_srv.store(true, Ordering::Release);
                                }
                                CMD_CLOSE_DEVICE => return,
                                _ => {}
                            }
                        }
                    }
                }
            }
        });

        let mut client = MiPlayControlClient::connect(Ipv4Addr::LOCALHOST, port).unwrap();
        client.set_volume(20).unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while !server_done.load(Ordering::Acquire) && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        thread::sleep(Duration::from_millis(60));
        assert_eq!(client.last_volume(), Some(20));
        client.close();
        server.join().unwrap();
    }
}

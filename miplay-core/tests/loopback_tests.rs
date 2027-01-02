use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddrV4, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use miplay_core::audio_formats::{AudioCodecPreference, AudioEncodeType, AudioFormats};
use miplay_core::clock_sync::{ClockSync, TimerSample};
use miplay_core::history::{AudioHistoryBuffer, HistoryPacket, DEFAULT_RETENTION_WINDOW_US};
use miplay_core::mpeg_ts::{LPCM_STREAM_TYPE, PRIVATE_STREAM_1_ID};
use miplay_core::rtsp::RtspMessage;
use miplay_core::session::{EngineState, MiPlayStreamEngine};

fn read_next_rtsp(stream: &mut TcpStream, buf: &mut Vec<u8>) -> RtspMessage {
    let mut tmp = [0u8; 2048];
    loop {
        if let Some((msg, consumed)) = RtspMessage::try_decode(buf) {
            buf.drain(..consumed);
            return msg;
        }
        let n = stream.read(&mut tmp).expect("read failed");
        assert!(n > 0, "unexpected EOF waiting for RTSP");
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn read_exact_interleaved_rtp(stream: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
    let mut tmp = [0u8; 4096];
    loop {
        if buf.len() >= 4 && buf[0] == 0x24 {
            let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
            if buf.len() >= 4 + len {
                let rtp = buf[4..4 + len].to_vec();
                buf.drain(..4 + len);
                return rtp;
            }
        }
        let n = stream.read(&mut tmp).expect("read RTP failed");
        assert!(n > 0, "unexpected EOF waiting for RTP");
        buf.extend_from_slice(&tmp[..n]);
    }
}

fn run_virtual_receiver_handshake(port: u16, m3_body: &str) -> (TcpStream, Vec<u8>, String) {
    run_virtual_receiver_handshake_with_version(port, "2.0", m3_body)
}

fn run_virtual_receiver_handshake_with_version(
    port: u16,
    lib_version: &str,
    m3_body: &str,
) -> (TcpStream, Vec<u8>, String) {
    let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut buf = Vec::new();

    // 1. Receive source OPTIONS CSeq 1, reply 200 OK and send receiver OPTIONS CSeq 1
    let src_opt = read_next_rtsp(&mut sock, &mut buf);
    assert_eq!(src_opt.start_line, "OPTIONS * RTSP/1.0");
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
    let rx_opt = format!(
        "OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: {}\r\n\r\n",
        lib_version
    );
    sock.write_all(rx_opt.as_bytes()).unwrap();

    // 2. Receive OPTIONS response and GET_PARAMETER CSeq 2
    let _rx_opt_ok = read_next_rtsp(&mut sock, &mut buf);
    let m3_req = read_next_rtsp(&mut sock, &mut buf);
    assert!(m3_req.start_line.starts_with("GET_PARAMETER "));
    let m3_resp = format!(
        "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
        m3_body.len(),
        m3_body
    );
    sock.write_all(m3_resp.as_bytes()).unwrap();

    // 3. Receive SET_PARAMETER CSeq 3 (selected codec!)
    let m4_req = read_next_rtsp(&mut sock, &mut buf);
    let selected_body = String::from_utf8(m4_req.body.clone()).unwrap();
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();

    // 4. Receive SETUP trigger CSeq 4
    let trig = read_next_rtsp(&mut sock, &mut buf);
    assert!(String::from_utf8_lossy(&trig.body).contains("wfd_trigger_method: SETUP"));
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();

    // 5. Send SETUP CSeq 2
    sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
    let setup_ok = read_next_rtsp(&mut sock, &mut buf);
    assert_eq!(setup_ok.start_line, "RTSP/1.0 200 OK");
    let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();

    // 6. Send PLAY CSeq 3
    let play = format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session);
    sock.write_all(play.as_bytes()).unwrap();
    let play_ok = read_next_rtsp(&mut sock, &mut buf);
    assert_eq!(play_ok.start_line, "RTSP/1.0 200 OK");

    // 7. Receive TIME_OFFSET CSeq 5 and ack
    let to_req = read_next_rtsp(&mut sock, &mut buf);
    assert!(to_req.start_line.starts_with("TIME_OFFSET "));
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

    (sock, buf, selected_body)
}

fn wait_until_streaming(engine: &MiPlayStreamEngine) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if engine.stats().state == EngineState::Streaming as u32 {
            return;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("engine did not reach Streaming state");
}

#[test]
fn loopback_legacy_lx06_aac_streams_valid_rtp_mpeg_ts() {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::AacOnly,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();

    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, selected) = run_virtual_receiver_handshake(port, m3);
        assert!(selected.contains("wfd_audio_codecs: AAC 00000001 00"));
        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        assert_eq!(rtp[1] & 0x7F, 33); // MP2T
        assert_ne!(rtp[1] & 0x80, 0);  // final-fragment marker bit
        // TS starts at rtp[12], packet 0 = PAT, packet 1 = PMT (stream_type 0x0F)
        let pmt = &rtp[12 + 188..12 + 376];
        assert_eq!(pmt[5 + 12], 0x0F);
    });

    wait_until_streaming(&engine);
    let mut adts = [0u8; 16];
    adts[0] = 0xFF;
    adts[1] = 0xF1;
    engine.push_adts(&adts, 0).unwrap();
    rx.join().unwrap();
    let st = engine.stats();
    assert_eq!(st.negotiated_encode_type, AudioEncodeType::Aac as u32);
    assert_eq!(st.access_units, 1);
    assert!(st.wire_bytes > 0);
    engine.stop();
}

#[test]
fn loopback_hyperos_v2_lpcm_streams_0x83_descriptor_and_0xbd_pes() {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();

    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, selected) = run_virtual_receiver_handshake(port, m3);
        assert!(selected.contains("wfd_audio_codecs_v2: 0 1"));
        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        let pmt = &rtp[12 + 188..12 + 376];
        assert_eq!(pmt[5 + 12], LPCM_STREAM_TYPE);
        assert_eq!(&pmt[5 + 17..5 + 21], &[0x83, 0x02, 0x46, 0x2F]);

        let audio_pkt = &rtp[12 + 3 * 188..12 + 4 * 188];
        let adapt = audio_pkt[4] as usize;
        let pes_start = 5 + adapt;
        assert_eq!(audio_pkt[pes_start + 3], PRIVATE_STREAM_1_ID);
        // Official HyperOS 2.0 `0xFF` V2 LPCM header (MirrorIO::addPcmHead):
        // [0xFF, 0x03, len=14, ch=2, bits=16, rate=48000, samples=4, len=16, pcm_len=16, pts_us=0]
        let v2_hdr = &audio_pkt[pes_start + 16..pes_start + 48];
        assert_eq!(&v2_hdr[0..2], &[0xFF, 0x03]);
        assert_eq!(&v2_hdr[2..6], &14u32.to_be_bytes());
        assert_eq!(v2_hdr[6], 2);
        assert_eq!(v2_hdr[7], 16);
        assert_eq!(&v2_hdr[8..12], &48_000u32.to_be_bytes());
        assert_eq!(&v2_hdr[12..16], &4u32.to_be_bytes());
        assert_eq!(&v2_hdr[16..20], &16u32.to_be_bytes());
        assert_eq!(&v2_hdr[20..24], &16u32.to_be_bytes());
        let first_pts_us = u64::from_be_bytes(v2_hdr[24..32].try_into().unwrap());
        assert_eq!(first_pts_us, 0, "expected 0-based pts_us");
        // Raw little-endian PCM16 samples (no byte swap in V2 LPCM)
        assert_eq!(&audio_pkt[pes_start + 48..pes_start + 50], &[0x34, 0x12]);

        // Read frames 1..15 and verify AU 13 (which carries PAT/PMT/PCR) uses 0xFF 0x02 (data only)
        // and monotonic pts_us advances by exact frame duration (20_000 us per frame).
        let mut au13_verified = false;
        let mut prev_pts_us = first_pts_us;
        let mut seen_au = 0usize;
        while seen_au < 14 {
            let next_rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
            let ts = &next_rtp[12..];
            let mut off = 0usize;
            while off + 188 <= ts.len() {
                let pkt = &ts[off..off + 188];
                off += 188;
                let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                let pusi = (pkt[1] & 0x40) != 0;
                if pid == 0x1100 && pusi {
                    seen_au += 1;
                    let afc = (pkt[3] >> 4) & 0x03;
                    let pes_off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                    assert_eq!(pkt[pes_off + 3], PRIVATE_STREAM_1_ID);
                    let hdr = &pkt[pes_off + 16..pes_off + 34];
                    assert_eq!(&hdr[0..2], &[0xFF, 0x02], "AU {} must use data-only 0xFF 0x02", seen_au);
                    assert_eq!(&hdr[2..6], &16u32.to_be_bytes());
                    assert_eq!(&hdr[6..10], &16u32.to_be_bytes());
                    let cur_pts_us = u64::from_be_bytes(hdr[10..18].try_into().unwrap());
                    assert_eq!(cur_pts_us, prev_pts_us + 20_000, "AU {} pts_us mismatch", seen_au);
                    prev_pts_us = cur_pts_us;
                    if seen_au == 13 {
                        au13_verified = true;
                    }
                }
            }
        }
        assert!(au13_verified, "expected to verify AU 13");
    });

    wait_until_streaming(&engine);
    let neg_summary = engine.last_negotiation();
    assert!(neg_summary.contains("ver=[2.0]"), "unexpected summary: {}", neg_summary);
    assert!(neg_summary.contains("m3=["), "unexpected summary: {}", neg_summary);
    assert!(
        neg_summary.contains("m4=[wfd_audio_codecs_v2: 0 1]"),
        "unexpected summary: {}",
        neg_summary
    );
    let mut pcm = [0u8; 16];
    pcm[0] = 0x34;
    pcm[1] = 0x12;
    for i in 0..15u64 {
        engine.push_pcm16(&pcm, 48_000, i * 20_000).unwrap();
    }
    rx.join().unwrap();
    let st = engine.stats();
    assert_eq!(st.negotiated_encode_type, AudioEncodeType::Lpcm as u32);
    assert_eq!(st.negotiated_use_v2, 1);
    assert_eq!(st.history_count, 15);
    engine.stop();
}

#[test]
fn clock_sync_and_history_buffer_behave_like_hyperos_2() {
    let mut sync = ClockSync::new(16, 2);
    for sec in 0..6 {
        let t1 = sec * 1_000_000i64;
        let offset = 2_000i64 + sec * 50i64;
        sync.add_sample(TimerSample { t1_send_us: t1, t2_server_recv_us: t1 + offset + 5000, t3_server_send_us: t1 + offset + 5100, t4_client_recv_us: t1 + 10200 });
        sync.add_sample(TimerSample { t1_send_us: t1, t2_server_recv_us: t1 + offset + 100, t3_server_send_us: t1 + offset + 150, t4_client_recv_us: t1 + 250 });
    }
    assert!((sync.drift_ppm() - 50.0).abs() < 5.0);

    let mut history = AudioHistoryBuffer::default();
    for i in 0..60u64 {
        history.append(HistoryPacket { bytes: vec![i as u8], pts_us: i * 25_000, is_lpcm: true });
    }
    let snap = history.snapshot_for_late_joiner(None);
    assert!(snap.last().unwrap().pts_us - snap.first().unwrap().pts_us < DEFAULT_RETENTION_WINDOW_US);

    let src = AudioFormats::default_source();
    let (lx06, v2) = AudioFormats::parse_from_m3_body("wfd_audio_codecs: AAC 00000001 00\r\n").unwrap();
    assert!(!v2);
    let chosen = src.pick_best_format(&lx06, AudioCodecPreference::AutoPreferLowLatency, v2);
    assert_eq!(chosen.encode_type, AudioEncodeType::Aac);
}

#[test]
fn loopback_full_control_channel_rtsp_and_v2_lpcm_media() {
    use miplay_core::control::{
        CommandFrame, CMD_CLOSE_DEVICE, CMD_OPEN_DEVICE, CMD_PAUSE, CMD_RESUME,
        CMD_SET_MEDIA_INFO, CMD_SET_PLAY_SOURCE, CMD_SET_VOLUME, CMD_NATIVE_SOURCE_VERSION,
    };
    use std::net::TcpListener;

    let ctrl_listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
    let ctrl_port = ctrl_listener.local_addr().unwrap().port();

    let rx = thread::spawn(move || {
        let (mut ctrl_sock, _) = ctrl_listener.accept().unwrap();
        ctrl_sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut cbuf = Vec::new();
        let mut tmp = [0u8; 1024];
        let mut cmds = Vec::new();
        let mut rtsp_port = 0u16;

        while cmds.len() < 4 {
            let n = ctrl_sock.read(&mut tmp).unwrap();
            assert!(n > 0);
            cbuf.extend_from_slice(&tmp[..n]);
            while let Some((frame, consumed)) = CommandFrame::try_decode(&cbuf) {
                cbuf.drain(..consumed);
                if frame.command == CMD_OPEN_DEVICE {
                    let s = String::from_utf8_lossy(&frame.payload);
                    let port_str = s.split(':').nth(2).unwrap().split('?').next().unwrap();
                    rtsp_port = port_str.parse::<u16>().unwrap();
                }
                let ack = CommandFrame::encode(frame.command + 1, frame.sequence, &[]).unwrap();
                ctrl_sock.write_all(&ack).unwrap();
                cmds.push(frame.command);
            }
        }
        assert_eq!(cmds, vec![CMD_NATIVE_SOURCE_VERSION, CMD_SET_PLAY_SOURCE, CMD_SET_MEDIA_INFO, CMD_OPEN_DEVICE]);

        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut rtsp_sock, mut rbuf, selected) = run_virtual_receiver_handshake(rtsp_port, m3);
        assert!(selected.contains("wfd_audio_codecs_v2: 0 1"));

        let rtp = read_exact_interleaved_rtp(&mut rtsp_sock, &mut rbuf);
        assert_eq!(rtp[12 + 188 + 5 + 12], LPCM_STREAM_TYPE);

        // Read Pause, Resume (sent twice 30ms apart for LX06 firmware), SetVolume, CloseDevice
        let mut late_cmds = Vec::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while late_cmds.len() < 5 && Instant::now() < deadline {
            if let Ok(n) = ctrl_sock.read(&mut tmp) {
                if n == 0 { break; }
                cbuf.extend_from_slice(&tmp[..n]);
                while let Some((frame, consumed)) = CommandFrame::try_decode(&cbuf) {
                    cbuf.drain(..consumed);
                    late_cmds.push(frame.command);
                }
            }
        }
        assert_eq!(late_cmds, vec![CMD_PAUSE, CMD_RESUME, CMD_RESUME, CMD_SET_VOLUME, CMD_CLOSE_DEVICE]);
    });

    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.start(0).unwrap();
    engine.connect_control(Ipv4Addr::LOCALHOST, ctrl_port).unwrap();
    wait_until_streaming(&engine);
    engine.push_pcm16(&[0x34, 0x12, 0x00, 0x00, 0x78, 0x56, 0x00, 0x00], 48_000, 0).unwrap();
    engine.pause().unwrap();
    assert!(engine.is_paused());
    engine.resume().unwrap();
    assert!(!engine.is_paused());
    engine.set_volume(65).unwrap();
    assert_eq!(engine.last_volume(), Some(65));
    engine.stop();
    rx.join().unwrap();
}

#[test]
fn discovery_helpers_and_set_media_info_payload_match_spec() {
    use miplay_core::control::encode_set_media_info_payload;
    use miplay_core::discovery::{build_mdns_ptr_query, build_ssdp_msearch, parse_ssdp_location};

    let msearch = String::from_utf8(build_ssdp_msearch("urn:schemas-upnp-org:device:MediaRenderer:1", 2)).unwrap();
    assert!(msearch.starts_with("M-SEARCH * HTTP/1.1\r\n"));
    assert!(msearch.contains("ST: urn:schemas-upnp-org:device:MediaRenderer:1\r\n"));

    let (loc, usn) = parse_ssdp_location(
        "HTTP/1.1 200 OK\r\nLocation: http://192.168.10.10:49152/desc.xml\r\nUSN: uuid:abc::upnp:rootdevice\r\n\r\n",
    )
    .unwrap();
    assert_eq!(loc, "http://192.168.10.10:49152/desc.xml");
    assert_eq!(usn.as_deref(), Some("uuid:abc::upnp:rootdevice"));

    let mdns = build_mdns_ptr_query("_miplay._tcp.local").unwrap();
    assert_eq!(&mdns[4..6], &[0x00, 0x01]); // QDCOUNT = 1
    assert_eq!(&mdns[mdns.len() - 4..], &[0x00, 0x0C, 0x00, 0x01]); // QTYPE=PTR, QCLASS=IN

    let info = String::from_utf8(encode_set_media_info_payload("Windows", "", "System Audio", 0, "Speakers", 24)).unwrap();
    assert!(info.contains("\"mArtist\":\"Windows\""));
    assert!(info.contains("\"mTitle\":\"System Audio\""));
    assert!(info.contains("\"mSourceName\":\"Speakers\""));
    assert!(info.contains("\"volume\":24"));
    assert!(info.contains("\"mDeviceState\":2"));
}

#[test]
fn live_group_session_broadcasts_one_aac_input_and_isolates_probes() {
    use miplay_core::{group_session::MiPlayGroupSession, mpeg_ts::AAC_SILENCE_48K_STEREO as AU};
    let connect = || {
        let mut engine = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST, false, AudioCodecPreference::AacOnly, 0,
        );
        engine.start(0).unwrap();
        let (socket, buffer, _) = run_virtual_receiver_handshake(
            engine.control_port(),
            "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n",
        );
        wait_until_streaming(&engine);
        (engine, socket, buffer)
    };
    let (first, mut a, mut abuf) = connect();
    let (second, mut b, mut bbuf) = connect();
    let mut hub = MiPlayGroupSession::default();
    hub.attach_live(1, 0, &first, 64_000).unwrap();
    hub.attach_live(2, 0, &second, 64_000).unwrap();
    assert!(hub.attach_live(2, 0, &second, 0).is_err());
    assert_eq!(hub.broadcast_live(1, &AU, 64_000, 1024, false), Ok(2));
    assert_eq!(hub.broadcast_live(2, &AU, 64_000, 1024, false), Ok(0));
    let a1 = read_exact_interleaved_rtp(&mut a, &mut abuf);
    let b1 = read_exact_interleaved_rtp(&mut b, &mut bbuf);
    assert_eq!(&a1[4..8], &b1[4..8]);
    assert_eq!(hub.broadcast_live(2, &AU, 85_333, 1024, true), Ok(1));
    assert_eq!(hub.broadcast_live(1, &AU, 85_333, 1024, false), Ok(1));
    read_exact_interleaved_rtp(&mut a, &mut abuf);
    read_exact_interleaved_rtp(&mut b, &mut bbuf);
    assert!(hub.detach_live(1));
    assert_eq!(hub.broadcast_live(2, &AU, 106_666, 1024, false), Ok(1));
    read_exact_interleaved_rtp(&mut b, &mut bbuf);
    hub.stop_all();
    assert_eq!(hub.member_count(), 0);
    assert_eq!(first.stats().access_units, 2);
    assert_eq!(second.stats().access_units, 3);
    // Detaching a sender must not terminate the host's session.
    second.push_adts(&AU, 128_000).unwrap();
    read_exact_interleaved_rtp(&mut b, &mut bbuf);
}

#[test]
fn group_session_broadcasts_and_replays_history_to_late_joiner() {
    use miplay_core::group_session::MiPlayGroupSession;

    let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

    let mut e1 = MiPlayStreamEngine::new(Ipv4Addr::LOCALHOST, true, AudioCodecPreference::AutoPreferLowLatency, 0);
    e1.start(0).unwrap();
    let p1 = e1.control_port();
    let rx1 = thread::spawn(move || {
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(p1, m3);
        let rtp1 = read_exact_interleaved_rtp(&mut sock, &mut buf);
        let rtp2 = read_exact_interleaved_rtp(&mut sock, &mut buf);
        assert_eq!(rtp1[1] & 0x7F, 33);
        assert_ne!(rtp1[1] & 0x80, 0);
        assert_eq!(rtp2[1] & 0x7F, 33);
        assert_ne!(rtp2[1] & 0x80, 0);
    });
    wait_until_streaming(&e1);

    let mut hub = MiPlayGroupSession::new(250_000);
    hub.add_member(1, e1);
    let pcm = [0x34u8, 0x12, 0x00, 0x00, 0x78, 0x56, 0x00, 0x00];
    assert_eq!(hub.broadcast_pcm16(&pcm, 48_000, 0), 1);

    // Late joiner connects after packet 0 was already broadcast
    let mut e2 = MiPlayStreamEngine::new(Ipv4Addr::LOCALHOST, true, AudioCodecPreference::AutoPreferLowLatency, 0);
    e2.start(0).unwrap();
    let p2 = e2.control_port();
    let rx2 = thread::spawn(move || {
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(p2, m3);
        // Should receive replayed packet 0 AND live packet 1
        let rtp_replay = read_exact_interleaved_rtp(&mut sock, &mut buf);
        let rtp_live = read_exact_interleaved_rtp(&mut sock, &mut buf);
        assert_eq!(rtp_replay[1] & 0x7F, 33);
        assert_ne!(rtp_replay[1] & 0x80, 0);
        assert_eq!(rtp_live[1] & 0x7F, 33);
        assert_ne!(rtp_live[1] & 0x80, 0);
    });
    wait_until_streaming(&e2);
    hub.add_member(2, e2);
    assert_eq!(hub.broadcast_pcm16(&pcm, 48_000, 20_000), 2);

    rx1.join().unwrap();
    rx2.join().unwrap();
    hub.stop_all();
}

#[test]
fn dlna_http_server_serves_head_and_live_wav_stream() {
    use miplay_core::dlna_http::DlnaHttpStreamServer;

    let mut server = DlnaHttpStreamServer::new(Ipv4Addr::LOCALHOST, 48_000, 2, 16);
    let port = server.start(0).unwrap();

    // HEAD check
    let mut head_sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
    head_sock.write_all(b"HEAD /stream.wav HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").unwrap();
    let mut head_resp = String::new();
    head_sock.read_to_string(&mut head_resp).unwrap();
    assert!(head_resp.starts_with("HTTP/1.1 200 OK\r\n"));
    assert!(head_resp.contains("Content-Type: audio/wav"));

    // GET live stream
    let mut get_sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
    get_sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    get_sock.write_all(b"GET /stream.wav HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n").unwrap();

    let payload = [0x11u8, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88];
    let mut data = Vec::new();
    let mut tmp = [0u8; 1024];
    server.push_pcm(&payload).unwrap();
    while !data.windows(payload.len()).any(|w| w == payload) {
        let n = get_sock.read(&mut tmp).unwrap();
        assert!(n > 0);
        data.extend_from_slice(&tmp[..n]);
    }
    let header_end = data.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    assert_eq!(&data[header_end..header_end + 4], b"RIFF");
    assert_eq!(&data[header_end + 8..header_end + 12], b"WAVE");
    assert!(server.stats().frames_sent >= 1);
    server.stop();
}

#[test]
fn safety_aes128_fips_vector_and_chained_v1_roundtrip() {
    use miplay_core::safety::{aes128_decrypt_block, aes128_encrypt_block, derive_type1_key, SafetyDataSessionCipher};

    // FIPS 197 Appendix B test vector
    let key: [u8; 16] = [
        0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
        0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
    ];
    let pt: [u8; 16] = [
        0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
        0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff,
    ];
    let expected_ct: [u8; 16] = [
        0x69, 0xc4, 0xe0, 0xd8, 0x6a, 0x7b, 0x04, 0x30,
        0xd8, 0xcd, 0xb7, 0x80, 0x70, 0xb4, 0xc5, 0x5a,
    ];
    let ct = aes128_encrypt_block(&key, &pt);
    assert_eq!(ct, expected_ct);
    assert_eq!(aes128_decrypt_block(&key, &ct), pt);

    // Derive type-1 key and run chained v1 encrypt/decrypt
    let derived = derive_type1_key("192.168.10.58", 8899, "192.168.10.99", 7236);
    assert_eq!(derived.len(), 32);
    let iv: [u8; 16] = derived.as_bytes()[..16].try_into().unwrap();
    let mut enc = SafetyDataSessionCipher::new(key, iv, iv);
    let mut dec = SafetyDataSessionCipher::new(key, iv, iv);

    for plain in [b"".as_slice(), b"hello world 123", b"0123456789abcdef"] {
        let c = enc.encrypt_v1(plain);
        // Tamper test must fail without advancing decrypt IV
        let mut bad = c.clone();
        *bad.last_mut().unwrap() ^= 0x01;
        assert!(dec.decrypt_v1(&bad).is_err());
        assert_eq!(dec.decrypt_v1(&c).unwrap(), plain);
    }
}

#[test]
fn wfd_timer_40byte_le_tablet_and_legacy_plus_live_udp_loopback() {
    use miplay_core::clock_sync::{
        TimerResponseLayout, WfdMediaClock, WfdTimerPacket, WFD_TIMER_PACKET_LEN,
    };
    use std::net::UdpSocket;

    // Tablet layout: send at +16, recv at +24 (LE)
    let mut req = [0u8; WFD_TIMER_PACKET_LEN];
    req[0..8].copy_from_slice(&111u64.to_le_bytes());
    req[8..16].copy_from_slice(&222u64.to_le_bytes());
    req[32..36].copy_from_slice(&7u32.to_le_bytes());
    req[36..40].copy_from_slice(&9u32.to_le_bytes());

    let tablet_resp = WfdTimerPacket::create_tablet_response(&req, 333, 444).unwrap();
    let decoded_tablet = WfdTimerPacket::decode(&tablet_resp).unwrap();
    assert_eq!(decoded_tablet.remote_ts0, 111);
    assert_eq!(decoded_tablet.remote_ts1, 222);
    assert_eq!(decoded_tablet.source_slot0, 444); // send at +16
    assert_eq!(decoded_tablet.source_slot1, 333); // recv at +24
    assert_eq!(decoded_tablet.sequence, 7);
    assert_eq!(decoded_tablet.reserved, 9);

    // Short probe accepted by tablet layout, zero-filled remainder
    let short_resp = WfdTimerPacket::create_tablet_response(&req[..8], 555, 666).unwrap();
    let decoded_short = WfdTimerPacket::decode(&short_resp).unwrap();
    assert_eq!(decoded_short.remote_ts0, 111);
    assert_eq!(decoded_short.remote_ts1, 0);
    assert_eq!(decoded_short.source_slot0, 666);
    assert_eq!(decoded_short.source_slot1, 555);

    // Legacy layout: recv at +16, send at +24 (LE)
    let legacy_resp = WfdTimerPacket::create_legacy_response(&req, 333, 444).unwrap();
    let decoded_legacy = WfdTimerPacket::decode(&legacy_resp).unwrap();
    assert_eq!(decoded_legacy.source_slot0, 333);
    assert_eq!(decoded_legacy.source_slot1, 444);
    assert!(WfdTimerPacket::create_legacy_response(&req[..8], 333, 444).is_err());

    // MediaClock 27 MHz math
    assert_eq!(WfdMediaClock::create_tablet_time_offset_us(2_000_000, 500_000, 1_000_000), Some(2_500_000));
    assert_eq!(WfdMediaClock::create_initial_pcr_90khz(2_500_000, 1_000_000), Some(135_000));
    let (base, ext) = WfdMediaClock::create_tablet_pcr_27mhz(1_000_001);
    assert_eq!(base, 90_000);
    assert_eq!(ext, 27);

    // Live UDP loopback against MiPlayStreamEngine timer_port
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.set_timer_layout(TimerResponseLayout::Tablet);
    engine.start(0).unwrap();
    let udp = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
    udp.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    udp.send_to(&req, SocketAddrV4::new(Ipv4Addr::LOCALHOST, engine.timer_port())).unwrap();
    let mut resp_buf = [0u8; 64];
    let (n, _) = udp.recv_from(&mut resp_buf).unwrap();
    assert_eq!(n, WFD_TIMER_PACKET_LEN);
    let live_pkt = WfdTimerPacket::decode(&resp_buf[..n]).unwrap();
    assert_eq!(live_pkt.remote_ts0, 111);
    assert_eq!(live_pkt.remote_ts1, 222);
    assert!(live_pkt.source_slot0 >= live_pkt.source_slot1); // send >= recv in tablet layout
    assert_eq!(live_pkt.sequence, 7);
    engine.stop();
}

#[test]
fn rtsp_date_header_and_runtime_time_offset_over_loopback() {
    use miplay_core::rtsp::format_utc_date_from_unix_secs;

    assert_eq!(format_utc_date_from_unix_secs(0), "Thu, 01 Jan 1970 00:00:00 +0000");
    assert_eq!(format_utc_date_from_unix_secs(1_700_000_000), "Tue, 14 Nov 2023 22:13:20 +0000");

    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();

    let rx = thread::spawn(move || {
        let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut buf = Vec::new();

        let src_opt = read_next_rtsp(&mut sock, &mut buf);
        let date = src_opt.get_header("Date").expect("missing RFC 1123 Date header");
        assert!(date.ends_with(" +0000"));
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
        sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        let _ = read_next_rtsp(&mut sock, &mut buf);
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        sock.write_all(
            format!(
                "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
                m3.len(),
                m3
            )
            .as_bytes(),
        )
        .unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
        sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
        let setup_ok = read_next_rtsp(&mut sock, &mut buf);
        let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
        sock.write_all(format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session).as_bytes()).unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        let _ = read_next_rtsp(&mut sock, &mut buf);
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

        // Wait for runtime TIME_OFFSET CSeq 6
        let rt_to = read_next_rtsp(&mut sock, &mut buf);
        assert!(rt_to.start_line.starts_with("TIME_OFFSET "));
        assert_eq!(rt_to.cseq(), Some(6));
        assert_eq!(rt_to.get_header("TimeOffset"), Some("750000"));
        assert!(rt_to.get_header("Date").unwrap().ends_with(" +0000"));
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 6\r\n\r\n").unwrap();
    });

    wait_until_streaming(&engine);
    engine.update_time_offset_us(750_000).unwrap();
    rx.join().unwrap();
    engine.stop();
}

#[test]
fn safety_sha1_sha256_hmac_envelope_info_auth_and_audio_cipher() {
    use miplay_core::safety::{
        hmac_md5, hmac_sha1, hmac_sha256, sha1_digest, sha256_digest, to_lower_hex,
        AudioAccessUnitCipher, SafetyAuthAck, SafetyAuthChallenge, SafetyCommandFrame,
        SafetyEnvelope, SafetyHashAlgorithm, SafetyInfoAck, SafetyInfoOffer, SAFETY_VALUE_TYPE,
    };

    // FIPS 180-4 vectors for "abc"
    assert_eq!(
        to_lower_hex(&sha1_digest(b"abc")),
        "a9993e364706816aba3e25717850c26c9cd0d89d"
    );
    assert_eq!(
        to_lower_hex(&sha256_digest(b"abc")),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );

    // RFC 2104 / RFC 4231 test case 2 (key="Jefe", data="what do ya want for nothing?")
    assert_eq!(
        to_lower_hex(&hmac_md5(b"Jefe", b"what do ya want for nothing?")),
        "750c783e6ab0b503eaa86e310a5db738"
    );
    assert_eq!(
        to_lower_hex(&hmac_sha1(b"Jefe", b"what do ya want for nothing?")),
        "effcdf6ae5eb2fa2d27416d5f184df9c259a7c79"
    );
    assert_eq!(
        to_lower_hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
        "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
    );

    // SafetyEnvelope + SafetyInfoOffer + SafetyCommandFrame roundtrip
    let offer = SafetyInfoOffer::NATIVE_18_0_0_3;
    let offer_json = offer.encode_json();
    assert_eq!(SafetyInfoOffer::try_decode_json(&offer_json), Some(offer));
    let env = SafetyEnvelope::encode(false, SAFETY_VALUE_TYPE, &offer_json).unwrap();
    let (dec_env, consumed) = SafetyEnvelope::try_decode(&env).unwrap();
    assert_eq!(consumed, env.len());
    assert!(!dec_env.is_ack);
    assert_eq!(dec_env.payload, offer_json);

    let cmd_frame = SafetyCommandFrame::encode(0x1400, 3, &offer_json).unwrap();
    let (dec_cmd, cmd_consumed) = SafetyCommandFrame::try_decode(&cmd_frame).unwrap();
    assert_eq!(cmd_consumed, cmd_frame.len());
    assert_eq!(dec_cmd.command, 0x1400);
    assert_eq!(dec_cmd.json_payload, offer_json);

    let ack_info_json = br#"{"result":"0","authKeyType":"1","authAlgorithmType":"4","integrityType":"1","aesKeyType":"1","aesIvType":"2"}"#;
    let ack_info = SafetyInfoAck::try_decode_json(ack_info_json).unwrap();
    assert_eq!(ack_info.result, "0");
    assert_eq!(ack_info.selection.aes_iv_type, Some(2));

    // SafetyAuth challenge/ack/verify
    let ch = SafetyAuthChallenge::create(123_456_789);
    let ch_json = ch.encode_json().unwrap();
    assert_eq!(SafetyAuthChallenge::try_decode_json(&ch_json).unwrap(), ch);
    let auth_ack = SafetyAuthAck::create(&ch.auth_message, "secret_key", SafetyHashAlgorithm::Sha256);
    assert!(auth_ack.verify(&ch.auth_message, "secret_key", SafetyHashAlgorithm::Sha256));
    assert!(!auth_ack.verify(&ch.auth_message, "wrong_key", SafetyHashAlgorithm::Sha256));
    let auth_ack_json = auth_ack.encode_json().unwrap();
    assert_eq!(SafetyAuthAck::try_decode_json(&auth_ack_json).unwrap(), auth_ack);

    // AudioAccessUnitCipher rolling CBC + clear tail
    let key = [0x11u8; 16];
    let iv = [0x22u8; 16];
    let mut enc = AudioAccessUnitCipher::new(key, iv);
    let mut dec = AudioAccessUnitCipher::new(key, iv);
    let sample = b"0123456789abcdefTAIL!";
    let (start_iv, ct) = enc.encrypt(sample);
    assert_eq!(start_iv, iv);
    assert_eq!(&ct[16..], b"TAIL!");
    assert_ne!(&ct[..16], &sample[..16]);
    assert_eq!(dec.decrypt(&ct), sample);
    // Second frame uses rolled IV
    let (start_iv2, ct2) = enc.encrypt(sample);
    assert_eq!(start_iv2, &ct[..16]);
    assert_eq!(dec.decrypt(&ct2), sample);
}

#[test]
fn control_channel_safety_data_encrypted_loopback() {
    use miplay_core::control::{
        CommandFrame, MiPlayControlClient, CMD_PAUSE, CMD_SET_MEDIA_INFO, CMD_SET_VOLUME,
        CMD_SET_VOLUME_ACK,
    };
    use miplay_core::safety::SafetyDataSessionCipher;
    use std::net::TcpListener;

    let key = [0x33u8; 16];
    let enc_iv = [0x44u8; 16];
    let dec_iv = [0x55u8; 16];

    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut peer_cipher = SafetyDataSessionCipher::new(key, dec_iv, enc_iv);
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        let mut received = Vec::new();

        while received.len() < 3 {
            let n = sock.read(&mut tmp).unwrap();
            assert!(n > 0);
            buf.extend_from_slice(&tmp[..n]);
            while let Some((frame, consumed)) = CommandFrame::try_decode(&buf) {
                buf.drain(..consumed);
                let plain = peer_cipher.decrypt_v1(&frame.payload).expect("expected valid SafetyData v1");
                if frame.command == CMD_SET_VOLUME {
                    let enc_ack = peer_cipher.encrypt_v1(&72u32.to_be_bytes());
                    let ack_frame = CommandFrame::encode(CMD_SET_VOLUME_ACK, frame.sequence, &enc_ack).unwrap();
                    sock.write_all(&ack_frame).unwrap();
                }
                received.push((frame.command, plain));
            }
        }
        received
    });

    let mut client = MiPlayControlClient::connect(Ipv4Addr::LOCALHOST, port).unwrap();
    client.enable_safety_cipher(key, enc_iv, dec_iv).unwrap();
    client.pause().unwrap();
    client.set_volume(72).unwrap();
    client.send_set_media_info("Test Source", 72).unwrap();
    thread::sleep(Duration::from_millis(100));
    assert_eq!(client.last_volume(), Some(72));
    client.close();

    let got = server.join().unwrap();
    assert_eq!(got[0].0, CMD_PAUSE);
    assert!(got[0].1.is_empty());
    assert_eq!(got[1].0, CMD_SET_VOLUME);
    assert_eq!(got[1].1, 72u32.to_be_bytes());
    assert_eq!(got[2].0, CMD_SET_MEDIA_INFO);
    let info = String::from_utf8(got[2].1.clone()).unwrap();
    assert!(info.contains("\"mArtist\":\"MiPlay\""));
    assert!(info.contains("\"mSourceName\":\"Test Source\""));
}

#[test]
fn adts_normalizer_stream_parser_and_mdns_response_parser() {
    use miplay_core::discovery::parse_mdns_response;
    use miplay_core::mpeg_ts::{normalize_adts_frame, AdtsStreamParser, AAC_SILENCE_48K_STEREO};

    // Build an MPEG-4 AAC-LC 48 kHz stereo ADTS frame WITH 2-byte CRC (9-byte header)
    let raw_payload = [0x21u8, 0x10, 0x04, 0x60, 0x8C, 0x1C];
    let total_crc_len = 9 + raw_payload.len();
    let mut crc_frame = vec![
        0xFF,
        0xF0, // MPEG-4 (bit3=0), protection_absent=0 (9-byte header)
        0x4C, // AAC-LC (1), 48 kHz (3)
        0x80 | ((total_crc_len >> 11) as u8),
        ((total_crc_len & 0x7FF) >> 3) as u8,
        (((total_crc_len & 0x07) << 5) as u8) | 0x1F,
        0xFC,
        0xAA,
        0xBB, // CRC bytes stripped on normalize
    ];
    crc_frame.extend_from_slice(&raw_payload);
    let normalized = normalize_adts_frame(&crc_frame).unwrap();
    assert_eq!(normalized, AAC_SILENCE_48K_STEREO);

    // Incremental parser fed byte-by-byte / split chunks
    let mut parser = AdtsStreamParser::new();
    let mut combined = Vec::new();
    combined.extend_from_slice(&crc_frame);
    combined.extend_from_slice(&AAC_SILENCE_48K_STEREO);
    assert!(parser.push(&combined[..5]).unwrap().is_empty());
    let first = parser.push(&combined[5..crc_frame.len() + 3]).unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0], AAC_SILENCE_48K_STEREO);
    let second = parser.push(&combined[crc_frame.len() + 3..]).unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0], AAC_SILENCE_48K_STEREO);
    assert_eq!(parser.pending_len(), 0);

    // Build pointer-compressed mDNS response with PTR + SRV + TXT + A
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&[0x00, 0x00, 0x84, 0x00]); // ID=0, QR=1, AA=1
    pkt.extend_from_slice(&[0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x03]); // AN=1, AR=3

    // Answer: PTR _miplay._tcp.local -> LivingRoom._miplay._tcp.local (uses compression pointer to offset 12)
    let svc_offset = pkt.len(); // 12
    pkt.extend_from_slice(b"\x07_miplay\x04_tcp\x05local\x00");
    pkt.extend_from_slice(&12u16.to_be_bytes()); // PTR
    pkt.extend_from_slice(&1u16.to_be_bytes());  // IN
    pkt.extend_from_slice(&120u32.to_be_bytes());
    let ptr_rdata_len_pos = pkt.len();
    pkt.extend_from_slice(&0u16.to_be_bytes());
    let inst_offset = pkt.len();
    pkt.extend_from_slice(b"\x0ALivingRoom");
    pkt.push(0xC0);
    pkt.push(svc_offset as u8);
    let ptr_len = (pkt.len() - ptr_rdata_len_pos - 2) as u16;
    pkt[ptr_rdata_len_pos..ptr_rdata_len_pos + 2].copy_from_slice(&ptr_len.to_be_bytes());

    // Additional 1: SRV LivingRoom._miplay._tcp.local -> port 8899, host lx06.local
    pkt.push(0xC0);
    pkt.push(inst_offset as u8);
    pkt.extend_from_slice(&33u16.to_be_bytes()); // SRV
    pkt.extend_from_slice(&1u16.to_be_bytes());
    pkt.extend_from_slice(&120u32.to_be_bytes());
    let srv_len_pos = pkt.len();
    pkt.extend_from_slice(&0u16.to_be_bytes());
    pkt.extend_from_slice(&0u16.to_be_bytes()); // prio
    pkt.extend_from_slice(&0u16.to_be_bytes()); // weight
    pkt.extend_from_slice(&8899u16.to_be_bytes()); // port
    let host_offset = pkt.len();
    pkt.extend_from_slice(b"\x04lx06\x05local\x00");
    let srv_len = (pkt.len() - srv_len_pos - 2) as u16;
    pkt[srv_len_pos..srv_len_pos + 2].copy_from_slice(&srv_len.to_be_bytes());

    // Additional 2: TXT LivingRoom._miplay._tcp.local -> model=LX06, ver=2
    pkt.push(0xC0);
    pkt.push(inst_offset as u8);
    pkt.extend_from_slice(&16u16.to_be_bytes()); // TXT
    pkt.extend_from_slice(&1u16.to_be_bytes());
    pkt.extend_from_slice(&120u32.to_be_bytes());
    let txt1 = b"model=LX06";
    let txt2 = b"ver=2";
    let txt_rdata_len = (1 + txt1.len() + 1 + txt2.len()) as u16;
    pkt.extend_from_slice(&txt_rdata_len.to_be_bytes());
    pkt.push(txt1.len() as u8);
    pkt.extend_from_slice(txt1);
    pkt.push(txt2.len() as u8);
    pkt.extend_from_slice(txt2);

    // Additional 3: A lx06.local -> 192.168.10.58
    pkt.push(0xC0);
    pkt.push(host_offset as u8);
    pkt.extend_from_slice(&1u16.to_be_bytes()); // A
    pkt.extend_from_slice(&1u16.to_be_bytes());
    pkt.extend_from_slice(&120u32.to_be_bytes());
    pkt.extend_from_slice(&4u16.to_be_bytes());
    pkt.extend_from_slice(&[192, 168, 10, 58]);

    let recs = parse_mdns_response(&pkt);
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].instance_name, "LivingRoom._miplay._tcp.local");
    assert_eq!(recs[0].service_type, "_miplay._tcp.local");
    assert_eq!(recs[0].host_name, "lx06.local");
    assert_eq!(recs[0].ipv4, Some(Ipv4Addr::new(192, 168, 10, 58)));
    assert_eq!(recs[0].port, 8899);
    assert_eq!(
        recs[0].txt,
        vec![
            ("model".to_string(), "LX06".to_string()),
            ("ver".to_string(), "2".to_string()),
        ]
    );
}

#[test]
fn group_session_mixed_codec_isolation_and_runtime_controls() {
    use miplay_core::mpeg_ts::AAC_SILENCE_48K_STEREO;
    use miplay_core::group_session::MiPlayGroupSession;

    let mut e_lpcm = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    e_lpcm.start(0).unwrap();
    let p_lpcm = e_lpcm.control_port();
    let rx_lpcm = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(p_lpcm, m3);
        let rt_to = read_next_rtsp(&mut sock, &mut buf);
        assert_eq!(rt_to.cseq(), Some(6));
        assert_eq!(rt_to.get_header("TimeOffset"), Some("500000"));
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 6\r\n\r\n").unwrap();
        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        assert_eq!(rtp[12 + 188 + 5 + 12], LPCM_STREAM_TYPE);
    });
    wait_until_streaming(&e_lpcm);

    let mut e_aac = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::AacOnly,
        0,
    );
    e_aac.start(0).unwrap();
    let p_aac = e_aac.control_port();
    let rx_aac = thread::spawn(move || {
        let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(p_aac, m3);
        let rt_to = read_next_rtsp(&mut sock, &mut buf);
        assert_eq!(rt_to.cseq(), Some(6));
        assert_eq!(rt_to.get_header("TimeOffset"), Some("500000"));
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 6\r\n\r\n").unwrap();
        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        assert_eq!(rtp[12 + 188 + 5 + 12], 0x0F);
    });
    wait_until_streaming(&e_aac);

    let mut hub = MiPlayGroupSession::new(250_000);
    hub.add_member(1, e_lpcm);
    hub.add_member(2, e_aac);

    assert_eq!(hub.update_time_offset_all(500_000), 2);
    assert_eq!(hub.broadcast_pcm16(&[0x34, 0x12, 0x00, 0x00], 48_000, 0), 1);
    assert_eq!(hub.broadcast_adts(&AAC_SILENCE_48K_STEREO, 0), 1);
    assert_eq!(hub.member_stats(1).unwrap().negotiated_encode_type, AudioEncodeType::Lpcm as u32);
    assert_eq!(hub.member_stats(2).unwrap().negotiated_encode_type, AudioEncodeType::Aac as u32);

    rx_lpcm.join().unwrap();
    rx_aac.join().unwrap();
    hub.stop_all();
}

#[test]
fn coap_protobuf_messages_responses_and_session_keys() {
    use miplay_core::coap::{
        decode_coap_messages, decode_coap_responses, encode_coap_messages, encode_coap_responses,
        CoapMessage, CoapMessageType, CoapResponse, SessionKeys,
    };

    let msg = CoapMessage {
        msg_type: CoapMessageType::Write,
        target_id: CoapMessage::create_target_id(0x0012, 0x0034),
        value: b"payload".to_vec(),
        ip: 0x0102_0304,
        port: 8899,
        id_hash: vec![0xAA, 0xBB, 0xCC],
    };
    assert_eq!(msg.application_id(), 0x0012);
    assert_eq!(msg.attribute_id(), 0x0034);
    let encoded = encode_coap_messages(&[msg.clone()]).unwrap();
    let decoded = decode_coap_messages(&encoded).unwrap();
    assert_eq!(decoded, vec![msg]);

    let resp = CoapResponse {
        msg_type: CoapMessageType::Notify,
        target_id: CoapMessage::create_target_id(1, 2),
        success: true,
        has_value: true,
        value: b"ok".to_vec(),
    };
    let renc = encode_coap_responses(&[resp.clone()]).unwrap();
    let rdec = decode_coap_responses(&renc).unwrap();
    assert_eq!(rdec, vec![resp]);

    let keys = SessionKeys::new(
        Ipv4Addr::new(192, 168, 10, 58),
        "0123456789abcdef",
        "fedcba9876543210",
        "aaaabbbbccccdddd",
    )
    .unwrap();
    assert_eq!(
        keys.to_json(),
        "{\"wlan0ip\":\"192.168.10.58\",\"authKey\":\"0123456789abcdef\",\"streamKey\":\"fedcba9876543210\",\"streamIV\":\"aaaabbbbccccdddd\"}"
    );
    assert!(SessionKeys::new(Ipv4Addr::LOCALHOST, "short", "fedcba9876543210", "aaaabbbbccccdddd").is_err());
}

#[test]
fn extended_codecs_aac_eld_flac_lhdc_muxing() {
    use miplay_core::mpeg_ts::{
        MpegTsAudioMuxer, AAC_ELD_STREAM_TYPE, AUDIO_STREAM_ID, FLAC_STREAM_TYPE,
        LHDC_STREAM_TYPE, PRIVATE_STREAM_1_ID,
    };

    let mut muxer = MpegTsAudioMuxer::new();
    let payload = [0x01u8, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];

    for (codec, expected_type, expected_sid) in [
        (AudioEncodeType::AacEld, AAC_ELD_STREAM_TYPE, AUDIO_STREAM_ID),
        (AudioEncodeType::Flac, FLAC_STREAM_TYPE, PRIVATE_STREAM_1_ID),
        (AudioEncodeType::Lhdc, LHDC_STREAM_TYPE, PRIVATE_STREAM_1_ID),
    ] {
        let ts = muxer
            .mux_codec_access_unit(codec, &payload, 48_000, 9_000, Some(9_000), 12)
            .unwrap();
        assert_eq!(ts.len(), 4 * 188);
        assert_eq!(ts[188 + 5 + 12], expected_type);
        let audio_pkt = &ts[3 * 188..4 * 188];
        let pes_start = 5 + audio_pkt[4] as usize;
        assert_eq!(audio_pkt[pes_start + 3], expected_sid);
    }
    assert!(muxer
        .mux_codec_access_unit(AudioEncodeType::Opus, &payload, 48_000, 0, None, 0)
        .is_err());
}

#[test]
fn modern_safety_handshake_and_encrypted_post_auth_control_loopback() {
    use miplay_core::control::{
        encode_device_info_map, CommandFrame, MiPlayControlClient, CMD_ADD_MIRROR,
        CMD_GET_DEVICE_INFO, CMD_GET_DEVICE_INFO_ACK, CMD_GET_MIRROR_MODE,
        CMD_GET_MIRROR_MODE_ACK, CMD_NATIVE_SOURCE_VERSION, CMD_NATIVE_SOURCE_VERSION_ACK,
        CMD_NOTIFY, CMD_SAFETY_AUTH, CMD_SAFETY_AUTH_ACK, CMD_SAFETY_INFO, CMD_SAFETY_INFO_ACK,
        NATIVE_SOURCE_VERSION_18_0_0_3_PAYLOAD,
    };
    use miplay_core::safety::{
        SafetyAuthAck, SafetyAuthChallenge, SafetyDataSessionCipher, SafetyEnvelope,
        SafetyHashAlgorithm, SafetyInfoAck, SafetyInfoOffer, SafetyInfoSelection, SAFETY_VALUE_TYPE,
    };
    use std::net::TcpListener;

    let auth_key = "0123456789abcdefABCDEF0123456789"; // 32 ASCII bytes
    let key: [u8; 16] = auth_key.as_bytes()[..16].try_into().unwrap();
    let iv: [u8; 16] = auth_key.as_bytes()[16..32].try_into().unwrap();

    let listener = TcpListener::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
    let port = listener.local_addr().unwrap().port();
    let auth_key_server = auth_key.to_string();

    let rx = thread::spawn(move || {
        let (mut sock, _) = listener.accept().unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 2048];
        let mut read_frame = |s: &mut TcpStream, b: &mut Vec<u8>| -> CommandFrame {
            loop {
                if let Some((f, consumed)) = CommandFrame::try_decode(b) {
                    b.drain(..consumed);
                    return f;
                }
                let n = s.read(&mut tmp).unwrap();
                assert!(n > 0);
                b.extend_from_slice(&tmp[..n]);
            }
        };

        // 1. NativeSourceVersion 3.1.6030516
        let f_ver = read_frame(&mut sock, &mut buf);
        assert_eq!(f_ver.command, CMD_NATIVE_SOURCE_VERSION);
        assert_eq!(f_ver.payload, NATIVE_SOURCE_VERSION_18_0_0_3_PAYLOAD);
        sock.write_all(&CommandFrame::encode(CMD_NATIVE_SOURCE_VERSION_ACK, f_ver.sequence, &[]).unwrap())
            .unwrap();

        // Interleave a Notify frame before SafetyInfoAck
        sock.write_all(&CommandFrame::encode(CMD_NOTIFY, 99, b"ready").unwrap()).unwrap();

        // 2. SafetyInfo offer -> reply SafetyInfoAck (SHA-256, key=1, iv=2)
        let f_info = read_frame(&mut sock, &mut buf);
        assert_eq!(f_info.command, CMD_SAFETY_INFO);
        let (info_env, _) = SafetyEnvelope::try_decode(&f_info.payload).unwrap();
        assert_eq!(SafetyInfoOffer::try_decode_json(&info_env.payload), Some(SafetyInfoOffer::NATIVE_18_0_0_3));
        let info_ack = SafetyInfoAck {
            result: "0".to_string(),
            selection: SafetyInfoSelection {
                auth_key_type: Some(1),
                auth_algorithm_type: Some(4), // SHA-256
                integrity_type: Some(1),
                aes_key_type: Some(1),
                aes_iv_type: Some(2),
            },
        };
        let info_ack_env = SafetyEnvelope::encode(true, SAFETY_VALUE_TYPE, &info_ack.encode_json().unwrap()).unwrap();
        sock.write_all(&CommandFrame::encode(CMD_SAFETY_INFO_ACK, f_info.sequence, &info_ack_env).unwrap())
            .unwrap();

        // 3. SafetyAuth challenge -> reply HMAC-SHA256 SafetyAuthAck
        let f_auth = read_frame(&mut sock, &mut buf);
        assert_eq!(f_auth.command, CMD_SAFETY_AUTH);
        let (auth_env, _) = SafetyEnvelope::try_decode(&f_auth.payload).unwrap();
        let ch = SafetyAuthChallenge::try_decode_json(&auth_env.payload).unwrap();
        let ack = SafetyAuthAck::create(&ch.auth_message, &auth_key_server, SafetyHashAlgorithm::Sha256);
        let ack_env = SafetyEnvelope::encode(true, SAFETY_VALUE_TYPE, &ack.encode_json().unwrap()).unwrap();
        sock.write_all(&CommandFrame::encode(CMD_SAFETY_AUTH_ACK, f_auth.sequence, &ack_env).unwrap())
            .unwrap();

        // 4. Encrypted post-auth channel
        let mut peer_cipher = SafetyDataSessionCipher::new(key, iv, iv);

        let f_dev = read_frame(&mut sock, &mut buf);
        assert_eq!(f_dev.command, CMD_GET_DEVICE_INFO);
        assert!(peer_cipher.decrypt_v1(&f_dev.payload).unwrap().is_empty());
        let dev_map = encode_device_info_map(&[("model", "S12"), ("name", "LivingRoom")]).unwrap();
        let enc_dev = peer_cipher.encrypt_v1(&dev_map);
        sock.write_all(&CommandFrame::encode(CMD_GET_DEVICE_INFO_ACK, f_dev.sequence, &enc_dev).unwrap())
            .unwrap();

        let f_mm = read_frame(&mut sock, &mut buf);
        assert_eq!(f_mm.command, CMD_GET_MIRROR_MODE);
        assert!(peer_cipher.decrypt_v1(&f_mm.payload).unwrap().is_empty());
        let mm_plain = [0u8, 0x00, 0x00, 0x00, 0x02];
        let enc_mm = peer_cipher.encrypt_v1(&mm_plain);
        sock.write_all(&CommandFrame::encode(CMD_GET_MIRROR_MODE_ACK, f_mm.sequence, &enc_mm).unwrap())
            .unwrap();

        let f_add = read_frame(&mut sock, &mut buf);
        assert_eq!(f_add.command, CMD_ADD_MIRROR);
        let add_plain = String::from_utf8(peer_cipher.decrypt_v1(&f_add.payload).unwrap()).unwrap();
        assert_eq!(add_plain, "192.168.10.58:7236&from:192.168.10.58&islocal:1");
    });

    let mut client = MiPlayControlClient::connect(Ipv4Addr::LOCALHOST, port).unwrap();
    let hs = client
        .perform_safety_handshake(auth_key, 999_888_777, Duration::from_secs(5))
        .unwrap();
    assert_eq!(hs.algorithm, SafetyHashAlgorithm::Sha256);
    assert_eq!(hs.aes_key_type, 1);
    assert_eq!(hs.aes_iv_type, 2);
    assert_eq!(client.notify_count(), 1);

    let info = client.get_device_info(Duration::from_secs(5)).unwrap();
    assert_eq!(
        info,
        vec![
            ("model".to_string(), "S12".to_string()),
            ("name".to_string(), "LivingRoom".to_string()),
        ]
    );
    assert_eq!(client.get_mirror_mode(Duration::from_secs(5)).unwrap(), 2);
    client.add_mirror(Ipv4Addr::new(192, 168, 10, 58), 7236).unwrap();
    client.close();
    rx.join().unwrap();
}

#[test]
fn pcm_ring_routing_resampling_and_probe_burst() {
    use miplay_core::pcm_ring::{
        generate_probe_burst_pcm16_stereo, resample_pcm16_stereo, route_pcm16_stereo,
        ChannelRoute, PcmRingBuffer,
    };

    // Stereo frame: L = 1000, R = -500
    let mut frame = [0u8; 4];
    frame[0..2].copy_from_slice(&1000i16.to_le_bytes());
    frame[2..4].copy_from_slice(&(-500i16).to_le_bytes());

    let left = route_pcm16_stereo(&frame, ChannelRoute::LeftOnly);
    assert_eq!(i16::from_le_bytes([left[0], left[1]]), 1000);
    assert_eq!(i16::from_le_bytes([left[2], left[3]]), 1000);

    let right = route_pcm16_stereo(&frame, ChannelRoute::RightOnly);
    assert_eq!(i16::from_le_bytes([right[0], right[1]]), -500);
    assert_eq!(i16::from_le_bytes([right[2], right[3]]), -500);

    let mono = route_pcm16_stereo(&frame, ChannelRoute::MonoMix);
    assert_eq!(i16::from_le_bytes([mono[0], mono[1]]), 250);
    assert_eq!(i16::from_le_bytes([mono[2], mono[3]]), 250);

    // Resample 44.1 kHz -> 48 kHz
    let burst = generate_probe_burst_pcm16_stereo(44_100, 1000.0, 20, 0.5);
    assert!(!burst.is_empty());
    let has_energy = burst
        .chunks_exact(2)
        .any(|c| i16::from_le_bytes([c[0], c[1]]).abs() > 1000);
    assert!(has_energy);
    let resampled = resample_pcm16_stereo(&burst, 44_100, 48_000);
    let expected_frames = 48_000 * 20 / 1000;
    let actual_frames = resampled.len() / 4;
    assert!((actual_frames as i64 - expected_frames as i64).abs() <= 2);

    // Ring buffer overrun & underrun counters
    let ring = PcmRingBuffer::new(16, 48_000, 2, ChannelRoute::Stereo);
    ring.write_pcm(&[1u8; 16], 0);
    ring.write_pcm(&[2u8; 16], 1000);
    ring.write_pcm(&[3u8; 16], 2000); // drops frame 1 -> overrun = 1
    assert_eq!(ring.stats().overruns, 1);
    let (f1, _, u1) = ring.read_frame_or_silence(Duration::from_millis(5));
    assert!(!u1);
    assert_eq!(f1[0], 2);
    let (_, _, u2) = ring.read_frame_or_silence(Duration::from_millis(5));
    assert!(!u2);
    let (sil, _, u3) = ring.read_frame_or_silence(Duration::from_millis(5));
    assert!(u3);
    assert!(sil.iter().all(|&b| b == 0));
    assert_eq!(ring.stats().underruns, 1);
}

#[test]
fn rfc7252_coap_packet_codec_and_udp_mailbox_loopback() {
    use miplay_core::coap::{
        decode_coap_messages, decode_coap_responses, encode_coap_messages, encode_coap_responses,
        exchange_coap_udp, CoapMessage, CoapMessageType, CoapPacket, CoapPacketType, CoapResponse,
        COAP_CODE_CONTENT, COAP_MAILBOX_PATH, COAP_OPT_URI_PATH,
    };
    use std::net::UdpSocket;

    let msg = CoapMessage {
        msg_type: CoapMessageType::Read,
        target_id: CoapMessage::create_target_id(0x0001, 0x0002),
        value: b"probe".to_vec(),
        ip: 0x7F00_0001,
        port: 56666,
        id_hash: vec![1, 2, 3],
    };
    let req_payload = encode_coap_messages(&[msg.clone()]).unwrap();
    let req = CoapPacket::new_post(0x1234, &[0xAB, 0xCD], COAP_MAILBOX_PATH, req_payload);

    let server_sock = UdpSocket::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).unwrap();
    server_sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    let port = server_sock.local_addr().unwrap().port();

    let server = thread::spawn(move || {
        let mut buf = [0u8; 4096];
        let (n, peer) = server_sock.recv_from(&mut buf).unwrap();
        let pkt = CoapPacket::decode(&buf[..n]).unwrap();
        assert_eq!(pkt.message_id, 0x1234);
        assert_eq!(pkt.token, vec![0xAB, 0xCD]);
        assert!(pkt.options.iter().any(|o| o.number == COAP_OPT_URI_PATH && o.value == b"32"));
        let msgs = decode_coap_messages(&pkt.payload).unwrap();
        assert_eq!(msgs, vec![msg]);

        let resp_pb = encode_coap_responses(&[CoapResponse {
            msg_type: CoapMessageType::Read,
            target_id: CoapMessage::create_target_id(0x0001, 0x0002),
            success: true,
            has_value: true,
            value: b"ok".to_vec(),
        }])
        .unwrap();
        let ack = CoapPacket {
            packet_type: CoapPacketType::Acknowledgement,
            code: COAP_CODE_CONTENT,
            message_id: pkt.message_id,
            token: pkt.token,
            options: Vec::new(),
            payload: resp_pb,
        };
        server_sock.send_to(&ack.encode().unwrap(), peer).unwrap();
    });

    let resp_pkt = exchange_coap_udp(
        SocketAddrV4::new(Ipv4Addr::LOCALHOST, port),
        &req,
        Duration::from_secs(3),
    )
    .unwrap();
    assert_eq!(resp_pkt.packet_type, CoapPacketType::Acknowledgement);
    assert_eq!(resp_pkt.code, COAP_CODE_CONTENT);
    let resps = decode_coap_responses(&resp_pkt.payload).unwrap();
    assert_eq!(resps.len(), 1);
    assert!(resps[0].success);
    assert_eq!(resps[0].value, b"ok");
    server.join().unwrap();
}

#[test]
fn engine_records_last_error_on_rejected_handshake() {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::AacOnly,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();

    let rx = thread::spawn(move || {
        let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut buf = Vec::new();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
        sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n").unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        let _ = read_next_rtsp(&mut sock, &mut buf);
        // Missing audio-only interleaved profile
        let bad_m3 = "wfd_video_formats: 00 00 00\r\n";
        sock.write_all(
            format!(
                "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Length: {}\r\n\r\n{}",
                bad_m3.len(),
                bad_m3
            )
            .as_bytes(),
        )
        .unwrap();
    });

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && engine.stats().state != EngineState::Error as u32 {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(engine.stats().state, EngineState::Error as u32);
    assert!(!engine.last_error().is_empty());
    rx.join().unwrap();
    engine.stop();
}

#[test]
fn auto_preference_picks_aac_on_legacy_non_v2_and_chunks_large_lpcm_frames() {
    let src = AudioFormats::default_source();
    let (legacy, is_v2) =
        AudioFormats::parse_from_m3_body("wfd_audio_codecs: LPCM 00000002 00, AAC 00000001 00\r\n")
            .unwrap();
    assert!(!is_v2);
    let chosen_legacy =
        src.pick_best_format(&legacy, AudioCodecPreference::AutoPreferLowLatency, is_v2);
    assert_eq!(chosen_legacy.encode_type, AudioEncodeType::Aac);
    assert_eq!(chosen_legacy.legacy_token, Some("AAC 00000001 00"));

    // Explicit LpcmPreferred still selects legacy LPCM when advertised.
    let chosen_lpcm = src.pick_best_format(&legacy, AudioCodecPreference::LpcmPreferred, is_v2);
    assert_eq!(chosen_lpcm.encode_type, AudioEncodeType::Lpcm);
    assert_eq!(chosen_lpcm.legacy_token, Some("LPCM 00000002 00"));

    // V2 sink still prefers low-latency LPCM under AutoPreferLowLatency.
    let (v2_sink, is_v2) = AudioFormats::parse_from_m3_body("wfd_audio_codecs_v2: 3 3 0\r\n").unwrap();
    assert!(is_v2);
    let chosen_v2 =
        src.pick_best_format(&v2_sink, AudioCodecPreference::AutoPreferLowLatency, is_v2);
    assert_eq!(chosen_v2.encode_type, AudioEncodeType::Lpcm);
    assert!(chosen_v2.use_v2_header);

    // V2 LPCM sends a 4096-byte (1024-sample) frame as 1 official `0xFF 0x03` access unit.
    let mut v2_engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    v2_engine.start(0).unwrap();
    let v2_port = v2_engine.control_port();
    let rx_v2 = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(v2_port, m3);
        let mut received_aus = 0usize;
        let mut saw_v2_header = false;
        while received_aus < 1 {
            let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
            assert_eq!(rtp[1] & 0x7F, 33);
            if !saw_v2_header {
                let audio_pkt = &rtp[12 + 3 * 188..12 + 4 * 188];
                assert_eq!(&audio_pkt[4..6], &[0x00, 0x00]); // full 184-byte PES payload starts at byte 4
                assert_eq!(audio_pkt[4 + 16], 0xFF);
                assert_eq!(audio_pkt[4 + 17], 0x03);
                saw_v2_header = true;
            }
            if (rtp[1] & 0x80) != 0 {
                received_aus += 1;
            }
        }
        assert!(saw_v2_header);
    });
    wait_until_streaming(&v2_engine);
    let pcm_4096 = vec![0x12u8; 4096];
    v2_engine.push_pcm16(&pcm_4096, 48_000, 0).unwrap();
    rx_v2.join().unwrap();
    assert_eq!(v2_engine.stats().access_units, 1);
    v2_engine.stop();

    // Legacy non-V2 WFD LPCM emits exact 320-byte-multiple chunks (1920 + 1920 = 3840 bytes, 256B buffered).
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::LpcmPreferred,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();
    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs: LPCM 00000002 00, AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(port, m3);
        let mut received_aus = 0usize;
        while received_aus < 2 {
            let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
            assert_eq!(rtp[1] & 0x7F, 33);
            if (rtp[1] & 0x80) != 0 {
                received_aus += 1;
            }
        }
        assert_eq!(received_aus, 2);
    });
    wait_until_streaming(&engine);
    engine.push_pcm16(&pcm_4096, 48_000, 0).unwrap();
    rx.join().unwrap();
    assert_eq!(engine.stats().access_units, 2);
    engine.stop();
}

#[test]
fn loopback_lx06_mico_cloud_v2_negotiates_aac_and_reports_video_latency() {
    use miplay_core::mpeg_ts::AAC_SILENCE_48K_STEREO;

    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();
    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 63 3 3\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, selected) = run_virtual_receiver_handshake_with_version(
            port,
            "audio-speaker-mico-cloud 2.1.5091615",
            m3,
        );
        assert!(
            selected.contains("wfd_audio_codecs_v2: 1 1\r\n"),
            "expected V2 AAC 48kHz, got: {}",
            selected
        );

        let video_latency = concat!(
            "VIDEO_LATENCY rtsp://localhost/wfd1.0 RTSP/1.0\r\n",
            "Date: Sat, 26 Dec 2026 03:44:16 +0000\r\n",
            "User-Agent: stagefright/1.1 (Linux;Android 4.1)\r\n",
            "CSeq: 107\r\n",
            "Content-Type: text/parameters\r\n",
            "latency:469\r\n",
            "bitrate:254476\r\n",
            "rtpPacketNum:1476\r\n",
            "Content-Length:0\r\n",
            "\r\n",
        );
        sock.write_all(video_latency.as_bytes()).unwrap();
        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        assert_eq!(rtp[1] & 0x7F, 33);
    });

    wait_until_streaming(&engine);
    let st_init = engine.stats();
    assert_eq!(st_init.negotiated_encode_type, AudioEncodeType::Aac as u32);
    assert_eq!(st_init.negotiated_sample_rate, 48_000);
    assert_eq!(st_init.negotiated_use_v2, 1);

    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while engine.stats().video_latency_reports == 0 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    engine.push_adts(&AAC_SILENCE_48K_STEREO, 0).unwrap();
    rx.join().unwrap();

    let st = engine.stats();
    assert_eq!(st.video_latency_reports, 1);
    assert_eq!(st.receiver_latency_ms, 469);
    assert_eq!(st.receiver_bitrate_bps, 254_476);
    assert_eq!(st.receiver_rtp_packets, 1_476);
    assert_eq!(st.access_units, 1);
    engine.stop();
}

#[test]
fn receiver_aware_codec_selection_and_video_latency_unit() {
    use miplay_core::audio_formats::NegotiatedAudioFormat;
    use miplay_core::rtsp::{RtspMessage, RtspPhase, VideoLatencyReport, WfdSourceRtspSession};

    fn negotiate_with_version(version: &str, m3_body: &str, advertise_v2: bool) -> (String, NegotiatedAudioFormat) {
        let mut s = WfdSourceRtspSession::new(
            Ipv4Addr::LOCALHOST,
            5000,
            "12345678",
            advertise_v2,
            AudioCodecPreference::AutoPreferLowLatency,
            false,
        );
        let _ = s.start();
        let (ok1, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
        let _ = s.process_inbound(&ok1, 0);
        let opt = format!(
            "OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nlib_version: {}\r\n\r\n",
            version
        );
        let (opt_msg, _) = RtspMessage::try_decode(opt.as_bytes()).unwrap();
        let _ = s.process_inbound(&opt_msg, 0);
        let m3 = format!(
            "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
            m3_body.len(),
            m3_body
        );
        let (m3_msg, _) = RtspMessage::try_decode(m3.as_bytes()).unwrap();
        let tr = s.process_inbound(&m3_msg, 0);
        assert!(tr.accepted);
        let header = s.negotiated_audio_format().to_header_line();
        (header, s.negotiated_audio_format().clone())
    }

    let v2_m3 = "wfd_audio_codecs_v2: 63 3 3\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
    let v1_m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

    // 1. mico-cloud speaker + V2 63 3 3 -> V2 AAC 48kHz (`wfd_audio_codecs_v2: 1 1`)
    let (h_mico, f_mico) = negotiate_with_version("audio-speaker-mico-cloud 2.1.5091615", v2_m3, true);
    assert_eq!(h_mico, "wfd_audio_codecs_v2: 1 1");
    assert_eq!(f_mico.encode_type, AudioEncodeType::Aac);
    assert_eq!(f_mico.sample_rate, 48_000);
    assert!(f_mico.use_v2_header);

    // 1b. OH2P speaker + V2 63 3 3 -> V2 AAC 48kHz (`wfd_audio_codecs_v2: 1 1`) under AutoPreferLowLatency
    //     (OH2P mpap MiPlay_AudioDecodeImpl::open only implements audio/mp4a-latm and audio/aac-eld).
    assert!(!AudioFormats::receiver_supports_raw_lpcm("OH2P-os2-release1.0-hotfix 2.2.5042720"));
    assert!(!AudioFormats::receiver_supports_raw_lpcm("oh2p 1.62.41"));
    assert!(AudioFormats::receiver_supports_raw_lpcm("OH2PRO-os2 2.2.5042720"));
    assert!(AudioFormats::receiver_supports_raw_lpcm("XOH2P-os2 2.2.5042720"));
    let (h_oh2p, f_oh2p) = negotiate_with_version("OH2P-os2-release1.0-hotfix 2.2.5042720", v2_m3, true);
    assert_eq!(h_oh2p, "wfd_audio_codecs_v2: 1 1");
    assert_eq!(f_oh2p.encode_type, AudioEncodeType::Aac);
    assert_eq!(f_oh2p.sample_rate, 48_000);
    assert!(f_oh2p.use_v2_header);

    // 1c. OH2P with host AAC-ELD support selects V2 AAC-ELD (`wfd_audio_codecs_v2: 2 1`),
    //     while explicit LpcmPreferred still permits V2 LPCM override.
    let (oh2p_eld_src, oh2p_eld_pref) = AudioFormats::source_for_receiver_with_caps(
        "OH2P-os2-release1.0-hotfix 2.2.5042720",
        AudioCodecPreference::AutoPreferLowLatency,
        true,
    );
    let (sink_v2, is_v2) = AudioFormats::parse_from_m3_body(v2_m3).unwrap();
    let f_oh2p_eld = oh2p_eld_src.pick_best_format(&sink_v2, oh2p_eld_pref, is_v2);
    assert_eq!(f_oh2p_eld.to_header_line(), "wfd_audio_codecs_v2: 2 1");
    assert_eq!(f_oh2p_eld.encode_type, AudioEncodeType::AacEld);

    let (oh2p_lpcm_src, oh2p_lpcm_pref) = AudioFormats::source_for_receiver_with_caps(
        "OH2P-os2-release1.0-hotfix 2.2.5042720",
        AudioCodecPreference::LpcmPreferred,
        false,
    );
    let f_oh2p_lpcm = oh2p_lpcm_src.pick_best_format(&sink_v2, oh2p_lpcm_pref, is_v2);
    assert_eq!(f_oh2p_lpcm.to_header_line(), "wfd_audio_codecs_v2: 0 1");
    assert_eq!(f_oh2p_lpcm.encode_type, AudioEncodeType::Lpcm);

    // 2. non-mico-cloud V2 receiver + V2 63 3 3 -> V2 LPCM 48kHz (`wfd_audio_codecs_v2: 0 1`)
    let (h_disp, f_disp) = negotiate_with_version("audio-display-release2.1 2.1.5061014", v2_m3, true);
    assert_eq!(h_disp, "wfd_audio_codecs_v2: 0 1");
    assert_eq!(f_disp.encode_type, AudioEncodeType::Lpcm);
    assert_eq!(f_disp.sample_rate, 48_000);
    assert!(f_disp.use_v2_header);

    // 3. Legacy V1 speaker -> V1 AAC (`wfd_audio_codecs: AAC 00000001 00`)
    let (h_leg, f_leg) = negotiate_with_version("audio-speaker-mico-cloud 1.88.51", v1_m3, true);
    assert_eq!(h_leg, "wfd_audio_codecs: AAC 00000001 00");
    assert_eq!(f_leg.encode_type, AudioEncodeType::Aac);
    assert!(!f_leg.use_v2_header);

    // 4. VIDEO_LATENCY header parsing produces zero outbound bytes
    let mut s = WfdSourceRtspSession::new(
        Ipv4Addr::LOCALHOST,
        5000,
        "12345678",
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        false,
    );
    let _ = s.start();
    let (ok1, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
    let _ = s.process_inbound(&ok1, 0);
    let (opt, _) = RtspMessage::try_decode(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nlib_version: audio-speaker-mico-cloud 2.1.5091615\r\n\r\n").unwrap();
    let _ = s.process_inbound(&opt, 0);
    let m3 = format!("RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}", v2_m3.len(), v2_m3);
    let (m3_msg, _) = RtspMessage::try_decode(m3.as_bytes()).unwrap();
    let _ = s.process_inbound(&m3_msg, 0);
    let (ok3, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
    let _ = s.process_inbound(&ok3, 0);
    let (ok4, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
    let _ = s.process_inbound(&ok4, 0);
    let (setup, _) = RtspMessage::try_decode(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
    let _ = s.process_inbound(&setup, 0);
    let (play, _) = RtspMessage::try_decode(b"PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: 12345678\r\n\r\n").unwrap();
    let _ = s.process_inbound(&play, 0);
    s.mark_initial_time_offset_sent();
    assert_eq!(s.phase(), RtspPhase::Ready);

    let vl_wire = concat!(
        "VIDEO_LATENCY rtsp://localhost/wfd1.0 RTSP/1.0\r\n",
        "Date: Sat, 26 Dec 2026 03:44:16 +0000\r\n",
        "User-Agent: stagefright/1.1 (Linux;Android 4.1)\r\n",
        "CSeq: 107\r\n",
        "Content-Type: text/parameters\r\n",
        "latency:469\r\n",
        "bitrate:254476\r\n",
        "rtpPacketNum:1476\r\n",
        "Content-Length:0\r\n",
        "\r\n",
    );
    let (vl_msg, _) = RtspMessage::try_decode(vl_wire.as_bytes()).unwrap();
    let vl_tr = s.process_inbound(&vl_msg, 0);
    assert!(vl_tr.accepted);
    assert!(vl_tr.outbound.is_empty());
    assert_eq!(
        s.last_video_latency(),
        Some(VideoLatencyReport {
            latency_ms: 469,
            bitrate_bps: 254_476,
            rtp_packet_num: 1_476,
            report_count: 1,
        })
    );
}

#[test]
fn loopback_v2_encrypted_aac_negotiates_sp_protection_and_emits_pes_0x8e_iv() {
    use miplay_core::mpeg_ts::AAC_SILENCE_48K_STEREO;
    use miplay_core::rtsp::{mask_m4_encryption_bytes, SOURCE_LIB_VERSION};
    use miplay_core::safety::AudioAccessUnitCipher;

    fn parse_spaced_hex_16(val: &str) -> [u8; 16] {
        let bytes: Vec<u8> = val
            .split_whitespace()
            .map(|t| u8::from_str_radix(t, 16).unwrap())
            .collect();
        assert_eq!(bytes.len(), 16, "expected 16 hex bytes, got: {}", val);
        bytes.try_into().unwrap()
    }

    // Do NOT manually call set_media_encryption_enabled(true): V2 auto-enables encryption
    // when the receiver advertises wfd_content_SP_protection with bit 4 set.
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.start(0).unwrap();
    let port = engine.control_port();

    // Build a 300-byte fake ADTS AAC-LC 48kHz stereo frame so >256 bytes tests the data_len cap.
    let mut large_adts = vec![0xA5u8; 300];
    miplay_core::mpeg_ts::write_adts_header(&mut large_adts, 300, 48_000).unwrap();
    let large_adts_expected = large_adts.clone();

    let rx = thread::spawn(move || {
        let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
        sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut buf = Vec::new();

        // M1: verify source OPTIONS includes HyperOS 2.0 lib_version header
        let m1 = read_next_rtsp(&mut sock, &mut buf);
        assert_eq!(m1.get_header("lib_version"), Some(SOURCE_LIB_VERSION));

        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
        sock.write_all(
            b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: audio-speaker-mico-cloud 2.1.5091615\r\n\r\n",
        )
        .unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        let m3_req = read_next_rtsp(&mut sock, &mut buf);
        let m3_req_body = std::str::from_utf8(&m3_req.body).unwrap();
        assert!(m3_req_body.contains("wfd_content_SP_protection"));

        let m3_resp = concat!(
            "wfd_content_SP_protection: 4 1 256 2 1 1 0 0\r\n",
            "wfd_audio_codecs_v2: 63 3 3\r\n",
            "wfd_video_formats: none\r\n",
            "wfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n",
        );
        sock.write_all(
            format!(
                "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
                m3_resp.len(),
                m3_resp
            )
            .as_bytes(),
        )
        .unwrap();

        let m4 = read_next_rtsp(&mut sock, &mut buf);
        let m4_body = std::str::from_utf8(&m4.body).unwrap();
        assert!(m4_body.contains("wfd_type_encryp: 4 1 1 0 0\r\n"), "m4={}", m4_body);
        assert!(m4_body.contains("wfd_audio_codecs_v2: 1 1\r\n"), "m4={}", m4_body);

        let mut masked_key = [0u8; 16];
        let mut masked_iv = [0u8; 16];
        for line in m4_body.lines() {
            if let Some(v) = line.strip_prefix("wfd_encry_key:") {
                masked_key = parse_spaced_hex_16(v);
            } else if let Some(v) = line.strip_prefix("wfd_encry_iv:") {
                masked_iv = parse_spaced_hex_16(v);
            }
        }
        let key = mask_m4_encryption_bytes(&masked_key);
        let iv = mask_m4_encryption_bytes(&masked_iv);

        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
        sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
        let setup_ok = read_next_rtsp(&mut sock, &mut buf);
        let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
        sock.write_all(format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session).as_bytes()).unwrap();
        let _ = read_next_rtsp(&mut sock, &mut buf);
        let _ = read_next_rtsp(&mut sock, &mut buf);
        sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

        // AU 0: 13-byte AAC_SILENCE_48K_STEREO (< 16 bytes -> unencrypted tail, IV unchanged)
        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        let audio_pkt = &rtp[12 + 3 * 188..12 + 4 * 188];
        let pes_start = 5 + audio_pkt[4] as usize;
        assert_eq!(&audio_pkt[pes_start..pes_start + 4], &[0x00, 0x00, 0x01, 0xC0]);
        assert_eq!(audio_pkt[pes_start + 6], 0x84);
        assert_eq!(audio_pkt[pes_start + 7], 0x81);
        assert_eq!(audio_pkt[pes_start + 8], 0x18);
        assert_eq!(audio_pkt[pes_start + 14], 0x8E);
        let pes_iv: [u8; 16] = audio_pkt[pes_start + 15..pes_start + 31].try_into().unwrap();
        assert_eq!(pes_iv, iv);
        assert_eq!(&audio_pkt[pes_start + 31..pes_start + 33], &[0xFF, 0xFF]);

        let ct_len = AAC_SILENCE_48K_STEREO.len();
        let ct = &audio_pkt[pes_start + 33..pes_start + 33 + ct_len];
        let mut dec = AudioAccessUnitCipher::with_max_len(key, pes_iv, 256);
        let plain = dec.decrypt(ct);
        assert_eq!(plain.as_slice(), &AAC_SILENCE_48K_STEREO);

        // AU 1: 300-byte frame (> 256 bytes -> only first 256 bytes encrypted, tail clear!)
        let mut pes1 = Vec::new();
        loop {
            let next = read_exact_interleaved_rtp(&mut sock, &mut buf);
            let ts = &next[12..];
            for pkt in ts.chunks_exact(188) {
                let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                if pid == 0x1100 {
                    let afc = (pkt[3] >> 4) & 3;
                    let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                    pes1.extend_from_slice(&pkt[off..]);
                }
            }
            if (next[1] & 0x80) != 0 {
                break;
            }
        }
        assert_eq!(&pes1[..4], &[0x00, 0x00, 0x01, 0xC0]);
        assert_eq!(pes1[14], 0x8E);
        let pes1_iv: [u8; 16] = pes1[15..31].try_into().unwrap();
        assert_eq!(pes1_iv, iv);
        let ct1 = &pes1[33..33 + 300];
        // First 256 bytes must be encrypted, bytes 256..300 must remain cleartext (0xA5).
        assert_ne!(&ct1[..16], &large_adts_expected[..16]);
        assert_eq!(&ct1[256..300], &large_adts_expected[256..300]);
        let plain1 = dec.decrypt(ct1);
        assert_eq!(plain1, large_adts_expected);
    });

    wait_until_streaming(&engine);
    assert_eq!(engine.stats().media_encrypted, 1);
    engine.push_adts(&AAC_SILENCE_48K_STEREO, 0).unwrap();
    engine.push_adts(&large_adts, 21_333).unwrap();
    rx.join().unwrap();
    engine.stop();
}

#[test]
fn real_hyperos_pcap_sp_protection_vector_decrypts_cleanly() {
    use miplay_core::rtsp::{mask_m4_encryption_bytes, parse_sp_protection_encrypt_len};
    use miplay_core::safety::AudioAccessUnitCipher;

    let m3 = "wfd_content_SP_protection: 4 1 256 2 1 1 0 0\r\n";
    assert_eq!(parse_sp_protection_encrypt_len(m3), Some(256));
    assert_eq!(parse_sp_protection_encrypt_len("wfd_content_SP_protection: 0 0 0 0 0 0 0 0\r\n"), None);

    // Exact wire bytes captured from HyperOS 2.0 phone -> LX06 speaker (`miplay_lx06.pcap`)
    let m4_key: [u8; 16] = [
        0x2f, 0x7b, 0x13, 0x11, 0x20, 0xa7, 0xd8, 0xad,
        0xa7, 0xfa, 0x1b, 0x87, 0x19, 0xde, 0x5d, 0x2f,
    ];
    let m4_iv: [u8; 16] = [
        0x04, 0x04, 0x04, 0x04, 0x0c, 0x0c, 0x0c, 0x0c,
        0x04, 0x04, 0x04, 0x04, 0x1c, 0x1c, 0x1c, 0x1c,
    ];
    let real_key = mask_m4_encryption_bytes(&m4_key);
    let real_iv = mask_m4_encryption_bytes(&m4_iv);
    assert_eq!(
        real_iv,
        [0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f]
    );
    let ct: [u8; 32] = [
        0xea, 0x36, 0xbd, 0x30, 0x6a, 0xcd, 0xb3, 0x07,
        0xe7, 0x98, 0x5b, 0x5f, 0x2f, 0x94, 0xf0, 0xbf,
        0x91, 0x20, 0xad, 0xf0, 0xcc, 0xa8, 0xda, 0x10,
        0x1f, 0x73, 0x65, 0xbf, 0xf0, 0x83, 0x8c, 0x4c,
    ];
    let mut dec = AudioAccessUnitCipher::with_max_len(real_key, real_iv, 256);
    let pt = dec.decrypt(&ct);
    assert_eq!(
        &pt[..16],
        &[0xff, 0xf9, 0x4c, 0x80, 0x40, 0xff, 0xfc, 0x21, 0x10, 0x05, 0x20, 0xa4, 0x1b, 0xff, 0xc0, 0x00]
    );
}

#[test]
fn loopback_mico_cloud_with_host_aac_eld_negotiates_v2_2_1_and_streams_0x8c() {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.set_aac_eld_supported(true);
    engine.start(0).unwrap();
    let port = engine.control_port();

    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 63 3 3\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, selected) = run_virtual_receiver_handshake_with_version(
            port,
            "audio-speaker-mico-cloud 2.1.5091615",
            m3,
        );
        assert!(
            selected.contains("wfd_audio_codecs_v2: 2 1\r\n"),
            "expected V2 AAC-ELD 48kHz, got: {}",
            selected
        );

        let rtp = read_exact_interleaved_rtp(&mut sock, &mut buf);
        let pmt = &rtp[12 + 188..12 + 376];
        assert_eq!(pmt[5 + 12], 0x8C); // AAC_ELD_STREAM_TYPE
        let audio_pkt = &rtp[12 + 3 * 188..12 + 4 * 188];
        let pes_start = 5 + audio_pkt[4] as usize;
        assert_eq!(&audio_pkt[pes_start..pes_start + 4], &[0x00, 0x00, 0x01, 0xC0]);
    });

    wait_until_streaming(&engine);
    let st_init = engine.stats();
    assert_eq!(st_init.negotiated_encode_type, AudioEncodeType::AacEld as u32);
    assert_eq!(st_init.negotiated_sample_rate, 48_000);
    assert_eq!(st_init.negotiated_use_v2, 1);

    let fake_eld_au = [0x56u8, 0xE0, 0x04, 0x11, 0x22, 0x33, 0x44];
    engine.push_aac_eld(&fake_eld_au, 48_000, 0).unwrap();
    rx.join().unwrap();
    engine.stop();
}

#[test]
fn video_latency_ema_adjusts_recommended_buffer_ms() {
    use miplay_core::rtsp::{RtspMessage, RtspPhase, WfdSourceRtspSession};

    let mut s = WfdSourceRtspSession::new(
        Ipv4Addr::LOCALHOST,
        5000,
        "12345678",
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        false,
    );
    assert_eq!(s.recommended_buffer_ms(), 40);

    let _ = s.start();
    let (ok1, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
    let _ = s.process_inbound(&ok1, 0);
    let (opt, _) = RtspMessage::try_decode(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nlib_version: audio-speaker-mico-cloud 2.1.5091615\r\n\r\n").unwrap();
    let _ = s.process_inbound(&opt, 0);
    let v2_m3 = "wfd_audio_codecs_v2: 63 3 3\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
    let m3 = format!("RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}", v2_m3.len(), v2_m3);
    let (m3_msg, _) = RtspMessage::try_decode(m3.as_bytes()).unwrap();
    let _ = s.process_inbound(&m3_msg, 0);
    let (ok3, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
    let _ = s.process_inbound(&ok3, 0);
    let (ok4, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
    let _ = s.process_inbound(&ok4, 0);
    let (setup, _) = RtspMessage::try_decode(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
    let _ = s.process_inbound(&setup, 0);
    let (play, _) = RtspMessage::try_decode(b"PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: 12345678\r\n\r\n").unwrap();
    let _ = s.process_inbound(&play, 0);
    s.mark_initial_time_offset_sent();
    assert_eq!(s.phase(), RtspPhase::Ready);

    // High latency (650 ms) tightens recommended buffer to 20 ms.
    let high_vl = "VIDEO_LATENCY rtsp://localhost/wfd1.0 RTSP/1.0\r\nCSeq: 10\r\nlatency:650\r\nbitrate:250000\r\nrtpPacketNum:10\r\nContent-Length:0\r\n\r\n";
    let (msg_hi, _) = RtspMessage::try_decode(high_vl.as_bytes()).unwrap();
    let _ = s.process_inbound(&msg_hi, 0);
    assert_eq!(s.recommended_buffer_ms(), 20);

    // Sustained low latency (120 ms) drives EMA < 180 ms -> recommended buffer 45 ms.
    let low_vl = "VIDEO_LATENCY rtsp://localhost/wfd1.0 RTSP/1.0\r\nCSeq: 11\r\nlatency:120\r\nbitrate:250000\r\nrtpPacketNum:20\r\nContent-Length:0\r\n\r\n";
    let (msg_lo, _) = RtspMessage::try_decode(low_vl.as_bytes()).unwrap();
    for _ in 0..8 {
        let _ = s.process_inbound(&msg_lo, 0);
    }
    assert_eq!(s.recommended_buffer_ms(), 45);
}

#[test]
fn nearby_ble_mibeacon_uwb_pointing_and_p2p_handoff_state_machine() {
    use miplay_core::nearby::{
        ble_advertisement_to_json, build_mibeacon_service_data, parse_ble_advertisement,
        BleAdvSource, NearbyProximityZone, P2pHandoffState, P2pHandoffStateMachine, P2pLinkConfig,
        UwbPointingConfig, UwbProximityFilter, UwbRangingSample, AD_TYPE_MANUFACTURER_DATA,
        XIAOMI_COMPANY_ID,
    };

    // 1. BLE MiBeacon (0xFE95) service data build + parse
    let mac = [0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0x63];
    let ad = build_mibeacon_service_data(0x0000, 0x051F, 7, Some(mac), Some(0x2D), &[0x11, 0x22]);
    let parsed = parse_ble_advertisement(&ad, -50, -59).expect("valid MiBeacon AD");
    assert_eq!(parsed.source, BleAdvSource::MiBeaconServiceData);
    assert_eq!(parsed.product_id, 0x051F);
    assert_eq!(parsed.frame_counter, 7);
    assert_eq!(parsed.mac, Some(mac));
    assert_eq!(parsed.capability, Some(0x2D));
    assert_eq!(parsed.id_hash, vec![0x11, 0x22]);
    assert_eq!(parsed.zone, NearbyProximityZone::Immediate);
    let json = ble_advertisement_to_json(&parsed);
    assert!(json.contains("\"mac\":\"AA:BB:CC:DD:EE:63\""), "json={}", json);
    assert!(json.contains("\"idHash\":\"1122\""), "json={}", json);

    // 2. Xiaomi Manufacturer Data (0x038F) parse
    let mut mfg = vec![0x0A, AD_TYPE_MANUFACTURER_DATA];
    mfg.extend_from_slice(&XIAOMI_COMPANY_ID.to_le_bytes());
    mfg.extend_from_slice(&0x0000u16.to_le_bytes()); // frame control
    mfg.extend_from_slice(&0x0888u16.to_le_bytes()); // product id
    mfg.push(3); // frame counter
    mfg.extend_from_slice(&[0xDE, 0xAD]); // id hash
    let parsed_mfg = parse_ble_advertisement(&mfg, -75, -59).expect("valid Xiaomi mfg AD");
    assert_eq!(parsed_mfg.source, BleAdvSource::XiaomiManufacturerData);
    assert_eq!(parsed_mfg.product_id, 0x0888);
    assert_eq!(parsed_mfg.id_hash, vec![0xDE, 0xAD]);
    assert_eq!(parsed_mfg.zone, NearbyProximityZone::Far);

    // 3. UWB ranging EMA & multi-target pointing selection
    let mut filter = UwbProximityFilter::new(UwbPointingConfig::default());
    filter.update(
        "lx06-far",
        UwbRangingSample { distance_cm: 180, azimuth_deg: 5.0, elevation_deg: 0.0, timestamp_ms: 100 },
    );
    filter.update(
        "lx06-side",
        UwbRangingSample { distance_cm: 90, azimuth_deg: 45.0, elevation_deg: 0.0, timestamp_ms: 100 },
    );
    filter.update(
        "lx06-near",
        UwbRangingSample { distance_cm: 110, azimuth_deg: -8.0, elevation_deg: 4.0, timestamp_ms: 100 },
    );
    assert!(filter.is_pointed_at("lx06-near"));
    assert!(!filter.is_pointed_at("lx06-side"));
    let best = filter.select_best_target(250, 500).expect("should select lx06-near");
    assert_eq!(best.device_id, "lx06-near");
    assert!(filter.select_best_target(900, 500).is_none()); // stale sample rejected

    // 4. Wi-Fi P2P credentials JSON roundtrip & handoff state machine
    let cfg = P2pLinkConfig {
        ssid: "DIRECT-LX06-\"6333\"".to_string(),
        psk: "pass\\word123".to_string(),
        freq_mhz: 5_180,
        go_mac: mac,
        go_ip: Ipv4Addr::new(192, 168, 49, 1),
        control_port: 5_000,
        id_hash: vec![0xAB, 0xCD],
    };
    let encoded = cfg.encode_json();
    assert_eq!(P2pLinkConfig::try_decode_json(&encoded), Some(cfg.clone()));

    let mut sm = P2pHandoffStateMachine::new();
    assert_eq!(sm.state(), &P2pHandoffState::Idle);
    assert!(sm.on_nearby_trigger("lx06-near"));
    assert_eq!(
        sm.state(),
        &P2pHandoffState::NearbyDetected { device_id: "lx06-near".to_string() }
    );
    let decoded_cfg = sm.on_p2p_credentials_json(&encoded).unwrap();
    assert_eq!(decoded_cfg.freq_mhz, 5_180);
    let (go_ip, port) = sm.on_p2p_link_up(None).unwrap();
    assert_eq!(go_ip, Ipv4Addr::new(192, 168, 49, 1));
    assert_eq!(port, 5_000);
    assert_eq!(sm.state(), &P2pHandoffState::P2pConnected { go_ip, control_port: port });
}

#[test]
fn rtsp_ready_handles_pause_play_triggers_and_receiver_requests() {
    use miplay_core::rtsp::{RtspPhase, WfdSourceRtspSession};
    let mut rtsp = WfdSourceRtspSession::new(
        Ipv4Addr::LOCALHOST,
        12345,
        "87654321",
        false,
        AudioCodecPreference::AacOnly,
        true,
    );
    let _ = rtsp.start();
    let m3_body = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
    let m3_resp = format!(
        "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
        m3_body.len(),
        m3_body
    );
    let inbound = [
        "RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n",
        "OPTIONS * RTSP/1.0\r\nCSeq: 1\r\n\r\n",
        m3_resp.as_str(),
        "RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n",
        "RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n",
        "SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n",
        "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: 87654321\r\n\r\n",
        "RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n",
    ];
    for raw in inbound {
        let (msg, _) = RtspMessage::try_decode(raw.as_bytes()).unwrap();
        let t = rtsp.process_inbound(&msg, 0);
        assert!(t.accepted, "failed on: {}", raw);
    }
    assert_eq!(rtsp.phase(), RtspPhase::Ready);

    // Trigger PAUSE
    let pause_t = rtsp.prepare_trigger_pause();
    assert!(pause_t.accepted);
    let pause_req = std::str::from_utf8(&pause_t.outbound[0]).unwrap();
    assert!(pause_req.starts_with("SET_PARAMETER rtsp://localhost/wfd1.0 RTSP/1.0\r\n"));
    assert!(pause_req.ends_with("wfd_trigger_method: PAUSE\r\n"));

    // Receiver replies 200 OK asynchronously and sends PAUSE request back
    let (async_ok, _) = RtspMessage::try_decode(b"RTSP/1.0 200 OK\r\nCSeq: 6\r\n\r\n").unwrap();
    assert!(rtsp.process_inbound(&async_ok, 0).accepted);
    let (rx_pause, _) = RtspMessage::try_decode(
        b"PAUSE rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 4\r\nSession: 87654321\r\n\r\n",
    )
    .unwrap();
    let rx_pause_t = rtsp.process_inbound(&rx_pause, 0);
    assert!(rx_pause_t.accepted);
    let rx_pause_resp = std::str::from_utf8(&rx_pause_t.outbound[0]).unwrap();
    assert!(rx_pause_resp.starts_with("RTSP/1.0 200 OK\r\n"));
    assert!(rx_pause_resp.contains("CSeq: 4\r\n"));
    assert!(rx_pause_resp.contains("Session: 87654321;timeout=60\r\n"));

    // Trigger PLAY with explicit time offset
    let play_t = rtsp.prepare_trigger_play(Some(123456));
    assert!(play_t.accepted);
    let play_req = std::str::from_utf8(&play_t.outbound[0]).unwrap();
    assert!(play_req.starts_with("SET_PARAMETER rtsp://localhost/wfd1.0 RTSP/1.0\r\n"));
    assert!(play_req.ends_with("wfd_trigger_method: PLAY\r\nwfd_timeoffset: 123456\r\n"));

    // Trigger PLAY without time offset
    let play_no_off = rtsp.prepare_trigger_play(None);
    assert!(play_no_off.accepted);
    let play_no_off_req = std::str::from_utf8(&play_no_off.outbound[0]).unwrap();
    assert!(play_no_off_req.ends_with("wfd_trigger_method: PLAY\r\n"));
    assert!(!play_no_off_req.contains("wfd_timeoffset"));

    // Receiver sends PLAY request back -> reply 200 OK with Range: npt=now-
    let (rx_play, _) = RtspMessage::try_decode(
        b"PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 5\r\nSession: 87654321\r\n\r\n",
    )
    .unwrap();
    let rx_play_t = rtsp.process_inbound(&rx_play, 0);
    assert!(rx_play_t.accepted);
    let rx_play_resp = std::str::from_utf8(&rx_play_t.outbound[0]).unwrap();
    assert!(rx_play_resp.starts_with("RTSP/1.0 200 OK\r\n"));
    assert!(rx_play_resp.contains("CSeq: 5\r\n"));
    assert!(rx_play_resp.contains("Range: npt=now-\r\n"));
}

#[test]
fn engine_pause_sends_rtsp_pause_trigger_and_stops_au_rtp_counters() {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.start(0).unwrap();
    let rtsp_port = engine.control_port();

    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, _) = run_virtual_receiver_handshake(rtsp_port, m3);
        let _ = read_exact_interleaved_rtp(&mut sock, &mut buf);

        // Drain interleaved RTP until we see the RTSP SET_PARAMETER PAUSE trigger
        sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut saw_pause = false;
        let mut saw_play = false;
        let mut tmp = [0u8; 4096];
        let mut raw = buf;
        while !(saw_pause && saw_play) {
            let n = sock.read(&mut tmp).unwrap();
            assert!(n > 0, "receiver socket closed before seeing PAUSE/PLAY");
            raw.extend_from_slice(&tmp[..n]);
            while !raw.is_empty() {
                if raw[0] == b'$' {
                    if raw.len() < 4 {
                        break;
                    }
                    let len = u16::from_be_bytes([raw[2], raw[3]]) as usize;
                    if raw.len() < 4 + len {
                        break;
                    }
                    raw.drain(..4 + len);
                } else if let Some((msg, consumed)) = RtspMessage::try_decode(&raw) {
                    raw.drain(..consumed);
                    let body = String::from_utf8_lossy(&msg.body);
                    if msg.start_line.starts_with("SET_PARAMETER ") {
                        if body.contains("wfd_trigger_method: PAUSE") {
                            saw_pause = true;
                        } else if body.contains("wfd_trigger_method: PLAY") {
                            saw_play = true;
                        }
                    }
                } else {
                    break;
                }
            }
        }
        assert!(saw_pause);
        assert!(saw_play);
    });

    wait_until_streaming(&engine);
    let pcm = [0u8; 1920];
    engine.push_pcm16(&pcm, 48_000, 0).unwrap();
    let before = engine.stats();
    assert!(before.access_units >= 1);
    assert!(before.rtp_frames >= 1);

    engine.pause().unwrap();
    engine.push_pcm16(&pcm, 48_000, 10_000).unwrap();
    engine.push_pcm16(&pcm, 48_000, 20_000).unwrap();
    let while_paused = engine.stats();
    assert_eq!(while_paused.access_units, before.access_units);
    assert_eq!(while_paused.rtp_frames, before.rtp_frames);

    engine.resume().unwrap();
    engine.push_pcm16(&pcm, 48_000, 30_000).unwrap();
    let after = engine.stats();
    assert!(after.access_units > before.access_units);
    assert!(after.rtp_frames > before.rtp_frames);

    rx.join().unwrap();
    engine.stop();
}

fn handshake_capturing_initial_time_offset(port: u16, m3_body: &str) -> (TcpStream, Vec<u8>, u64) {
    let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
    sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut buf = Vec::new();
    let _ = read_next_rtsp(&mut sock, &mut buf);
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
    sock.write_all(
        b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: 2.0\r\n\r\n",
    )
    .unwrap();
    let _ = read_next_rtsp(&mut sock, &mut buf);
    let _ = read_next_rtsp(&mut sock, &mut buf);
    let m3_resp = format!(
        "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
        m3_body.len(),
        m3_body
    );
    sock.write_all(m3_resp.as_bytes()).unwrap();
    let _ = read_next_rtsp(&mut sock, &mut buf);
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
    let _ = read_next_rtsp(&mut sock, &mut buf);
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
    sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
    let setup_ok = read_next_rtsp(&mut sock, &mut buf);
    let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
    sock.write_all(
        format!(
            "PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n",
            session
        )
        .as_bytes(),
    )
    .unwrap();
    let _ = read_next_rtsp(&mut sock, &mut buf);
    let to_req = read_next_rtsp(&mut sock, &mut buf);
    assert!(to_req.start_line.starts_with("TIME_OFFSET "));
    let initial_to: u64 = to_req.get_header("TimeOffset").unwrap().parse().unwrap();
    sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();
    (sock, buf, initial_to)
}

#[test]
fn playback_delay_applies_to_aac_initial_and_runtime_time_offset() {
    // 1. initial_time_offset_us = 0 sends TimeOffset: 0; runtime updates toggle sync/pass-through
    let mut engine_zero = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::AacOnly,
        0,
    );
    engine_zero.start(0).unwrap();
    let p_zero = engine_zero.control_port();
    let (ack1_tx, ack1_rx) = std::sync::mpsc::channel();
    let rx_zero = thread::spawn(move || {
        let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, initial_to) = handshake_capturing_initial_time_offset(p_zero, m3);
        assert_eq!(initial_to, 0);
        let rt1 = read_next_rtsp(&mut sock, &mut buf);
        assert!(rt1.start_line.starts_with("TIME_OFFSET "));
        let val1: u64 = rt1.get_header("TimeOffset").unwrap().parse().unwrap();
        assert!(val1 >= 300_000, "expected anchored TIME_OFFSET >= 300000, got {}", val1);
        sock.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", rt1.cseq().unwrap()).as_bytes()).unwrap();
        let _ = ack1_tx.send(());
        let rt2 = read_next_rtsp(&mut sock, &mut buf);
        assert!(rt2.start_line.starts_with("TIME_OFFSET "));
        assert_eq!(rt2.get_header("TimeOffset"), Some("0"));
        sock.write_all(format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", rt2.cseq().unwrap()).as_bytes()).unwrap();
    });
    wait_until_streaming(&engine_zero);
    engine_zero.set_playback_delay_us(300_000).unwrap();
    ack1_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    thread::sleep(Duration::from_millis(20));
    engine_zero.set_playback_delay_us(0).unwrap();
    rx_zero.join().unwrap();
    engine_zero.stop();

    // 2. Non-zero initial_time_offset_us on AAC (non-LPCM) is anchored to monotonic_us()
    let mut engine_sync = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::AacOnly,
        250_000,
    );
    engine_sync.start(0).unwrap();
    let p_sync = engine_sync.control_port();
    let (sync_done_tx, sync_done_rx) = std::sync::mpsc::channel();
    let rx_sync = thread::spawn(move || {
        let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (_sock, _buf, initial_to) = handshake_capturing_initial_time_offset(p_sync, m3);
        assert!(initial_to >= 250_000, "expected AAC initial TimeOffset >= 250000, got {}", initial_to);
        let _ = sync_done_rx.recv_timeout(Duration::from_secs(2));
    });
    wait_until_streaming(&engine_sync);
    let _ = sync_done_tx.send(());
    rx_sync.join().unwrap();
    engine_sync.stop();
}

#[test]
fn loopback_v2_encrypted_lpcm_emits_pes_0x8e_iv_and_decrypts_cleanly() {
    let key: [u8; 16] = *b"0123456789abcdef";
    let iv: [u8; 16] = *b"fedcba9876543210";
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        250_000,
    );
    engine.enable_audio_cipher(key, iv).unwrap();
    engine.start(0).unwrap();
    let ctrl_port = engine.control_port();
    let pcm: Vec<u8> = (0u8..128).collect();
    let pcm_expected = pcm.clone();

    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, initial_to) = handshake_capturing_initial_time_offset(ctrl_port, m3);
        assert!(
            initial_to >= 1_000_000_000 + 250_000,
            "expected non-zero monotonic epoch TIME_OFFSET, got {}",
            initial_to
        );

        let mut ts_bytes = Vec::new();
        sock.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while std::time::Instant::now() < deadline {
            if buf.len() >= 4 && buf[0] == 0x24 {
                let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                if buf.len() >= 4 + len {
                    ts_bytes.extend_from_slice(&buf[4 + 12..4 + len]);
                    break;
                }
            }
            let mut tmp = [0u8; 4096];
            match sock.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(_) => break,
            }
        }
        // Locate PES packet on audio PID (0x1100).
        let mut pes = Vec::new();
        for pkt in ts_bytes.chunks_exact(188) {
            let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
            if pid == 0x1100 {
                let afc = (pkt[3] >> 4) & 0x03;
                let mut off = 4usize;
                if afc == 3 {
                    off += 1 + pkt[4] as usize;
                }
                if off < 188 {
                    pes.extend_from_slice(&pkt[off..]);
                }
            }
        }
        assert!(pes.len() > 33, "expected encrypted V2 LPCM PES packet");
        assert_eq!(&pes[0..4], &[0x00, 0x00, 0x01, 0xBD]);
        assert_eq!(pes[7], 0x81, "expected PES_extension_flag=1");
        assert_eq!(pes[14], 0x8E, "expected HyperOS 0x8E IV marker");
        let pes_iv: [u8; 16] = pes[15..31].try_into().unwrap();
        let header_len = pes[8] as usize;
        let payload_start = 9 + header_len;
        let pes_total = 6 + u16::from_be_bytes([pes[4], pes[5]]) as usize;
        let ciphertext = &pes[payload_start..pes_total];

        let mut dec = miplay_core::safety::AudioAccessUnitCipher::new(key, pes_iv);
        let plain = dec.decrypt(ciphertext);
        assert_eq!(plain[0], 0xFF);
        assert_eq!(plain[1], 0x03);
        assert_eq!(&plain[2 + 14 + 16..], pcm_expected.as_slice());
    });

    wait_until_streaming(&engine);
    engine.push_pcm16(&pcm, 48_000, 42_000).unwrap();
    rx.join().unwrap();

    let (committed_to, last_pts, clock_now) = engine.clock_anchor();
    assert!(committed_to >= 1_000_000_000 + 250_000);
    assert_eq!(last_pts, 42_000);
    assert!(clock_now >= 1_000_000_000);
    engine.stop();
}

#[test]
fn loopback_v2_lpcm_rechunks_mismatched_frame_sizes_to_au0_config_size() {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        true,
        AudioCodecPreference::AutoPreferLowLatency,
        0,
    );
    engine.set_media_encryption_enabled(false);
    engine.start(0).unwrap();
    let ctrl_port = engine.control_port();
    let frame_au0 = vec![0x11u8; 4096];
    let half_a = vec![0x22u8; 2048];
    let half_b = vec![0x33u8; 2048];

    let rx = thread::spawn(move || {
        let m3 = "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";
        let (mut sock, mut buf, _) = handshake_capturing_initial_time_offset(ctrl_port, m3);
        sock.set_read_timeout(Some(Duration::from_millis(600))).unwrap();

        let mut ts_bytes = Vec::new();
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while std::time::Instant::now() < deadline {
            while buf.len() >= 4 && buf[0] == 0x24 {
                let len = u16::from_be_bytes([buf[2], buf[3]]) as usize;
                if buf.len() < 4 + len {
                    break;
                }
                ts_bytes.extend_from_slice(&buf[4 + 12..4 + len]);
                buf.drain(..4 + len);
            }
            let mut tmp = [0u8; 8192];
            match sock.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(_) => break,
            }
        }

        // Reassemble PES packets on audio PID 0x1100 split by PUSI.
        let mut pes_list: Vec<Vec<u8>> = Vec::new();
        let mut current: Vec<u8> = Vec::new();
        for pkt in ts_bytes.chunks_exact(188) {
            let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
            if pid != 0x1100 {
                continue;
            }
            let pusi = (pkt[1] & 0x40) != 0;
            if pusi && !current.is_empty() {
                pes_list.push(std::mem::take(&mut current));
            }
            let afc = (pkt[3] >> 4) & 0x03;
            let mut off = 4usize;
            if afc == 3 {
                off += 1 + pkt[4] as usize;
            }
            if off < 188 {
                current.extend_from_slice(&pkt[off..]);
            }
        }
        if !current.is_empty() {
            pes_list.push(current);
        }

        assert_eq!(pes_list.len(), 2, "expected exactly 2 full 4096-byte V2 LPCM AUs");
        for (idx, pes) in pes_list.iter().enumerate() {
            assert_eq!(&pes[0..4], &[0x00, 0x00, 0x01, 0xBD]);
            let hdr_len = pes[8] as usize;
            let pes_total = 6 + u16::from_be_bytes([pes[4], pes[5]]) as usize;
            let payload = &pes[9 + hdr_len..pes_total];
            assert_eq!(payload[0], 0xFF);
            if idx == 0 {
                assert_eq!(payload[1], 0x03);
                let samples_per_frame = u32::from_be_bytes(payload[12..16].try_into().unwrap());
                assert_eq!(samples_per_frame, 1024);
                let pcm_len = u32::from_be_bytes(payload[20..24].try_into().unwrap());
                assert_eq!(pcm_len, 4096);
                assert_eq!(payload[2 + 14 + 16..].len(), 4096);
            } else {
                assert_eq!(payload[1], 0x02);
                let pcm_len = u32::from_be_bytes(payload[6..10].try_into().unwrap());
                assert_eq!(pcm_len, 4096);
                let pcm = &payload[2 + 16..];
                assert_eq!(pcm.len(), 4096);
                assert!(pcm[..2048].iter().all(|&b| b == 0x22));
                assert!(pcm[2048..].iter().all(|&b| b == 0x33));
            }
        }
    });

    wait_until_streaming(&engine);
    engine.push_pcm16(&frame_au0, 48_000, 0).unwrap();
    engine.push_pcm16(&half_a, 48_000, 21_333).unwrap();
    engine.push_pcm16(&half_b, 48_000, 32_000).unwrap();
    rx.join().unwrap();
    engine.stop();
}

// ============================================================================
// Unified Playout Timeline & Gated Reanchor End-to-End Wire Loopback Tests
// ============================================================================

#[derive(Debug, Clone, Copy)]
struct CapturedWireFrame {
    wire_time_offset_us: u64,
    wire_pts_us: u64,
    source_sample: u64,
}

struct WireTimelineReceiver {
    stop: std::sync::Arc<std::sync::atomic::AtomicBool>,
    frames: std::sync::Arc<std::sync::Mutex<Vec<CapturedWireFrame>>>,
    time_offsets: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
    handle: Option<thread::JoinHandle<()>>,
}

impl WireTimelineReceiver {
    fn snapshot_frames(&self) -> Vec<CapturedWireFrame> {
        self.frames.lock().unwrap().clone()
    }

    fn wait_for_frame_count(&self, min_count: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if self.frames.lock().unwrap().len() >= min_count {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!(
            "timed out waiting for {} wire frames (got {})",
            min_count,
            self.frames.lock().unwrap().len()
        );
    }

    fn wait_for_time_offset(&self, expected: u64) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if self.time_offsets.lock().unwrap().last() == Some(&expected) {
                return;
            }
            thread::sleep(Duration::from_millis(5));
        }
        panic!(
            "timed out waiting for wire TIME_OFFSET={} (history={:?})",
            expected,
            *self.time_offsets.lock().unwrap()
        );
    }

    fn stop_and_collect(mut self) -> (Vec<CapturedWireFrame>, Vec<u64>) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
        let frames = self.frames.lock().unwrap().clone();
        let offsets = self.time_offsets.lock().unwrap().clone();
        (frames, offsets)
    }
}

impl Drop for WireTimelineReceiver {
    fn drop(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

fn decode_wire_pes_pts_90khz(b: &[u8]) -> u64 {
    (((b[0] as u64 >> 1) & 0x07) << 30)
        | ((b[1] as u64) << 22)
        | (((b[2] as u64 >> 1) & 0x7F) << 15)
        | ((b[3] as u64) << 7)
        | ((b[4] as u64 >> 1) & 0x7F)
}

fn make_tagged_adts_frame(source_sample: u64) -> [u8; 15] {
    let mut frame = [0u8; 15];
    miplay_core::mpeg_ts::write_adts_header(&mut frame, 15, 48_000).unwrap();
    frame[7..15].copy_from_slice(&source_sample.to_be_bytes());
    frame
}

fn make_tagged_v2_lpcm_frame(source_sample: u64, samples: usize) -> Vec<u8> {
    let mut pcm = vec![0u8; samples * 4];
    pcm[0..8].copy_from_slice(&source_sample.to_be_bytes());
    pcm
}

fn spawn_wire_timeline_engine(
    v2_lpcm: bool,
    initial_time_offset_us: u64,
) -> (MiPlayStreamEngine, WireTimelineReceiver) {
    let mut engine = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        v2_lpcm,
        if v2_lpcm {
            AudioCodecPreference::AutoPreferLowLatency
        } else {
            AudioCodecPreference::AacOnly
        },
        initial_time_offset_us,
    );
    if v2_lpcm {
        engine.set_media_encryption_enabled(false);
    }
    engine.start(0).unwrap();
    let port = engine.control_port();
    let m3 = if v2_lpcm {
        "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n"
    } else {
        "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n"
    };

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_rx = std::sync::Arc::clone(&stop);
    let frames = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let frames_rx = std::sync::Arc::clone(&frames);
    let time_offsets = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let offsets_rx = std::sync::Arc::clone(&time_offsets);

    let handle = thread::spawn(move || {
        let (mut sock, mut buf, initial_to) = handshake_capturing_initial_time_offset(port, m3);
        let mut active_time_offset = initial_to;
        offsets_rx.lock().unwrap().push(active_time_offset);

        sock.set_read_timeout(Some(Duration::from_millis(15))).unwrap();
        let mut tmp = [0u8; 8192];
        while !stop_rx.load(std::sync::atomic::Ordering::Acquire) {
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
                                    let pts_90k = decode_wire_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                    let wire_pts_us = (pts_90k as u128 * 1_000_000 / 90_000) as u64;
                                    let hdr_len = pkt[off + 8] as usize;
                                    let payload_off = off + 9 + hdr_len;
                                    let source_sample = if v2_lpcm {
                                        if payload_off + 2 <= 188 && pkt[payload_off] == 0xFF {
                                            let tag_off = if pkt[payload_off + 1] == 0x03 {
                                                payload_off + 2 + 14 + 16
                                            } else {
                                                payload_off + 2 + 16
                                            };
                                            if tag_off + 8 <= 188 {
                                                u64::from_be_bytes(
                                                    pkt[tag_off..tag_off + 8].try_into().unwrap(),
                                                )
                                            } else {
                                                0
                                            }
                                        } else {
                                            0
                                        }
                                    } else if payload_off + 15 <= 188 {
                                        u64::from_be_bytes(
                                            pkt[payload_off + 7..payload_off + 15].try_into().unwrap(),
                                        )
                                    } else {
                                        0
                                    };
                                    frames_rx.lock().unwrap().push(CapturedWireFrame {
                                        wire_time_offset_us: active_time_offset,
                                        wire_pts_us,
                                        source_sample,
                                    });
                                }
                            }
                        }
                    }
                    buf.drain(..4 + len);
                } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                    buf.drain(..consumed);
                    if msg.start_line.starts_with("TIME_OFFSET ") {
                        if let Some(to_str) = msg.get_header("TimeOffset") {
                            if let Ok(v) = to_str.trim().parse::<u64>() {
                                active_time_offset = v;
                                offsets_rx.lock().unwrap().push(v);
                            }
                        }
                    } else if msg.start_line.starts_with("SET_PARAMETER ") {
                        let body = String::from_utf8_lossy(&msg.body);
                        for line in body.lines() {
                            if let Some((k, v)) = line.split_once(':') {
                                if k.trim().eq_ignore_ascii_case("wfd_timeoffset") {
                                    if let Ok(parsed) = v.trim().parse::<u64>() {
                                        active_time_offset = parsed;
                                        offsets_rx.lock().unwrap().push(parsed);
                                    }
                                }
                            }
                        }
                    }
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
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut
                        || e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
    });

    wait_until_streaming(&engine);
    (
        engine,
        WireTimelineReceiver {
            stop,
            frames,
            time_offsets,
            handle: Some(handle),
        },
    )
}

#[test]
fn loopback_sync_timeline_different_prewarm_and_late_join_align_wire_playout_deadline() {
    use miplay_core::{
        MemberSyncState, MiPlayGroupSession, PlayoutAnchorResolution, SourceFrameMeta,
    };

    // Member A (AAC): starts first with TIME_OFFSET ~= mono + 250ms, pre-warm first_pts = 64_000.
    let (mut e_a, rx_a) = spawn_wire_timeline_engine(false, 250_000);
    let o_a = e_a.clock_anchor().0;
    let base_cap = o_a + 64_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e_a, 64_000).unwrap();

    // Stream 4 frames (s = 0..3072) to Member A before late joiners arrive.
    for i in 0..4u64 {
        let s = i * 1_024;
        let au = make_tagged_adts_frame(s);
        let rep = hub
            .broadcast_live_synced(
                1,
                &au,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: s,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + i * 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep.delivered, 1);
        assert!(rep.reanchor_plans.is_empty());
        rx_a.wait_for_frame_count((i + 1) as usize);
    }

    // Late joiner B (AAC): DIFFERENT TIME_OFFSET shifted +500ms ahead (forces gated reanchor)
    // AND DIFFERENT pre-warm starting point (first_pts = 213_333).
    let (mut e_b, rx_b) = spawn_wire_timeline_engine(false, o_a + 500_000);
    let plan_b = hub
        .attach_live_synced(2, 0, &e_b, 213_333)
        .unwrap()
        .expect("late joiner B with shifted TIME_OFFSET must emit gated ReanchorPlan");
    assert_eq!(plan_b.member_id, 2);
    assert_eq!(plan_b.target_pts_us, 213_333);
    assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::PendingReanchor(plan_b)));

    // Late joiner C (AAC): DIFFERENT TIME_OFFSET shifted -120ms behind (direct PTS mapping, NO reanchor!),
    // AND DIFFERENT pre-warm starting point (first_pts = 42_666).
    let (mut e_c, rx_c) = spawn_wire_timeline_engine(false, o_a - 120_000);
    assert_eq!(hub.attach_live_synced(3, 0, &e_c, 42_666).unwrap(), None);
    assert_eq!(hub.member_sync_state(3), Some(MemberSyncState::Aligned));

    // Cross-route late joiner D (V2 LPCM 48 kHz): independent route covering the same source samples!
    let (mut e_d, rx_d) = spawn_wire_timeline_engine(true, o_a - 80_000);
    assert_eq!(hub.attach_live_synced(4, 0, &e_d, 20_000).unwrap(), None);

    // While B is gated (PendingReanchor), broadcast frames 4 & 5:
    // A & C receive uninterrupted; B MUST receive 0 stale-offset frames!
    for i in 4..6u64 {
        let s = i * 1_024;
        let au = make_tagged_adts_frame(s);
        let rep = hub
            .broadcast_live_synced(
                1,
                &au,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: s,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + i * 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep.delivered, 2, "A and C must stay uninterrupted while B is gated");
        assert_eq!(rep.suppressed_gated, 1, "B must stay gated");
        assert!(rep.reanchor_plans.is_empty(), "must not spam duplicate plans while B is in flight");
        rx_a.wait_for_frame_count((i + 1) as usize);
        rx_c.wait_for_frame_count((i - 3) as usize);
    }
    assert_eq!(rx_b.snapshot_frames().len(), 0, "no stale-offset frames may leak to gated B");

    // Host performs RTSP TIME_OFFSET update OUTSIDE the group lock, awaits real 200 OK ACK, then confirms!
    e_b.update_time_offset_us(plan_b.required_time_offset_us).unwrap();
    rx_b.wait_for_time_offset(plan_b.required_time_offset_us);
    let acked_b = e_b
        .wait_for_time_offset_ack(plan_b.base_commit_seq, Duration::from_secs(2))
        .unwrap();
    assert_eq!(acked_b, plan_b.required_time_offset_us);
    hub.confirm_member_reanchor(2, plan_b.generation, plan_b.required_time_offset_us)
        .unwrap();
    assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Aligned));

    // Now broadcast frames 6, 7, 8 on AAC route AND on cross-route V2 LPCM route for identical `s`.
    for i in 6..9u64 {
        let s = i * 1_024;
        let meta = SourceFrameMeta {
            source_epoch: 1,
            first_sample: s,
            sample_count: 1_024,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + i * 21_333),
        };
        let au = make_tagged_adts_frame(s);
        let rep_aac = hub.broadcast_live_synced(1, &au, meta, false).unwrap();
        assert_eq!(rep_aac.delivered, 3);
        assert_eq!(rep_aac.suppressed_gated, 0);

        let pcm = make_tagged_v2_lpcm_frame(s, 1_024);
        let rep_lpcm = hub.broadcast_live_synced(4, &pcm, meta, false).unwrap();
        assert_eq!(rep_lpcm.delivered, 1);
        rx_a.wait_for_frame_count((i + 1) as usize);
        rx_b.wait_for_frame_count((i - 5) as usize);
        rx_c.wait_for_frame_count((i - 3) as usize);
        rx_d.wait_for_frame_count((i - 5) as usize);
    }

    // Check timeline resolution reports Active for latest frame.
    let latest_t = hub.timeline().latest().unwrap().target_playout_us;
    assert!(matches!(
        hub.resolve_playout_anchor(latest_t, 0),
        PlayoutAnchorResolution::Active(_)
    ));

    hub.stop_all();
    let (fa, _) = rx_a.stop_and_collect();
    let (fb, _) = rx_b.stop_and_collect();
    let (fc, _) = rx_c.stop_and_collect();
    let (fd, _) = rx_d.stop_and_collect();
    e_a.stop();
    e_b.stop();
    e_c.stop();
    e_d.stop();

    // Verify Member A's wire PTS stayed continuous across the whole stream (9 frames, no rewind).
    assert_eq!(fa.len(), 9);
    for w in fa.windows(2) {
        assert!(w[1].wire_pts_us > w[0].wire_pts_us);
    }

    // Verify all 4 members share identical physical playout deadline `O_i + P_i(s)` within <= 100 us
    // despite having DIFFERENT `TIME_OFFSET` and DIFFERENT `PTS`!
    for s in [6 * 1_024u64, 7 * 1_024, 8 * 1_024] {
        let a = fa.iter().find(|f| f.source_sample == s).expect("A missing sample");
        let b = fb.iter().find(|f| f.source_sample == s).expect("B missing sample");
        let c = fc.iter().find(|f| f.source_sample == s).expect("C missing sample");
        let d = fd.iter().find(|f| f.source_sample == s).expect("D missing sample");

        // Prove members do NOT require equal TIME_OFFSET or equal PTS!
        assert_ne!(a.wire_time_offset_us, b.wire_time_offset_us);
        assert_ne!(a.wire_time_offset_us, c.wire_time_offset_us);
        assert_ne!(a.wire_pts_us, b.wire_pts_us);
        assert_ne!(a.wire_pts_us, c.wire_pts_us);

        let da = a.wire_time_offset_us + a.wire_pts_us;
        let db = b.wire_time_offset_us + b.wire_pts_us;
        let dc = c.wire_time_offset_us + c.wire_pts_us;
        let dd = d.wire_time_offset_us + d.wire_pts_us;

        assert!(da.abs_diff(db) <= 20, "A vs B deadline mismatch at s={s}: {da} vs {db}");
        assert!(da.abs_diff(dc) <= 20, "A vs C deadline mismatch at s={s}: {da} vs {dc}");
        assert!(da.abs_diff(dd) <= 20, "A vs D (cross-route V2 LPCM) mismatch at s={s}: {da} vs {dd}");
    }
}

#[test]
fn loopback_sync_timeline_pause_resume_gated_reanchor_and_failed_rollback() {
    use miplay_core::{MemberSyncState, MiPlayGroupSession, SourceFrameMeta};

    let (mut e_a, rx_a) = spawn_wire_timeline_engine(false, 250_000);
    let (mut e_b, rx_b) = spawn_wire_timeline_engine(false, 250_000);
    let o_a = e_a.clock_anchor().0;
    let o_b = e_b.clock_anchor().0;
    let base_cap = o_a.max(o_b) + 64_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e_a, 64_000).unwrap();
    hub.attach_live(2, 0, &e_b, 64_000).unwrap();

    // Broadcast 3 initial frames to both A and B.
    for i in 0..3u64 {
        let s = i * 1_024;
        let au = make_tagged_adts_frame(s);
        let rep = hub
            .broadcast_live_synced(
                1,
                &au,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: s,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + i * 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep.delivered, 2);
        rx_a.wait_for_frame_count((i + 1) as usize);
        rx_b.wait_for_frame_count((i + 1) as usize);
    }

    // Pause ONLY Member B while A keeps playing.
    e_b.pause().unwrap();
    for i in 3..6u64 {
        let s = i * 1_024;
        let au = make_tagged_adts_frame(s);
        let rep = hub
            .broadcast_live_synced(
                1,
                &au,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: s,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + i * 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep.delivered, 1, "only A should receive while B is paused");
        rx_a.wait_for_frame_count((i + 1) as usize);
    }
    assert_eq!(rx_b.snapshot_frames().len(), 3, "paused B must receive 0 frames");

    // Sleep 260ms so real monotonic_us() advances past T(6) - next_pts_B, ensuring
    // engine_b.resume() sends a shifted wfd_timeoffset that forces gated reanchor!
    thread::sleep(Duration::from_millis(260));
    let seq_before_resume = e_b.time_offset_commit_seq();
    e_b.resume().unwrap();
    let resumed_offset = e_b
        .wait_for_time_offset_ack(seq_before_resume, Duration::from_secs(2))
        .unwrap();
    rx_b.wait_for_time_offset(resumed_offset);

    // Frame 6: Core observes B's updated committed_time_offset_us from MediaSender, sees it would
    // rewind PTS below next_pts_B, and gates B with a ReanchorPlan (0 stale-offset frames leaked!).
    let au6 = make_tagged_adts_frame(6 * 1_024);
    let rep6 = hub
        .broadcast_live_synced(
            1,
            &au6,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 6 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 6 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep6.delivered, 1);
    assert_eq!(rep6.suppressed_gated, 1);
    assert_eq!(rep6.reanchor_plans.len(), 1);
    let plan1 = rep6.reanchor_plans[0];
    assert_eq!(plan1.member_id, 2);

    // Simulate failed RTSP control I/O -> abort reanchor -> B stays safely suppressed, A unaffected!
    hub.abort_member_reanchor(2, plan1.generation).unwrap();
    assert_eq!(
        hub.member_sync_state(2),
        Some(MemberSyncState::ReanchorFailed { last_generation: plan1.generation })
    );
    let au7 = make_tagged_adts_frame(7 * 1_024);
    let rep7 = hub
        .broadcast_live_synced(
            1,
            &au7,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 7 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 7 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep7.delivered, 1);
    assert_eq!(rep7.suppressed_gated, 1);
    rx_a.wait_for_frame_count(8);
    assert_eq!(rx_b.snapshot_frames().len(), 3, "aborted B must remain safely suppressed");

    // Now recover B: retry alignment -> get fresh plan2 (higher generation) -> apply + confirm!
    hub.retry_member_alignment(2).unwrap();
    let plan2 = hub
        .plan_member_alignment(2)
        .unwrap()
        .expect("retried B must produce fresh ReanchorPlan");
    assert!(plan2.generation > plan1.generation);
    e_b.update_time_offset_us(plan2.required_time_offset_us).unwrap();
    rx_b.wait_for_time_offset(plan2.required_time_offset_us);
    let acked_b2 = e_b
        .wait_for_time_offset_ack(plan2.base_commit_seq, Duration::from_secs(2))
        .unwrap();
    assert_eq!(acked_b2, plan2.required_time_offset_us);
    hub.confirm_member_reanchor(2, plan2.generation, plan2.required_time_offset_us)
        .unwrap();

    // Post-confirm frames 8 & 9 align cleanly on wire with A!
    for i in 8..10u64 {
        let s = i * 1_024;
        let au = make_tagged_adts_frame(s);
        let rep = hub
            .broadcast_live_synced(
                1,
                &au,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: s,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + i * 21_333),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep.delivered, 2);
    }
    rx_a.wait_for_frame_count(10);
    rx_b.wait_for_frame_count(5);

    hub.stop_all();
    let (fa, _) = rx_a.stop_and_collect();
    let (fb, _) = rx_b.stop_and_collect();
    e_a.stop();
    e_b.stop();

    // Zero frames on B ever carried the stale intermediate resumed_offset!
    assert!(
        fb.iter().all(|f| f.wire_time_offset_us != resumed_offset),
        "stale resumed TIME_OFFSET leaked into media frame: {fb:?}"
    );
    // B's wire PTS never rewound across pause/resume/reanchor!
    for w in fb.windows(2) {
        assert!(w[1].wire_pts_us >= w[0].wire_pts_us, "B PTS rewound: {:?} -> {:?}", w[0], w[1]);
    }
    // Post-confirm frames match A's physical deadline within <= 20 us.
    for s in [8 * 1_024u64, 9 * 1_024] {
        let a = fa.iter().find(|f| f.source_sample == s).unwrap();
        let b = fb.iter().find(|f| f.source_sample == s).unwrap();
        let da = a.wire_time_offset_us + a.wire_pts_us;
        let db = b.wire_time_offset_us + b.wire_pts_us;
        assert!(da.abs_diff(db) <= 20, "post-resume deadline mismatch at s={s}: {da} vs {db}");
    }
}

#[test]
fn loopback_sync_timeline_primary_failover_monotonic_and_continuous() {
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta, SyncDropReason};

    let (mut e1, rx1) = spawn_wire_timeline_engine(false, 250_000);
    let (mut e2, rx2) = spawn_wire_timeline_engine(false, 250_000);
    let (mut e3, rx3) = spawn_wire_timeline_engine(false, 250_000);

    let max_o = e1.clock_anchor().0.max(e2.clock_anchor().0).max(e3.clock_anchor().0);
    let base_cap = max_o + 80_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e1, 64_000).unwrap();
    hub.attach_live(2, 0, &e2, 64_000).unwrap();
    hub.attach_live(3, 0, &e3, 64_000).unwrap();

    // Primary (1) broadcasts frames 0, 1, 2 (covering [0, 3072)).
    for i in 0..3u64 {
        let s = i * 1_024;
        let au = make_tagged_adts_frame(s);
        let meta = SourceFrameMeta {
            source_epoch: 1,
            first_sample: s,
            sample_count: 1_024,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + i * 21_333),
        };
        let rep = hub.broadcast_live_synced(1, &au, meta, false).unwrap();
        assert_eq!(rep.delivered, 3);
        // Hot backup (2) is suppressed while primary is active.
        let sup = hub.broadcast_live_synced(2, &au, meta, false).unwrap();
        assert_eq!(sup.delivered, 0);
        assert_eq!(sup.dropped_reason, Some(SyncDropReason::BackupSuppressed));
        rx2.wait_for_frame_count((i + 1) as usize);
        rx3.wait_for_frame_count((i + 1) as usize);
    }

    // Primary disconnects/detaches -> out-of-lock writer join.
    let w1 = hub.take_live_writer(1).unwrap();
    w1.join().unwrap();

    // Backup attempts stale/overlapping intervals before monotonic boundary 3072 -> ALL dropped!
    for stale_s in [1_024u64, 2_048, 2_560] {
        let au = make_tagged_adts_frame(stale_s);
        let rep = hub
            .broadcast_live_synced(
                2,
                &au,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: stale_s,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(base_cap + 64_000),
                },
                false,
            )
            .unwrap();
        assert_eq!(rep.delivered, 0);
        assert_eq!(rep.dropped_reason, Some(SyncDropReason::OverlappingOrStaleInterval));
    }

    // Backup takes over cleanly at exact monotonic boundary s = 3072 (gap == 0).
    let au3 = make_tagged_adts_frame(3_072);
    let rep3 = hub
        .broadcast_live_synced(
            2,
            &au3,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 3_072,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 64_000),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep3.delivered, 2);
    assert_eq!(rep3.gap_samples, 0);

    // Backup then experiences a real 1024-sample gap -> submits s = 5120 (gap == 1024, NOT masked!).
    let au5 = make_tagged_adts_frame(5_120);
    let rep5 = hub
        .broadcast_live_synced(
            2,
            &au5,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 5_120,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 106_666),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep5.delivered, 2);
    assert_eq!(rep5.gap_samples, 1_024);

    rx3.wait_for_frame_count(5);
    rx2.wait_for_frame_count(5);

    hub.stop_all();
    let _ = rx1.stop_and_collect();
    let (f2, _) = rx2.stop_and_collect();
    let (f3, _) = rx3.stop_and_collect();
    e1.stop();
    e2.stop();
    e3.stop();

    assert_eq!(
        f3.iter().map(|f| f.source_sample).collect::<Vec<_>>(),
        vec![0, 1_024, 2_048, 3_072, 5_120]
    );
    // Exact continuous playout across failover boundary (2048 -> 3072 = 21_334 us)
    // and exact unmasked gap (3072 -> 5120 = 42_667 us).
    let d_2048 = f3[2].wire_time_offset_us + f3[2].wire_pts_us;
    let d_3072 = f3[3].wire_time_offset_us + f3[3].wire_pts_us;
    let d_5120 = f3[4].wire_time_offset_us + f3[4].wire_pts_us;
    assert!((d_3072 - d_2048).abs_diff(21_333) <= 20);
    assert!((d_5120 - d_3072).abs_diff(42_667) <= 20);
    // Backup (2) and Listener (3) stayed mutually aligned throughout failover.
    for (a, b) in f2.iter().zip(f3.iter()) {
        assert_eq!(a.source_sample, b.source_sample);
        let da = a.wire_time_offset_us + a.wire_pts_us;
        let db = b.wire_time_offset_us + b.wire_pts_us;
        assert!(da.abs_diff(db) <= 20);
    }
}

#[test]
fn loopback_zero_ms_passthrough_regression_unchanged() {
    use miplay_core::{
        MemberSyncState, MiPlayGroupSession, PlayoutAnchorResolution, SourceFrameMeta,
    };

    let (mut e1, rx1) = spawn_wire_timeline_engine(false, 0);
    let (mut e2, rx2) = spawn_wire_timeline_engine(false, 0);

    let mut hub = MiPlayGroupSession::default();
    assert!(!hub.is_sync_timeline_enabled());
    // Explicitly configuring 0 ms keeps unsynchronized direct pass-through.
    hub.enable_sync_timeline(0);
    assert!(!hub.is_sync_timeline_enabled());
    assert_eq!(
        hub.resolve_playout_anchor(1_000_000_000, 0),
        PlayoutAnchorResolution::Unsynchronized
    );

    assert_eq!(hub.attach_live_synced(1, 0, &e1, 64_000).unwrap(), None);
    assert_eq!(hub.attach_live_synced(2, 0, &e2, 96_000).unwrap(), None);
    assert_eq!(hub.member_sync_state(1), Some(MemberSyncState::Unsynchronized));
    assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Unsynchronized));

    // Legacy broadcast_live works untouched.
    let au0 = make_tagged_adts_frame(0);
    assert_eq!(hub.broadcast_live(1, &au0, 0, 1_024, false), Ok(2));

    // broadcast_live_synced with 0 ms delay passes directly through without gating or reanchor plans.
    let au1 = make_tagged_adts_frame(1_024);
    let rep = hub
        .broadcast_live_synced(
            1,
            &au1,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: None,
            },
            false,
        )
        .unwrap();
    assert_eq!(rep.delivered, 2);
    assert_eq!(rep.suppressed_gated, 0);
    assert!(rep.reanchor_plans.is_empty());
    assert!(rep.timeline_anchor.is_none());
    assert_eq!(
        hub.resolve_playout_anchor(1_000_000_000, 0),
        PlayoutAnchorResolution::Unsynchronized
    );

    rx1.wait_for_frame_count(2);
    rx2.wait_for_frame_count(2);

    hub.stop_all();
    let (f1, _) = rx1.stop_and_collect();
    let (f2, _) = rx2.stop_and_collect();
    e1.stop();
    e2.stop();

    assert_eq!(f1[0].wire_time_offset_us, 0);
    assert_eq!(f2[0].wire_time_offset_us, 0);
    assert!(f1[0].wire_pts_us.abs_diff(64_000) <= 20);
    assert!(f2[0].wire_pts_us.abs_diff(96_000) <= 20);
    assert!(f1[1].wire_pts_us > f1[0].wire_pts_us);
    assert!(f2[1].wire_pts_us > f2[0].wire_pts_us);
}

#[test]
fn loopback_sync_timeline_standard_wfd_lpcm_and_v2_rechunk_preserve_wire_playout_deadline() {
    // [F1] regression:
    // 1. Standard WFD LPCM (non-V2, 320..=1920B chunking) with non-zero pre-warm PTS, late join,
    //    and a dropped/gap frame preserves `O + P_wire ≈ T(s)` on EVERY emitted chunk (never
    //    overwritten by `wfd_lpcm_samples_sent`) and updates `member_last_pts_us` to match chunks.
    // 2. V2 LPCM mismatched-size rechunking (4096B AU0 followed by 2048B half-frames) preserves
    //    `O + P_wire ≈ T(s)` on both MPEG-TS PES PTS and V2 header `pts_us`.
    // 3. LPCM byte-length vs `meta.sample_count` mismatch is rejected cleanly.
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta};

    // Helper: spawn a standard (non-V2) WFD LPCM engine + wire PES PTS collector.
    let spawn_std_wfd_lpcm = |initial_to: u64| -> (
        MiPlayStreamEngine,
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::sync::Arc<std::sync::Mutex<Vec<(u64, u64)>>>,
        thread::JoinHandle<()>,
    ) {
        let mut eng = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            false,
            AudioCodecPreference::LpcmPreferred,
            initial_to,
        );
        eng.start(0).unwrap();
        let port = eng.control_port();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_rx = std::sync::Arc::clone(&stop);
        let chunks = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(u64, u64)>::new()));
        let chunks_rx = std::sync::Arc::clone(&chunks);
        let m3 = "wfd_audio_codecs: LPCM 00000002 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

        let h = thread::spawn(move || {
            let (mut sock, mut buf, initial_wire_to) = handshake_capturing_initial_time_offset(port, m3);
            let mut active_to = initial_wire_to;
            sock.set_read_timeout(Some(Duration::from_millis(15))).unwrap();
            let mut tmp = [0u8; 8192];
            while !stop_rx.load(std::sync::atomic::Ordering::Acquire) {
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
                                        let pts_90k = decode_wire_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                        let wire_pts_us =
                                            (pts_90k as u128 * 1_000_000 / 90_000) as u64;
                                        chunks_rx.lock().unwrap().push((active_to, wire_pts_us));
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if msg.start_line.starts_with("TIME_OFFSET ") {
                            if let Some(v) = msg.get_header("TimeOffset").and_then(|s| s.trim().parse::<u64>().ok()) {
                                active_to = v;
                            }
                        }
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
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut
                            || e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });
        wait_until_streaming(&eng);
        (eng, stop, chunks, h)
    };

    let (mut e_wfd, stop_wfd, chunks_wfd, h_wfd) = spawn_std_wfd_lpcm(250_000);
    let o_wfd = e_wfd.clock_anchor().0;
    // Non-zero pre-warm tail (213_333 us) on standard WFD LPCM!
    let base_cap = o_wfd + 213_333 - 250_000;

    // Also attach a V2 LPCM engine on a separate route to test mismatched-size rechunking!
    let (mut e_v2, rx_v2) = spawn_wire_timeline_engine(true, o_wfd - 40_000);

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e_wfd, 213_333).unwrap();
    hub.attach_live(2, 0, &e_v2, 64_000).unwrap();

    // LPCM byte/sample mismatch must be rejected cleanly.
    assert!(hub
        .broadcast_live_synced(
            1,
            &vec![0u8; 4_096],
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 0,
                sample_count: 512, // mismatch: 4096 bytes = 1024 stereo 16-bit samples!
                source_rate: 48_000,
                capture_clock_us: Some(base_cap),
            },
            false,
        )
        .is_err());

    // Frame 0 on standard WFD LPCM: 4096 bytes (1024 samples) splits into 1920B (480 samples) +
    // 1920B (480 samples) + 256B remainder (64 samples).
    let pcm_1024 = vec![0x11u8; 4_096];
    let rep0 = hub
        .broadcast_live_synced(
            1,
            &pcm_1024,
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

    let wait_wfd = |min_chunks: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while chunks_wfd.lock().unwrap().len() < min_chunks && Instant::now() < dl {
            thread::sleep(Duration::from_millis(5));
        }
        assert!(chunks_wfd.lock().unwrap().len() >= min_chunks);
    };
    wait_wfd(2);

    // Simulate a gap / dropped frame: jump directly to s = 3072 (skipping [1024, 3072), 42.67ms gap!).
    // Stale 256B pre-gap remainder MUST be flushed so post-gap chunk starts at EXACT T(3072)!
    let rep_gap = hub
        .broadcast_live_synced(
            1,
            &pcm_1024,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 3_072,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 64_000),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep_gap.delivered, 1);
    assert_eq!(rep_gap.gap_samples, 2_048);
    wait_wfd(4);

    // Check `member_last_pts_us` matches the actually emitted second chunk of frame_gap (s = 3072 + 480 = 3552).
    let expected_t_3552 = hub.timeline().target_playout_us_for_sample(3_552).unwrap();
    assert_eq!(hub.member_last_pts_us(1), Some(expected_t_3552 - o_wfd));

    // Now test V2 LPCM mismatched-size rechunking:
    // AU 0 = 4096B (1024 samples at s = 0), then half_a = 2048B (512 samples at s = 1024),
    // half_b = 2048B (512 samples at s = 1536) -> combined AU 1 must carry T(1024)!
    let v2_au0 = make_tagged_v2_lpcm_frame(0, 1_024);
    hub.broadcast_live_synced(
        2,
        &v2_au0,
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
    rx_v2.wait_for_frame_count(1);

    let v2_half_a = make_tagged_v2_lpcm_frame(1_024, 512);
    let v2_half_b = make_tagged_v2_lpcm_frame(1_536, 512);
    hub.broadcast_live_synced(
        2,
        &v2_half_a,
        SourceFrameMeta {
            source_epoch: 1,
            first_sample: 1_024,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 21_333),
        },
        false,
    )
    .unwrap();
    hub.broadcast_live_synced(
        2,
        &v2_half_b,
        SourceFrameMeta {
            source_epoch: 1,
            first_sample: 1_536,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 32_000),
        },
        false,
    )
    .unwrap();
    rx_v2.wait_for_frame_count(2);

    let t0 = hub.timeline().target_playout_us_for_sample(0).unwrap();
    let t480 = hub.timeline().target_playout_us_for_sample(480).unwrap();
    let t1024 = hub.timeline().target_playout_us_for_sample(1_024).unwrap();
    let t3072 = hub.timeline().target_playout_us_for_sample(3_072).unwrap();
    let t3552 = hub.timeline().target_playout_us_for_sample(3_552).unwrap();

    hub.stop_all();
    stop_wfd.store(true, std::sync::atomic::Ordering::Release);
    h_wfd.join().unwrap();
    let wfd_got = chunks_wfd.lock().unwrap().clone();
    let (v2_got, _) = rx_v2.stop_and_collect();
    e_wfd.stop();
    e_v2.stop();

    // Verify ALL 4 Standard WFD LPCM wire chunks match exact T(s) within <= 20 us!
    assert_eq!(wfd_got.len(), 4);
    for (idx, ((wire_to, wire_pts), expected_t)) in
        wfd_got.iter().zip([t0, t480, t3072, t3552]).enumerate()
    {
        let deadline = wire_to + wire_pts;
        assert!(
            deadline.abs_diff(expected_t) <= 20,
            "WFD LPCM chunk {idx}: wire O+P={deadline} vs T(s)={expected_t}"
        );
    }

    // Verify V2 LPCM rechunked AU 0 (s=0) and AU 1 (merged half_a+half_b at s=1024) match T(s)!
    assert_eq!(v2_got.len(), 2);
    assert_eq!(v2_got[0].source_sample, 0);
    assert_eq!(v2_got[1].source_sample, 1_024);
    assert!((v2_got[0].wire_time_offset_us + v2_got[0].wire_pts_us).abs_diff(t0) <= 20);
    assert!((v2_got[1].wire_time_offset_us + v2_got[1].wire_pts_us).abs_diff(t1024) <= 20);
}

#[test]
fn loopback_sync_timeline_delayed_ack_nack_and_resume_ack_gate_media() {
    // [F2] + [F5] + [F13] regression:
    // 1. Non-blocking controlled-ACK virtual receiver keeps reading RTP/PES continuously even while
    //    holding back RTSP ACKs, so wire-frame suppression during pending ACK is verified directly!
    // 2. Delayed runtime TIME_OFFSET 200 OK ACK: while ACK is in flight, `confirm_member_reanchor`
    //    and `sync_member_time_offset` MUST reject, healthy members advance continuously on wire,
    //    and the gated member receives ZERO wire frames. Once 200 OK arrives, `commit_seq` advances
    //    and `confirm_member_reanchor` succeeds.
    // 3. `resume()` `SET_PARAMETER PLAY (wfd_timeoffset)` NACK (455) MUST NOT commit `resume_offset`,
    //    MUST gate/suppress media dispatch (0 wire frames while healthy member keeps playing),
    //    and MUST emit a fresh ReanchorPlan that recovers cleanly on `200 OK`.
    // 4. Runtime TIME_OFFSET NACK (400 Bad Request): `committed_time_offset_us` and `commit_seq`
    //    stay untouched, `confirm_member_reanchor` is rejected, engine transitions to Error.
    use miplay_core::{MemberSyncState, MiPlayGroupSession, SourceFrameMeta};
    use std::collections::VecDeque;

    let spawn_controlled_ack_aac = |initial_to: u64,
                                    ack_gate: std::sync::mpsc::Receiver<&'static str>|
     -> (
        MiPlayStreamEngine,
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::sync::Arc<std::sync::Mutex<Vec<(u64, u64)>>>,
        thread::JoinHandle<()>,
    ) {
        let mut eng = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            false,
            AudioCodecPreference::AacOnly,
            initial_to,
        );
        eng.start(0).unwrap();
        let port = eng.control_port();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_rx = std::sync::Arc::clone(&stop);
        let wire_frames = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(u64, u64)>::new()));
        let wire_frames_rx = std::sync::Arc::clone(&wire_frames);
        let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

        let h = thread::spawn(move || {
            let (mut sock, mut buf, initial_wire_to) = handshake_capturing_initial_time_offset(port, m3);
            let mut active_to = initial_wire_to;
            let mut pending_acks: VecDeque<(u32, Option<u64>)> = VecDeque::new();
            sock.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
            let mut tmp = [0u8; 4096];
            while !stop_rx.load(std::sync::atomic::Ordering::Acquire) {
                // Non-blocking release of any gated RTSP responses so the TCP read loop NEVER stalls!
                while let Some(&(cseq, maybe_to)) = pending_acks.front() {
                    match ack_gate.try_recv() {
                        Ok(status) => {
                            pending_acks.pop_front();
                            if status.starts_with("200") {
                                if let Some(to) = maybe_to {
                                    active_to = to;
                                }
                            }
                            let resp = format!("RTSP/1.0 {}\r\nCSeq: {}\r\n\r\n", status, cseq);
                            let _ = sock.write_all(resp.as_bytes());
                        }
                        Err(_) => break,
                    }
                }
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
                                        let pts_90k = decode_wire_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                        wire_frames_rx.lock().unwrap().push((
                                            active_to,
                                            (pts_90k as u128 * 1_000_000 / 90_000) as u64,
                                        ));
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if let Some(cseq) = msg.cseq() {
                            let body_str = String::from_utf8_lossy(&msg.body);
                            let is_gated_req = msg.start_line.starts_with("TIME_OFFSET ")
                                || (msg.start_line.starts_with("SET_PARAMETER ")
                                    && body_str.contains("wfd_trigger_method: PLAY"));
                            let req_to = if msg.start_line.starts_with("TIME_OFFSET ") {
                                msg.get_header("TimeOffset")
                                    .and_then(|s| s.trim().parse::<u64>().ok())
                            } else {
                                body_str.lines().find_map(|line| {
                                    let (k, v) = line.split_once(':')?;
                                    if k.trim().eq_ignore_ascii_case("wfd_timeoffset") {
                                        v.trim().parse::<u64>().ok()
                                    } else {
                                        None
                                    }
                                })
                            };
                            if is_gated_req {
                                pending_acks.push_back((cseq, req_to));
                            } else {
                                let resp = format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", cseq);
                                let _ = sock.write_all(resp.as_bytes());
                            }
                        }
                    } else {
                        break;
                    }
                }
                match sock.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    Err(ref e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut
                            || e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });
        wait_until_streaming(&eng);
        (eng, stop, wire_frames, h)
    };

    // Part 1: Delayed 200 OK ACK must block premature confirm AND suppress wire media while healthy
    // primary continues advancing uninterrupted.
    let (ack_tx1, ack_rx1) = std::sync::mpsc::channel();
    let (mut e_primary, rx_p) = spawn_wire_timeline_engine(false, 250_000);
    let (mut e_late, stop_l, frames_l, h_l) = spawn_controlled_ack_aac(0, ack_rx1);
    let o_p = e_primary.clock_anchor().0;
    let base_cap = o_p + 64_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e_primary, 64_000).unwrap();
    hub.attach_live(2, 0, &e_late, 64_000).unwrap();

    let au0 = make_tagged_adts_frame(0);
    let rep0 = hub
        .broadcast_live_synced(
            1,
            &au0,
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
    rx_p.wait_for_frame_count(1);
    let plan = rep0.reanchor_plans[0];
    assert_eq!(plan.base_commit_seq, e_late.time_offset_commit_seq());

    // Write TIME_OFFSET to TCP while virtual receiver holds back the 200 OK ACK!
    e_late.update_time_offset_us(plan.required_time_offset_us).unwrap();
    assert!(e_late.is_time_offset_pending());
    assert_eq!(e_late.clock_anchor().0, 0, "must NOT optimistically commit before 200 OK ACK");
    assert_eq!(e_late.time_offset_commit_seq(), plan.base_commit_seq);
    assert!(
        hub.confirm_member_reanchor(2, plan.generation, plan.required_time_offset_us)
            .is_err(),
        "confirm MUST reject before receiver 200 OK ACK"
    );
    assert!(
        hub.sync_member_time_offset(2, plan.required_time_offset_us).is_err(),
        "sync_member_time_offset MUST reject while ACK is pending"
    );

    // Broadcast 2 real frames during the delayed ACK window: primary advances on wire, late receives 0!
    for i in 1..=2u64 {
        let au = make_tagged_adts_frame(i * 1_024);
        let rep = hub
            .broadcast_live_synced(
                1,
                &au,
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
        assert_eq!(rep.delivered, 1);
        assert_eq!(rep.suppressed_gated, 1);
        rx_p.wait_for_frame_count((i + 1) as usize);
    }
    assert_eq!(
        frames_l.lock().unwrap().len(),
        0,
        "gated member must receive ZERO wire frames while TIME_OFFSET ACK is delayed"
    );

    // Release 200 OK ACK -> commit_seq advances -> confirm succeeds!
    ack_tx1.send("200 OK").unwrap();
    let confirmed_o = e_late
        .wait_for_time_offset_ack(plan.base_commit_seq, Duration::from_secs(2))
        .unwrap();
    assert_eq!(confirmed_o, plan.required_time_offset_us);
    assert!(e_late.time_offset_commit_seq() > plan.base_commit_seq);
    hub.confirm_member_reanchor(2, plan.generation, plan.required_time_offset_us)
        .unwrap();
    assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Aligned));

    // Broadcast frame 3: both primary and late receive it on wire!
    let au3 = make_tagged_adts_frame(3 * 1_024);
    let rep3 = hub
        .broadcast_live_synced(
            1,
            &au3,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 3 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 3 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep3.delivered, 2);
    rx_p.wait_for_frame_count(4);
    let dl_l1 = Instant::now() + Duration::from_secs(2);
    while frames_l.lock().unwrap().is_empty() && Instant::now() < dl_l1 {
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(frames_l.lock().unwrap().len(), 1);

    // Part 2 ([F5]): `resume()` PLAY trigger NACK (455) must NOT commit `resume_offset` AND must
    // gate/suppress media dispatch on wire while healthy primary keeps playing!
    let seq_before_nack = e_late.time_offset_commit_seq();
    let offset_before_nack = e_late.clock_anchor().0;
    e_late.pause().unwrap();
    e_late.set_playback_delay_us(250_000).unwrap();
    ack_tx1.send("200 OK").unwrap();
    let _ = e_late
        .wait_for_time_offset_ack(seq_before_nack, Duration::from_secs(2))
        .unwrap();
    let seq_after_delay = e_late.time_offset_commit_seq();
    let offset_after_delay = e_late.clock_anchor().0;
    assert_ne!(offset_before_nack, 0);

    // Resume -> receiver replies 455 (NACK) to SET_PARAMETER PLAY!
    // Resume -> receiver replies 455 (NACK) to SET_PARAMETER PLAY (with wfd_timeoffset)!
    e_late.resume().unwrap();
    assert!(e_late.is_time_offset_pending());
    assert!(e_late.is_play_pending());
    ack_tx1.send("455 Method Not Valid").unwrap();
    let dl = Instant::now() + Duration::from_secs(2);
    while (e_late.is_time_offset_pending() || e_late.is_play_pending()) && Instant::now() < dl {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(
        e_late.is_play_rejected(),
        "455 PLAY NACK must set play_rejected=true"
    );
    assert_eq!(
        e_late.time_offset_commit_seq(),
        seq_after_delay,
        "NACKed PLAY trigger must NOT increment commit_seq"
    );
    assert_eq!(
        e_late.clock_anchor().0,
        offset_after_delay,
        "NACKed PLAY trigger must NOT overwrite committed_time_offset_us"
    );

    // Broadcast frames 4 & 5 after 455 PLAY NACK: primary advances, `e_late` MUST be gated
    // (0 wire frames) and `plan_member_alignment` refuses until PLAY is actually accepted!
    let au4 = make_tagged_adts_frame(4 * 1_024);
    let rep4 = hub
        .broadcast_live_synced(
            1,
            &au4,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 4 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 4 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep4.delivered, 1);
    assert_eq!(rep4.suppressed_gated, 1);
    assert!(rep4.reanchor_plans.is_empty());
    assert!(hub.plan_member_alignment(2).is_err());
    rx_p.wait_for_frame_count(5);

    // [F5] Critical gate check: a standalone `TIME_OFFSET 200 OK` WITHOUT a real `PLAY 200 OK`
    // MUST NOT clear `play_rejected` or resume media dispatch!
    let seq_before_standalone = e_late.time_offset_commit_seq();
    e_late.update_time_offset_us(offset_after_delay + 5_000).unwrap();
    ack_tx1.send("200 OK").unwrap();
    let _ = e_late
        .wait_for_time_offset_ack(seq_before_standalone, Duration::from_secs(2))
        .unwrap();
    assert!(
        e_late.is_play_rejected(),
        "standalone TIME_OFFSET 200 OK must NEVER clear play_rejected"
    );

    let au5 = make_tagged_adts_frame(5 * 1_024);
    let rep5 = hub
        .broadcast_live_synced(
            1,
            &au5,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 5 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 5 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep5.delivered, 1);
    assert_eq!(rep5.suppressed_gated, 1);
    rx_p.wait_for_frame_count(6);
    assert_eq!(
        frames_l.lock().unwrap().len(),
        1,
        "455 PLAY-NACKed member must receive ZERO wire frames until a real PLAY 200 OK"
    );

    // Now recover PLAY via a real `resume()` -> `PLAY 200 OK`, then align/reanchor if needed!
    let play_seq_rec = e_late.play_ack_seq();
    e_late.resume().unwrap();
    ack_tx1.send("200 OK").unwrap();
    e_late
        .wait_for_play_ack(play_seq_rec, Duration::from_secs(2))
        .unwrap();
    assert!(!e_late.is_play_rejected());
    if let Some(recover_plan) = hub.plan_member_alignment(2).unwrap() {
        e_late
            .update_time_offset_us(recover_plan.required_time_offset_us)
            .unwrap();
        ack_tx1.send("200 OK").unwrap();
        let rec_o = e_late
            .wait_for_time_offset_ack(recover_plan.base_commit_seq, Duration::from_secs(2))
            .unwrap();
        assert_eq!(rec_o, recover_plan.required_time_offset_us);
        hub.confirm_member_reanchor(2, recover_plan.generation, rec_o)
            .unwrap();
    }
    assert_eq!(hub.member_sync_state(2), Some(MemberSyncState::Aligned));

    let au6 = make_tagged_adts_frame(6 * 1_024);
    let rep6 = hub
        .broadcast_live_synced(
            1,
            &au6,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 6 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 6 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep6.delivered, 2);
    rx_p.wait_for_frame_count(7);
    let dl_l2 = Instant::now() + Duration::from_secs(2);
    while frames_l.lock().unwrap().len() < 2 && Instant::now() < dl_l2 {
        thread::sleep(Duration::from_millis(2));
    }
    let got_l = frames_l.lock().unwrap().clone();
    assert_eq!(got_l.len(), 2);
    let p_frames_snap = rx_p.snapshot_frames();
    let p_last = p_frames_snap.last().unwrap();
    let l_last = got_l.last().unwrap();
    assert!(
        (p_last.wire_time_offset_us + p_last.wire_pts_us)
            .abs_diff(l_last.0 + l_last.1)
            <= 20,
        "recovered member after 455 PLAY NACK + PLAY 200 OK must re-align on wire"
    );

    // Part 2b ([F5]): Offset-less `PLAY(None)` receiving `455 Method Not Valid` MUST ALSO gate
    // media dispatch (0 wire frames) and ONLY recover after a real `PLAY(None) 200 OK`!
    let (ack_tx_p0, ack_rx_p0) = std::sync::mpsc::channel();
    // Initial absolute TIME_OFFSET (>= 60_000_000) -> `playback_delay_us` >= 60s -> resume() sends PLAY(None)!
    let abs_o = o_p.saturating_sub(20_000);
    let (mut e_p0, stop_p0, frames_p0, h_p0) = spawn_controlled_ack_aac(abs_o, ack_rx_p0);
    assert_eq!(hub.attach_live_synced(4, 0, &e_p0, 64_000).unwrap(), None);
    let au7 = make_tagged_adts_frame(7 * 1_024);
    let rep7 = hub
        .broadcast_live_synced(
            1,
            &au7,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 7 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 7 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep7.delivered, 3);
    let dl_p0_1 = Instant::now() + Duration::from_secs(2);
    while frames_p0.lock().unwrap().is_empty() && Instant::now() < dl_p0_1 {
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(frames_p0.lock().unwrap().len(), 1);

    // Pause + resume with PLAY(None) -> receiver replies 455!
    e_p0.pause().unwrap();
    e_p0.resume().unwrap();
    assert!(e_p0.is_play_pending());
    assert!(!e_p0.is_time_offset_pending(), "PLAY(None) must not mark TIME_OFFSET pending");
    ack_tx_p0.send("455 Method Not Valid").unwrap();
    let dl_p0_nack = Instant::now() + Duration::from_secs(2);
    while e_p0.is_play_pending() && Instant::now() < dl_p0_nack {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(e_p0.is_play_rejected(), "PLAY(None) 455 must set play_rejected=true");

    let au8 = make_tagged_adts_frame(8 * 1_024);
    let rep8 = hub
        .broadcast_live_synced(
            1,
            &au8,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 8 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 8 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep8.delivered, 2, "primary + e_late continue; PLAY(None)-455 member 4 is gated");
    assert_eq!(rep8.suppressed_gated, 1);
    rx_p.wait_for_frame_count(9);
    assert_eq!(
        frames_p0.lock().unwrap().len(),
        1,
        "PLAY(None) 455 member must receive 0 additional wire frames"
    );

    // Recover PLAY(None) via real `resume()` + `200 OK` -> member 4 resumes and aligns!
    let p0_seq = e_p0.play_ack_seq();
    e_p0.resume().unwrap();
    ack_tx_p0.send("200 OK").unwrap();
    e_p0.wait_for_play_ack(p0_seq, Duration::from_secs(2)).unwrap();
    assert!(!e_p0.is_play_rejected());
    let au9 = make_tagged_adts_frame(9 * 1_024);
    let rep9 = hub
        .broadcast_live_synced(
            1,
            &au9,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 9 * 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 9 * 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep9.delivered, 3);
    let dl_p0_2 = Instant::now() + Duration::from_secs(2);
    while frames_p0.lock().unwrap().len() < 2 && Instant::now() < dl_p0_2 {
        thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(frames_p0.lock().unwrap().len(), 2);
    let _ = hub.detach_live(4);
    stop_p0.store(true, std::sync::atomic::Ordering::Release);
    let _ = h_p0.join();
    e_p0.stop();

    // Part 3: Runtime TIME_OFFSET NACK (400 Bad Request) must reject confirm and transition engine to Error.
    let (ack_tx2, ack_rx2) = std::sync::mpsc::channel();
    let (mut e_nack, stop_n, _frames_n, h_n) = spawn_controlled_ack_aac(0, ack_rx2);
    let plan_n = hub.attach_live_synced(3, 0, &e_nack, 64_000).unwrap().unwrap();
    let seq_n0 = e_nack.time_offset_commit_seq();
    e_nack.update_time_offset_us(plan_n.required_time_offset_us).unwrap();
    ack_tx2.send("400 Bad Request").unwrap();
    assert!(e_nack
        .wait_for_time_offset_ack(seq_n0, Duration::from_secs(2))
        .is_err());
    assert_eq!(e_nack.time_offset_commit_seq(), seq_n0);
    assert_eq!(e_nack.clock_anchor().0, 0);
    assert_eq!(e_nack.stats().state, EngineState::Error as u32);
    assert!(hub
        .confirm_member_reanchor(3, plan_n.generation, plan_n.required_time_offset_us)
        .is_err());

    hub.stop_all();
    stop_l.store(true, std::sync::atomic::Ordering::Release);
    stop_n.store(true, std::sync::atomic::Ordering::Release);
    let _ = h_l.join();
    let _ = h_n.join();
    let _ = rx_p.stop_and_collect();
    e_primary.stop();
    e_late.stop();
    e_nack.stop();
}

#[derive(Debug, Clone)]
struct ReassembledLpcmAu {
    wire_time_offset_us: u64,
    pes_pts_us: u64,
    v2_inner_pts_us: Option<u64>,
    v2_flag: Option<u8>,
    v2_samples_per_frame: Option<u32>,
    pcm_bytes: Vec<u8>,
    pmt_stream_type: Option<u8>,
}

fn make_sample_indexed_pcm(first_sample: u64, sample_count: usize, epoch_tag: u16) -> Vec<u8> {
    // Encode exact sample index & epoch tag in EVERY stereo sample (4 bytes: [s_lo16, epoch^s_hi16])
    // so PES reassembly can verify both the FIRST and LAST sample of every emitted wire chunk!
    let mut pcm = Vec::with_capacity(sample_count * 4);
    for i in 0..sample_count {
        let s = first_sample + i as u64;
        let lo = (s & 0xFFFF) as u16;
        let hi = (((s >> 16) as u16) ^ epoch_tag) as u16;
        pcm.extend_from_slice(&lo.to_le_bytes());
        pcm.extend_from_slice(&hi.to_le_bytes());
    }
    pcm
}

fn decode_sample_marker(pcm: &[u8], sample_offset: usize, epoch_tag: u16) -> u64 {
    let off = sample_offset * 4;
    let lo = u16::from_le_bytes([pcm[off], pcm[off + 1]]) as u64;
    let hi = (u16::from_le_bytes([pcm[off + 2], pcm[off + 3]]) ^ epoch_tag) as u64;
    lo | (hi << 16)
}

fn spawn_reassembling_lpcm_receiver(
    v2_lpcm: bool,
    initial_time_offset_us: u64,
) -> (
    MiPlayStreamEngine,
    std::sync::Arc<std::sync::atomic::AtomicBool>,
    std::sync::Arc<std::sync::Mutex<Vec<ReassembledLpcmAu>>>,
    thread::JoinHandle<()>,
) {
    let mut eng = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        v2_lpcm,
        if v2_lpcm {
            AudioCodecPreference::AutoPreferLowLatency
        } else {
            AudioCodecPreference::LpcmPreferred
        },
        initial_time_offset_us,
    );
    if v2_lpcm {
        eng.set_media_encryption_enabled(false);
    }
    eng.start(0).unwrap();
    let port = eng.control_port();
    let m3 = if v2_lpcm {
        "wfd_audio_codecs_v2: 3 3 0\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n"
    } else {
        "wfd_audio_codecs: LPCM 00000002 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n"
    };

    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_rx = std::sync::Arc::clone(&stop);
    let aus = std::sync::Arc::new(std::sync::Mutex::new(Vec::<ReassembledLpcmAu>::new()));
    let aus_rx = std::sync::Arc::clone(&aus);

    let h = thread::spawn(move || {
        let (mut sock, mut buf, initial_to) = handshake_capturing_initial_time_offset(port, m3);
        let mut active_to = initial_to;
        let mut pmt_pid: Option<u16> = None;
        let mut audio_pid: u16 = 0x1100;
        let mut pmt_stream_type: Option<u8> = None;
        let mut current_pes: Vec<u8> = Vec::new();
        let mut current_to: u64 = active_to;

        let flush_pes = |pes: &mut Vec<u8>,
                         wire_to: u64,
                         stream_type: Option<u8>,
                         out: &std::sync::Mutex<Vec<ReassembledLpcmAu>>| {
            if pes.len() < 14 || &pes[0..4] != &[0x00, 0x00, 0x01, PRIVATE_STREAM_1_ID] {
                pes.clear();
                return;
            }
            let pes_len = u16::from_be_bytes([pes[4], pes[5]]) as usize;
            let total = if pes_len > 0 && 6 + pes_len <= pes.len() {
                6 + pes_len
            } else {
                pes.len()
            };
            let pts_90k = decode_wire_pes_pts_90khz(&pes[9..14]);
            let pes_pts_us = (pts_90k as u128 * 1_000_000 / 90_000) as u64;
            let hdr_len = pes[8] as usize;
            let payload_start = 9 + hdr_len;
            if payload_start > total {
                pes.clear();
                return;
            }
            let payload = &pes[payload_start..total];
            if v2_lpcm {
                assert!(payload.len() >= 18 && payload[0] == 0xFF, "invalid V2 LPCM payload");
                let flag = payload[1];
                let (samples_per_frame, pcm_len, inner_pts, pcm_off) = if flag == 0x03 {
                    let spf = u32::from_be_bytes(payload[12..16].try_into().unwrap());
                    let plen = u32::from_be_bytes(payload[20..24].try_into().unwrap()) as usize;
                    let ipts = u64::from_be_bytes(payload[24..32].try_into().unwrap());
                    (Some(spf), plen, ipts, 32usize)
                } else {
                    assert_eq!(flag, 0x02);
                    let plen = u32::from_be_bytes(payload[6..10].try_into().unwrap()) as usize;
                    let ipts = u64::from_be_bytes(payload[10..18].try_into().unwrap());
                    (None, plen, ipts, 18usize)
                };
                assert_eq!(payload.len() - pcm_off, pcm_len, "V2 LPCM pcm_len mismatch");
                out.lock().unwrap().push(ReassembledLpcmAu {
                    wire_time_offset_us: wire_to,
                    pes_pts_us,
                    v2_inner_pts_us: Some(inner_pts),
                    v2_flag: Some(flag),
                    v2_samples_per_frame: samples_per_frame,
                    pcm_bytes: payload[pcm_off..].to_vec(),
                    pmt_stream_type: stream_type,
                });
            } else {
                // Standard WFD LPCM: 4-byte sub-header (0xA0, frame_count, 0x00, 0x00) + big-endian PCM16!
                assert!(payload.len() >= 4 && payload[0] == 0xA0, "invalid WFD LPCM sub-header");
                let mut pcm_le = Vec::with_capacity(payload.len() - 4);
                for pair in payload[4..].chunks_exact(2) {
                    pcm_le.push(pair[1]);
                    pcm_le.push(pair[0]);
                }
                out.lock().unwrap().push(ReassembledLpcmAu {
                    wire_time_offset_us: wire_to,
                    pes_pts_us,
                    v2_inner_pts_us: None,
                    v2_flag: None,
                    v2_samples_per_frame: None,
                    pcm_bytes: pcm_le,
                    pmt_stream_type: stream_type,
                });
            }
            pes.clear();
        };

        sock.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
        let mut tmp = [0u8; 8192];
        while !stop_rx.load(std::sync::atomic::Ordering::Acquire) {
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
                        let marker = (rtp[1] & 0x80) != 0;
                        for pkt in rtp[12..].chunks_exact(188) {
                            let pid = (((pkt[1] & 0x1F) as u16) << 8) | (pkt[2] as u16);
                            let pusi = (pkt[1] & 0x40) != 0;
                            if pid == 0x0000 && pusi {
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
                                        pmt_stream_type = Some(pkt[es_off]);
                                        audio_pid = (((pkt[es_off + 1] & 0x1F) as u16) << 8)
                                            | (pkt[es_off + 2] as u16);
                                    }
                                }
                            } else if pid == audio_pid {
                                if pusi && !current_pes.is_empty() {
                                    flush_pes(&mut current_pes, current_to, pmt_stream_type, &aus_rx);
                                }
                                if pusi {
                                    current_to = active_to;
                                }
                                let afc = (pkt[3] >> 4) & 0x03;
                                let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                                if off < 188 {
                                    current_pes.extend_from_slice(&pkt[off..]);
                                }
                            }
                        }
                        if marker && !current_pes.is_empty() {
                            flush_pes(&mut current_pes, current_to, pmt_stream_type, &aus_rx);
                        }
                    }
                    buf.drain(..4 + len);
                } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                    buf.drain(..consumed);
                    if msg.start_line.starts_with("TIME_OFFSET ") {
                        if let Some(v) = msg
                            .get_header("TimeOffset")
                            .and_then(|s| s.trim().parse::<u64>().ok())
                        {
                            active_to = v;
                        }
                    }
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
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut
                        || e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
        if !current_pes.is_empty() {
            flush_pes(&mut current_pes, current_to, pmt_stream_type, &aus_rx);
        }
    });

    wait_until_streaming(&eng);
    (eng, stop, aus, h)
}

#[test]
fn loopback_f1_f14_f17_lpcm_pes_reassembly_flushes_prewarm_short_gaps_epoch_and_reattach() {
    // [F1] + [F14] + [F17] end-to-end PES-reassembled verification for BOTH V2 LPCM and standard WFD LPCM:
    // 1. Pre-warm full + trailing half-frame pushed BEFORE attach MUST be flushed on first sync frame.
    // 2. 1-sample gap and 80-sample (~1667 us) short gap MUST flush stale tail (zero-tolerance, no
    //    2000 us heuristic splicing!).
    // 3. Cross-epoch pending tail flush (`begin_sync_epoch(2)`) MUST NOT splice epoch-1 samples into epoch 2.
    // 4. Detach + reattach on the SAME engine with same PTS MUST flush old pending tail via `attach_token`.
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta};

    let (mut e_v2, stop_v2, aus_v2, h_v2) = spawn_reassembling_lpcm_receiver(true, 250_000);
    let (mut e_wfd, stop_wfd, aus_wfd, h_wfd) = spawn_reassembling_lpcm_receiver(false, 250_000);

    // Push real pre-warm onto e_v2 BEFORE attach: full AU 0 (1024 samples) + dangling half-frame (512 samples)!
    let prewarm_full = make_sample_indexed_pcm(0, 1_024, 0xAAAA);
    let prewarm_half = make_sample_indexed_pcm(1_024, 512, 0xAAAA);
    e_v2.push_pcm16(&prewarm_full, 48_000, 0).unwrap();
    e_v2.push_pcm16(&prewarm_half, 48_000, 21_333).unwrap();

    let wait_aus = |vec: &std::sync::Mutex<Vec<ReassembledLpcmAu>>, min_n: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while vec.lock().unwrap().len() < min_n && Instant::now() < dl {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            vec.lock().unwrap().len() >= min_n,
            "expected >= {min_n} reassembled AUs, got {}",
            vec.lock().unwrap().len()
        );
    };
    wait_aus(&aus_v2, 1); // prewarm_full emitted; prewarm_half is sitting in lpcm_pending!

    let o_v2 = e_v2.clock_anchor().0;
    let o_wfd = e_wfd.clock_anchor().0;
    let base_cap = o_v2.max(o_wfd) + 100_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e_v2, 64_000).unwrap();
    hub.attach_live(2, 0, &e_wfd, 64_000).unwrap();

    // Frame 0 on V2 LPCM (epoch 1, s=0..1024): MUST flush prewarm_half (0xAAAA) cleanly!
    let v2_e1_s0 = make_sample_indexed_pcm(0, 1_024, 0x1111);
    hub.broadcast_live_synced(
        1,
        &v2_e1_s0,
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
    wait_aus(&aus_v2, 2);

    // Leave a 512-sample pending tail [1024, 1536), then submit an 80-sample (~1667 us) SHORT GAP
    // at [1616, 2128) + [2128, 2640) -> stale [1024, 1536) MUST be flushed and the emitted AU
    // MUST contain exact samples [1616, 2640) with T(1616)!
    let v2_tail_gap = make_sample_indexed_pcm(1_024, 512, 0x1111);
    let v2_after_short_gap_a = make_sample_indexed_pcm(1_616, 512, 0x1111);
    let v2_after_short_gap_b = make_sample_indexed_pcm(2_128, 512, 0x1111);
    for (s, pcm) in [
        (1_024u64, &v2_tail_gap),
        (1_616, &v2_after_short_gap_a),
        (2_128, &v2_after_short_gap_b),
    ] {
        hub.broadcast_live_synced(
            1,
            pcm,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: s,
                sample_count: 512,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + s * 1_000_000 / 48_000),
            },
            false,
        )
        .unwrap();
    }
    wait_aus(&aus_v2, 3);

    // Leave a 512-sample pending tail [2640, 3152), then submit a 1-SAMPLE GAP [3153, 4177)!
    let v2_tail_1samp = make_sample_indexed_pcm(2_640, 512, 0x1111);
    let v2_after_1samp = make_sample_indexed_pcm(3_153, 1_024, 0x1111);
    hub.broadcast_live_synced(
        1,
        &v2_tail_1samp,
        SourceFrameMeta {
            source_epoch: 1,
            first_sample: 2_640,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 60_000),
        },
        false,
    )
    .unwrap();
    hub.broadcast_live_synced(
        1,
        &v2_after_1samp,
        SourceFrameMeta {
            source_epoch: 1,
            first_sample: 3_153,
            sample_count: 1_024,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 70_000),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_v2, 4);
    let t_e1_0 = hub.timeline().target_playout_us_for_sample(0).unwrap();
    let t_e1_1616 = hub.timeline().target_playout_us_for_sample(1_616).unwrap();
    let t_e1_3153 = hub.timeline().target_playout_us_for_sample(3_153).unwrap();

    // [F14] Deterministic wire-barrier epoch flush: submit 1536 samples [4177, 5713) in ONE frame
    // and WAIT for AU 4 ([4177, 5201)) to arrive on wire, proving 512-sample tail [5201, 5713) IS
    // sitting inside `lpcm_pending` BEFORE calling `begin_sync_epoch(2)`!
    let v2_e1_1536 = make_sample_indexed_pcm(4_177, 1_536, 0x1111);
    hub.broadcast_live_synced(
        1,
        &v2_e1_1536,
        SourceFrameMeta {
            source_epoch: 1,
            first_sample: 4_177,
            sample_count: 1_536,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 90_000),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_v2, 5);
    let t_e1_4177 = hub.timeline().target_playout_us_for_sample(4_177).unwrap();

    hub.begin_sync_epoch(2).unwrap();
    // Submit two 512-sample halves in epoch 2: if epoch-1's 512-sample tail were NOT flushed,
    // the first half would splice immediately with epoch-1 tail!
    let v2_e2_s0_a = make_sample_indexed_pcm(0, 512, 0x2222);
    let v2_e2_s0_b = make_sample_indexed_pcm(512, 512, 0x2222);
    hub.broadcast_live_synced(
        1,
        &v2_e2_s0_a,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 0,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 200_000),
        },
        false,
    )
    .unwrap();
    hub.broadcast_live_synced(
        1,
        &v2_e2_s0_b,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 512,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 210_666),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_v2, 6);
    let t_e2_0 = hub.timeline().target_playout_us_for_sample(0).unwrap();

    // [F14] Deterministic wire-barrier detach+reattach flush: submit 1536 samples [1024, 2560) and
    // WAIT for AU 6 ([1024, 2048)) to hit wire, proving 512-sample tail [2048, 2560) IS inside
    // `lpcm_pending` BEFORE detaching & reattaching the same engine!
    let v2_e2_1536 = make_sample_indexed_pcm(1_024, 1_536, 0x2222);
    hub.broadcast_live_synced(
        1,
        &v2_e2_1536,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 1_024,
            sample_count: 1_536,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 221_333),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_v2, 7);
    let t_e2_1024 = hub.timeline().target_playout_us_for_sample(1_024).unwrap();

    let prev_next_pts = hub.member_next_pts_us(1).unwrap();
    let w_v2 = hub.take_live_writer(1).unwrap();
    w_v2.join().unwrap();
    assert_eq!(hub.attach_live_synced(1, 0, &e_v2, prev_next_pts).unwrap(), None);
    let v2_reattached_a = make_sample_indexed_pcm(2_560, 512, 0x3333);
    let v2_reattached_b = make_sample_indexed_pcm(3_072, 512, 0x3333);
    hub.broadcast_live_synced(
        1,
        &v2_reattached_a,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 2_560,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 253_333),
        },
        false,
    )
    .unwrap();
    hub.broadcast_live_synced(
        1,
        &v2_reattached_b,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 3_072,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 264_000),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_v2, 8);
    let t_e2_2560 = hub.timeline().target_playout_us_for_sample(2_560).unwrap();

    // Standard WFD LPCM: 1024 samples [0, 1024) emits 480+480 samples (leaving 64-sample tail),
    // then 80-sample (~1667 us) SHORT GAP [1104, 2128) MUST flush the 64-sample tail so post-gap
    // chunk 0 starts at exact sample 1104 (0x4444) and exact T(1104)!
    let wfd_s0 = make_sample_indexed_pcm(0, 1_024, 0x4444);
    let wfd_short_gap = make_sample_indexed_pcm(1_104, 1_024, 0x5555);
    hub.broadcast_live_synced(
        2,
        &wfd_s0,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 0,
            sample_count: 1_024,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 200_000),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_wfd, 2);
    hub.broadcast_live_synced(
        2,
        &wfd_short_gap,
        SourceFrameMeta {
            source_epoch: 2,
            first_sample: 1_104,
            sample_count: 1_024,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + 223_000),
        },
        false,
    )
    .unwrap();
    wait_aus(&aus_wfd, 4);
    let t_e2_1104 = hub.timeline().target_playout_us_for_sample(1_104).unwrap();
    let t_e2_1584 = hub.timeline().target_playout_us_for_sample(1_584).unwrap();

    hub.stop_all();
    stop_v2.store(true, std::sync::atomic::Ordering::Release);
    stop_wfd.store(true, std::sync::atomic::Ordering::Release);
    h_v2.join().unwrap();
    h_wfd.join().unwrap();
    e_v2.stop();
    e_wfd.stop();

    let v2_list = aus_v2.lock().unwrap().clone();
    assert_eq!(v2_list.len(), 8);
    assert_eq!(v2_list[0].pmt_stream_type, Some(LPCM_STREAM_TYPE));
    assert_eq!(v2_list[0].v2_flag, Some(0x03));
    assert_eq!(v2_list[0].v2_samples_per_frame, Some(1_024));

    // Verify every synchronized V2 AU (indices 1..=7): PES PTS, V2 inner pts_us, start sample, AND tail sample!
    let expected_v2 = [
        (1usize, 0u64, 1_023u64, 0x1111u16, t_e1_0),
        (2, 1_616, 2_639, 0x1111, t_e1_1616),
        (3, 3_153, 4_176, 0x1111, t_e1_3153),
        (4, 4_177, 5_200, 0x1111, t_e1_4177),
        (5, 0, 1_023, 0x2222, t_e2_0),
        (6, 1_024, 2_047, 0x2222, t_e2_1024),
        (7, 2_560, 3_583, 0x3333, t_e2_2560),
    ];
    for (idx, exp_first, exp_last, tag, exp_t) in expected_v2 {
        let au = &v2_list[idx];
        assert_eq!(au.pcm_bytes.len(), 4_096, "V2 AU {idx} length");
        assert_eq!(
            decode_sample_marker(&au.pcm_bytes, 0, tag),
            exp_first,
            "V2 AU {idx} first sample contaminated (stale tail not flushed!)"
        );
        assert_eq!(
            decode_sample_marker(&au.pcm_bytes, 1_023, tag),
            exp_last,
            "V2 AU {idx} last sample mismatch"
        );
        let pes_deadline = au.wire_time_offset_us + au.pes_pts_us;
        let inner_deadline = au.wire_time_offset_us + au.v2_inner_pts_us.unwrap();
        assert!(pes_deadline.abs_diff(exp_t) <= 20, "V2 AU {idx} PES deadline {pes_deadline} vs {exp_t}");
        assert!(inner_deadline.abs_diff(exp_t) <= 20, "V2 AU {idx} V2 inner pts {inner_deadline} vs {exp_t}");
    }

    // Verify Standard WFD LPCM post-short-gap chunks (indices 2 & 3) carry exact 0x5555 samples [1104..2064)!
    let wfd_list = aus_wfd.lock().unwrap().clone();
    assert_eq!(wfd_list.len(), 4);
    assert_eq!(wfd_list[0].pmt_stream_type, Some(LPCM_STREAM_TYPE));
    for (idx, exp_first, exp_last, exp_t) in [
        (2usize, 1_104u64, 1_583u64, t_e2_1104),
        (3, 1_584, 2_063, t_e2_1584),
    ] {
        let au = &wfd_list[idx];
        assert_eq!(au.pcm_bytes.len(), 1_920);
        assert_eq!(
            decode_sample_marker(&au.pcm_bytes, 0, 0x5555),
            exp_first,
            "WFD LPCM AU {idx} first sample contaminated by stale pre-gap tail"
        );
        assert_eq!(
            decode_sample_marker(&au.pcm_bytes, 479, 0x5555),
            exp_last,
            "WFD LPCM AU {idx} last sample mismatch"
        );
        let d = au.wire_time_offset_us + au.pes_pts_us;
        assert!(d.abs_diff(exp_t) <= 20, "WFD LPCM AU {idx} deadline {d} vs {exp_t}");
    }
}

#[test]
fn loopback_f2_direct_zero_ms_lpcm_repeated_zero_pts_matches_c5e3bd6_semantics() {
    // [F2] part 1 differential regression:
    // 1. Direct `push_pcm16` on V2 LPCM with repeated `pts_us == 0` (4096B + 2048B + 2048B)
    //    MUST merge both halves into AU 1 and advance PTS by `wfd_lpcm_samples_sent` (0 -> 21_333).
    // 2. Direct `push_pcm16` on standard WFD LPCM with repeated `pts_us == 0` MUST preserve
    //    cumulative byte stream and monotonic chunk PTS (0, 10_000, 20_000, 30_000 us).
    let (mut e_v2, stop_v2, aus_v2, h_v2) = spawn_reassembling_lpcm_receiver(true, 0);
    let au0 = vec![0x11u8; 4_096];
    let half_a = vec![0x22u8; 2_048];
    let half_b = vec![0x33u8; 2_048];
    e_v2.push_pcm16(&au0, 48_000, 0).unwrap();
    e_v2.push_pcm16(&half_a, 48_000, 0).unwrap();
    e_v2.push_pcm16(&half_b, 48_000, 0).unwrap();

    let dl = Instant::now() + Duration::from_secs(3);
    while aus_v2.lock().unwrap().len() < 2 && Instant::now() < dl {
        thread::sleep(Duration::from_millis(2));
    }
    stop_v2.store(true, std::sync::atomic::Ordering::Release);
    h_v2.join().unwrap();
    e_v2.stop();

    let v2_got = aus_v2.lock().unwrap().clone();
    assert_eq!(v2_got.len(), 2, "direct 0 ms V2 LPCM with pts_us=0 must merge halves into 2 AUs");
    assert_eq!(v2_got[0].v2_inner_pts_us, Some(0));
    assert_eq!(v2_got[1].v2_inner_pts_us, Some(21_333));
    assert!(v2_got[1].pcm_bytes[..2_048].iter().all(|&b| b == 0x22));
    assert!(v2_got[1].pcm_bytes[2_048..].iter().all(|&b| b == 0x33));

    let (mut e_wfd, stop_wfd, aus_wfd, h_wfd) = spawn_reassembling_lpcm_receiver(false, 0);
    let chunk_a = vec![0x44u8; 3_840]; // 2 x 1920B (960 samples)
    let chunk_b = vec![0x55u8; 3_840];
    e_wfd.push_pcm16(&chunk_a, 48_000, 0).unwrap();
    e_wfd.push_pcm16(&chunk_b, 48_000, 0).unwrap();

    let dl2 = Instant::now() + Duration::from_secs(3);
    while aus_wfd.lock().unwrap().len() < 4 && Instant::now() < dl2 {
        thread::sleep(Duration::from_millis(2));
    }
    stop_wfd.store(true, std::sync::atomic::Ordering::Release);
    h_wfd.join().unwrap();
    e_wfd.stop();

    let wfd_got = aus_wfd.lock().unwrap().clone();
    assert_eq!(wfd_got.len(), 4);
    for (idx, exp_pts) in [0u64, 10_000, 20_000, 30_000].into_iter().enumerate() {
        assert!(
            wfd_got[idx].pes_pts_us.abs_diff(exp_pts) <= 20,
            "direct 0 ms WFD LPCM chunk {idx} PTS {} vs {exp_pts}",
            wfd_got[idx].pes_pts_us
        );
    }
}

#[test]
fn loopback_f14_aac_eld_and_cross_route_failover_sync_alignment() {
    // [F14] coverage: AAC-ELD (`stream_type == 0x8C`) synchronized group alignment + independent
    // primary->backup failover across BOTH the AAC-ELD route and a cross-route V2 LPCM route!
    use miplay_core::mpeg_ts::AAC_ELD_STREAM_TYPE;
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta, SyncDropReason};

    let spawn_aac_eld = |initial_to: u64| -> (
        MiPlayStreamEngine,
        std::sync::Arc<std::sync::atomic::AtomicBool>,
        std::sync::Arc<std::sync::Mutex<Vec<(u64, u64, u64, Option<u8>)>>>,
        thread::JoinHandle<()>,
    ) {
        let mut eng = MiPlayStreamEngine::new(
            Ipv4Addr::LOCALHOST,
            true,
            AudioCodecPreference::AutoPreferLowLatency,
            initial_to,
        );
        eng.set_aac_eld_supported(true);
        eng.set_media_encryption_enabled(false);
        eng.start(0).unwrap();
        let port = eng.control_port();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_rx = std::sync::Arc::clone(&stop);
        let frames =
            std::sync::Arc::new(std::sync::Mutex::new(Vec::<(u64, u64, u64, Option<u8>)>::new()));
        let frames_rx = std::sync::Arc::clone(&frames);
        let m3 = "wfd_audio_codecs_v2: 63 3 3\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

        let h = thread::spawn(move || {
            let mut sock = TcpStream::connect(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port)).unwrap();
            sock.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut buf = Vec::new();
            let _ = read_next_rtsp(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 1\r\n\r\n").unwrap();
            // OH2P receiver selects V2 AAC-ELD (`wfd_audio_codecs_v2: 2 1`) when host enables AAC-ELD!
            sock.write_all(b"OPTIONS * RTSP/1.0\r\nCSeq: 1\r\nRequire: org.wfa.wfd1.0\r\nlib_version: OH2P-os2-release1.0-hotfix 2.2.5042720\r\n\r\n").unwrap();
            let _ = read_next_rtsp(&mut sock, &mut buf);
            let _ = read_next_rtsp(&mut sock, &mut buf);
            sock.write_all(
                format!(
                    "RTSP/1.0 200 OK\r\nCSeq: 2\r\nContent-Type: text/parameters\r\nContent-Length: {}\r\n\r\n{}",
                    m3.len(),
                    m3
                )
                .as_bytes(),
            )
            .unwrap();
            let _ = read_next_rtsp(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 3\r\n\r\n").unwrap();
            let _ = read_next_rtsp(&mut sock, &mut buf);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 4\r\n\r\n").unwrap();
            sock.write_all(b"SETUP rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 2\r\nTransport: RTP/AVP/TCP;interleaved=0-1\r\n\r\n").unwrap();
            let setup_ok = read_next_rtsp(&mut sock, &mut buf);
            let session = setup_ok.get_header("Session").unwrap().split(';').next().unwrap().to_string();
            sock.write_all(format!("PLAY rtsp://127.0.0.1/wfd1.0/streamid=0 RTSP/1.0\r\nCSeq: 3\r\nSession: {}\r\n\r\n", session).as_bytes()).unwrap();
            let _ = read_next_rtsp(&mut sock, &mut buf);
            let to_req = read_next_rtsp(&mut sock, &mut buf);
            let mut active_to = to_req
                .get_header("TimeOffset")
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(0);
            sock.write_all(b"RTSP/1.0 200 OK\r\nCSeq: 5\r\n\r\n").unwrap();

            let mut pmt_pid: Option<u16> = None;
            let mut audio_pid = 0x1100u16;
            let mut pmt_stream_type: Option<u8> = None;
            sock.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
            let mut tmp = [0u8; 4096];
            while !stop_rx.load(std::sync::atomic::Ordering::Acquire) {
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
                                if pid == 0x0000 && pusi {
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
                                            pmt_stream_type = Some(pkt[es_off]);
                                            audio_pid = (((pkt[es_off + 1] & 0x1F) as u16) << 8)
                                                | (pkt[es_off + 2] as u16);
                                        }
                                    }
                                } else if pid == audio_pid && pusi {
                                    let afc = (pkt[3] >> 4) & 0x03;
                                    let off = if afc == 3 { 5 + pkt[4] as usize } else { 4 };
                                    if off + 16 <= 188 && pkt[off..off + 3] == [0, 0, 1] {
                                        let pts_90k = decode_wire_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                        let wire_pts = (pts_90k as u128 * 1_000_000 / 90_000) as u64;
                                        let hdr_len = pkt[off + 8] as usize;
                                        let pay = off + 9 + hdr_len;
                                        let tag = if pay + 8 <= 188 {
                                            u64::from_be_bytes(pkt[pay..pay + 8].try_into().unwrap())
                                        } else {
                                            0
                                        };
                                        frames_rx.lock().unwrap().push((
                                            active_to,
                                            wire_pts,
                                            tag,
                                            pmt_stream_type,
                                        ));
                                    }
                                }
                            }
                        }
                        buf.drain(..4 + len);
                    } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                        buf.drain(..consumed);
                        if msg.start_line.starts_with("TIME_OFFSET ") {
                            if let Some(v) = msg
                                .get_header("TimeOffset")
                                .and_then(|s| s.trim().parse::<u64>().ok())
                            {
                                active_to = v;
                            }
                        }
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
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.kind() == std::io::ErrorKind::TimedOut
                            || e.kind() == std::io::ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        });
        wait_until_streaming(&eng);
        assert_eq!(eng.stats().negotiated_encode_type, AudioEncodeType::AacEld as u32);
        (eng, stop, frames, h)
    };

    // Route 1 (AAC-ELD): primary (1) + backup (2); Route 2 (V2 LPCM): primary (3) + backup (4).
    let (mut eld1, stop_e1, f_e1, h_e1) = spawn_aac_eld(250_000);
    let (mut eld2, stop_e2, f_e2, h_e2) = spawn_aac_eld(250_000);
    let (mut lpcm1, rx_l1) = spawn_wire_timeline_engine(true, 250_000);
    let (mut lpcm2, rx_l2) = spawn_wire_timeline_engine(true, 250_000);

    let max_o = eld1
        .clock_anchor()
        .0
        .max(eld2.clock_anchor().0)
        .max(lpcm1.clock_anchor().0)
        .max(lpcm2.clock_anchor().0);
    let base_cap = max_o + 100_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &eld1, 64_000).unwrap();
    hub.attach_live(2, 0, &eld2, 64_000).unwrap();
    hub.attach_live(3, 0, &lpcm1, 64_000).unwrap();
    hub.attach_live(4, 0, &lpcm2, 64_000).unwrap();

    // Frame 0..2: primary 1 drives AAC-ELD route AND primary 3 drives V2 LPCM route independently!
    for i in 0..2u64 {
        let s = i * 512;
        let meta = SourceFrameMeta {
            source_epoch: 1,
            first_sample: s,
            sample_count: 512,
            source_rate: 48_000,
            capture_clock_us: Some(base_cap + i * 10_667),
        };
        let eld_au = s.to_be_bytes();
        let rep_eld = hub.broadcast_live_synced(1, &eld_au, meta, false).unwrap();
        assert_eq!(rep_eld.delivered, 2);
        let sup_eld = hub.broadcast_live_synced(2, &eld_au, meta, false).unwrap();
        assert_eq!(sup_eld.dropped_reason, Some(SyncDropReason::BackupSuppressed));

        let lpcm_au = make_tagged_v2_lpcm_frame(s, 512);
        let rep_lpcm = hub.broadcast_live_synced(3, &lpcm_au, meta, false).unwrap();
        assert_eq!(rep_lpcm.delivered, 2);
        let sup_lpcm = hub.broadcast_live_synced(4, &lpcm_au, meta, false).unwrap();
        assert_eq!(sup_lpcm.dropped_reason, Some(SyncDropReason::BackupSuppressed));
    }

    // Fail over BOTH primaries (detach 1 on AAC-ELD route and detach 3 on V2 LPCM route)!
    hub.take_live_writer(1).unwrap().join().unwrap();
    hub.take_live_writer(3).unwrap().join().unwrap();

    // Stale overlap on backup 2 and backup 4 rejected; clean takeover at s = 1024 succeeds on BOTH!
    let stale_meta = SourceFrameMeta {
        source_epoch: 1,
        first_sample: 512,
        sample_count: 512,
        source_rate: 48_000,
        capture_clock_us: Some(base_cap + 21_333),
    };
    assert_eq!(
        hub.broadcast_live_synced(2, &512u64.to_be_bytes(), stale_meta, false)
            .unwrap()
            .dropped_reason,
        Some(SyncDropReason::OverlappingOrStaleInterval)
    );
    assert_eq!(
        hub.broadcast_live_synced(4, &make_tagged_v2_lpcm_frame(512, 512), stale_meta, false)
            .unwrap()
            .dropped_reason,
        Some(SyncDropReason::OverlappingOrStaleInterval)
    );

    let take_meta = SourceFrameMeta {
        source_epoch: 1,
        first_sample: 1_024,
        sample_count: 512,
        source_rate: 48_000,
        capture_clock_us: Some(base_cap + 21_333),
    };
    assert_eq!(
        hub.broadcast_live_synced(2, &1_024u64.to_be_bytes(), take_meta, false)
            .unwrap()
            .delivered,
        1
    );
    assert_eq!(
        hub.broadcast_live_synced(4, &make_tagged_v2_lpcm_frame(1_024, 512), take_meta, false)
            .unwrap()
            .delivered,
        1
    );

    let dl = Instant::now() + Duration::from_secs(3);
    while f_e2.lock().unwrap().len() < 3 && Instant::now() < dl {
        thread::sleep(Duration::from_millis(2));
    }
    rx_l2.wait_for_frame_count(3);

    hub.stop_all();
    stop_e1.store(true, std::sync::atomic::Ordering::Release);
    stop_e2.store(true, std::sync::atomic::Ordering::Release);
    h_e1.join().unwrap();
    h_e2.join().unwrap();
    let _ = rx_l1.stop_and_collect();
    let (l2_frames, _) = rx_l2.stop_and_collect();
    eld1.stop();
    eld2.stop();
    lpcm1.stop();
    lpcm2.stop();

    let e2_frames = f_e2.lock().unwrap().clone();
    assert_eq!(e2_frames.len(), 3);
    assert_eq!(l2_frames.len(), 3);
    assert_eq!(e2_frames[0].3, Some(AAC_ELD_STREAM_TYPE));
    let _ = f_e1.lock().unwrap().len();
    for idx in 0..3 {
        assert_eq!(e2_frames[idx].2, l2_frames[idx].source_sample);
        let d_eld = e2_frames[idx].0 + e2_frames[idx].1;
        let d_lpcm = l2_frames[idx].wire_time_offset_us + l2_frames[idx].wire_pts_us;
        assert!(
            d_eld.abs_diff(d_lpcm) <= 20,
            "AAC-ELD vs V2 LPCM cross-route failover mismatch at idx={idx}: {d_eld} vs {d_lpcm}"
        );
    }
}

#[test]
fn loopback_f1_cross_group_reattach_flushes_v2_and_wfd_lpcm_pending_tail() {
    // [F1] P0 cross-group regression (deterministic wire barrier for BOTH V2 LPCM and standard WFD LPCM):
    // Detaching an engine with a verified in-pending tail from Group A and attaching it as the
    // very first member of a brand-new Group B MUST NEVER splice Group A's tail into Group B's
    // first AU (process-global `attach_token` + unconditional synchronized `clear_lpcm_pending`).
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta};

    let wait_aus = |vec: &std::sync::Mutex<Vec<ReassembledLpcmAu>>, min_n: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while vec.lock().unwrap().len() < min_n && Instant::now() < dl {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(
            vec.lock().unwrap().len() >= min_n,
            "expected >= {min_n} reassembled AUs, got {}",
            vec.lock().unwrap().len()
        );
    };

    // --- Part 1: V2 LPCM across Group A -> Group B ---
    let (mut e_v2, stop_v2, aus_v2, h_v2) = spawn_reassembling_lpcm_receiver(true, 250_000);
    let o_v2 = e_v2.clock_anchor().0;
    let cap_a = o_v2 + 64_000 - 250_000;

    let mut group_a = MiPlayGroupSession::default();
    group_a.enable_sync_timeline(250_000);
    group_a.attach_live(1, 0, &e_v2, 64_000).unwrap();
    let tok_a = group_a.member_attach_token(1).unwrap();

    // Send 1024 samples [0, 1024) -> AU 0 hits wire; then 1536 samples [1024, 2560) -> AU 1 hits wire,
    // deterministically proving the 512-sample tail [2048, 2560) IS inside `lpcm_pending`!
    let a_s0 = make_sample_indexed_pcm(0, 1_024, 0xAAAA);
    let a_s1024_1536 = make_sample_indexed_pcm(1_024, 1_536, 0xAAAA);
    group_a
        .broadcast_live_synced(
            1,
            &a_s0,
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
    wait_aus(&aus_v2, 1);
    group_a
        .broadcast_live_synced(
            1,
            &a_s1024_1536,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 1_024,
                sample_count: 1_536,
                source_rate: 48_000,
                capture_clock_us: Some(cap_a + 21_333),
            },
            false,
        )
        .unwrap();
    wait_aus(&aus_v2, 2);

    // Detach + join from Group A, then attach SAME engine to brand-new Group B!
    group_a.take_live_writer(1).unwrap().join().unwrap();
    group_a.stop_all();

    let mut group_b = MiPlayGroupSession::default();
    group_b.enable_sync_timeline(250_000);
    group_b.attach_live(1, 0, &e_v2, 314_000).unwrap();
    let tok_b = group_b.member_attach_token(1).unwrap();
    assert_ne!(tok_a, tok_b, "cross-group attach_token MUST be globally distinct");

    let cap_b = o_v2 + 314_000 - 250_000;
    let b_half1 = make_sample_indexed_pcm(2_560, 512, 0xBBBB);
    let b_half2 = make_sample_indexed_pcm(3_072, 512, 0xBBBB);
    group_b
        .broadcast_live_synced(
            1,
            &b_half1,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 2_560,
                sample_count: 512,
                source_rate: 48_000,
                capture_clock_us: Some(cap_b),
            },
            false,
        )
        .unwrap();
    group_b
        .broadcast_live_synced(
            1,
            &b_half2,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 3_072,
                sample_count: 512,
                source_rate: 48_000,
                capture_clock_us: Some(cap_b + 10_666),
            },
            false,
        )
        .unwrap();
    wait_aus(&aus_v2, 3);
    let t_b_2560 = group_b.timeline().target_playout_us_for_sample(2_560).unwrap();

    group_b.stop_all();
    stop_v2.store(true, std::sync::atomic::Ordering::Release);
    h_v2.join().unwrap();
    e_v2.stop();

    let v2_got = aus_v2.lock().unwrap().clone();
    assert_eq!(v2_got.len(), 3, "Group B must emit exactly 1 clean AU from its two 512-sample halves");
    let b_au = &v2_got[2];
    assert_eq!(
        decode_sample_marker(&b_au.pcm_bytes, 0, 0xBBBB),
        2_560,
        "Group B first V2 AU must start at 2560 (Group A tail flushed!)"
    );
    assert_eq!(
        decode_sample_marker(&b_au.pcm_bytes, 1_023, 0xBBBB),
        3_583,
        "Group B first V2 AU must end at 3583"
    );
    assert!((b_au.wire_time_offset_us + b_au.pes_pts_us).abs_diff(t_b_2560) <= 20);
    assert!((b_au.wire_time_offset_us + b_au.v2_inner_pts_us.unwrap()).abs_diff(t_b_2560) <= 20);

    // --- Part 2: Standard WFD LPCM across Group A -> Group B ---
    let (mut e_wfd, stop_wfd, aus_wfd, h_wfd) = spawn_reassembling_lpcm_receiver(false, 250_000);
    let o_wfd = e_wfd.clock_anchor().0;
    let w_cap_a = o_wfd + 64_000 - 250_000;

    let mut w_group_a = MiPlayGroupSession::default();
    w_group_a.enable_sync_timeline(250_000);
    w_group_a.attach_live(1, 0, &e_wfd, 64_000).unwrap();
    // 1024 samples emits 480+480 (2 wire chunks), deterministically leaving 64-sample tail [960, 1024) in pending!
    let wa_s0 = make_sample_indexed_pcm(0, 1_024, 0xCCCC);
    w_group_a
        .broadcast_live_synced(
            1,
            &wa_s0,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 0,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(w_cap_a),
            },
            false,
        )
        .unwrap();
    wait_aus(&aus_wfd, 2);
    w_group_a.take_live_writer(1).unwrap().join().unwrap();
    w_group_a.stop_all();

    let mut w_group_b = MiPlayGroupSession::default();
    w_group_b.enable_sync_timeline(250_000);
    w_group_b.attach_live(1, 0, &e_wfd, 314_000).unwrap();
    let w_cap_b = o_wfd + 314_000 - 250_000;
    let wb_s1024 = make_sample_indexed_pcm(1_024, 1_024, 0xDDDD);
    w_group_b
        .broadcast_live_synced(
            1,
            &wb_s1024,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(w_cap_b),
            },
            false,
        )
        .unwrap();
    wait_aus(&aus_wfd, 4);
    let t_wb_1024 = w_group_b.timeline().target_playout_us_for_sample(1_024).unwrap();

    w_group_b.stop_all();
    stop_wfd.store(true, std::sync::atomic::Ordering::Release);
    h_wfd.join().unwrap();
    e_wfd.stop();

    let wfd_got = aus_wfd.lock().unwrap().clone();
    assert_eq!(wfd_got.len(), 4);
    assert_eq!(
        decode_sample_marker(&wfd_got[2].pcm_bytes, 0, 0xDDDD),
        1_024,
        "Group B first WFD LPCM chunk must start at 1024 (Group A 64-sample tail flushed!)"
    );
    assert!((wfd_got[2].wire_time_offset_us + wfd_got[2].pes_pts_us).abs_diff(t_wb_1024) <= 20);
}

#[test]
fn loopback_f8_synced_lpcm_rejects_legacy_broadcast_live_and_preserves_pes_pts() {
    // [F8]/[F1] regression: calling legacy `broadcast_live` (no SourceFrameMeta) on a synchronized
    // LPCM member (BOTH V2 LPCM and standard WFD LPCM) MUST fail with `Err` before mutating any
    // member/group state, and subsequent `broadcast_live_synced` MUST keep real wire PES PTS
    // monotonic at exact `T(s)` (never resetting to 0 via `wfd_lpcm_samples_sent`).
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta};

    let wait_aus = |vec: &std::sync::Mutex<Vec<ReassembledLpcmAu>>, min_n: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while vec.lock().unwrap().len() < min_n && Instant::now() < dl {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(vec.lock().unwrap().len() >= min_n);
    };

    let (mut e_v2, stop_v2, aus_v2, h_v2) = spawn_reassembling_lpcm_receiver(true, 250_000);
    let (mut e_wfd, stop_wfd, aus_wfd, h_wfd) = spawn_reassembling_lpcm_receiver(false, 250_000);
    let max_o = e_v2.clock_anchor().0.max(e_wfd.clock_anchor().0);
    let base_cap = max_o + 80_000 - 250_000;

    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &e_v2, 64_000).unwrap();
    hub.attach_live(2, 0, &e_wfd, 64_000).unwrap();

    let s0 = make_sample_indexed_pcm(0, 1_024, 0x1234);
    let m0 = SourceFrameMeta {
        source_epoch: 1,
        first_sample: 0,
        sample_count: 1_024,
        source_rate: 48_000,
        capture_clock_us: Some(base_cap),
    };
    assert_eq!(hub.broadcast_live_synced(1, &s0, m0, false).unwrap().delivered, 1);
    assert_eq!(hub.broadcast_live_synced(2, &s0, m0, false).unwrap().delivered, 1);
    wait_aus(&aus_v2, 1);
    wait_aus(&aus_wfd, 2);

    let pts1_before = hub.member_next_pts_us(1);
    let pts2_before = hub.member_next_pts_us(2);

    // Legacy `broadcast_live` on synchronized V2 & WFD LPCM MUST return Err without mutating state!
    let half = make_sample_indexed_pcm(1_024, 512, 0x9999);
    assert!(hub.broadcast_live(1, &half, 85_333, 512, false).is_err());
    assert!(hub.broadcast_live(1, &half, 96_000, 512, true).is_err());
    assert!(hub.broadcast_live(2, &half, 85_333, 512, false).is_err());
    assert!(hub.broadcast_live(2, &half, 96_000, 512, true).is_err());
    assert_eq!(hub.member_next_pts_us(1), pts1_before);
    assert_eq!(hub.member_next_pts_us(2), pts2_before);

    // Subsequent synced frames MUST emit exact T(1024) on wire (never PTS=0!).
    let s1 = make_sample_indexed_pcm(1_024, 1_024, 0x5678);
    let m1 = SourceFrameMeta {
        source_epoch: 1,
        first_sample: 1_024,
        sample_count: 1_024,
        source_rate: 48_000,
        capture_clock_us: Some(base_cap + 21_333),
    };
    assert_eq!(hub.broadcast_live_synced(1, &s1, m1, false).unwrap().delivered, 1);
    assert_eq!(hub.broadcast_live_synced(2, &s1, m1, false).unwrap().delivered, 1);
    wait_aus(&aus_v2, 2);
    // Contiguous standard WFD LPCM: 1024 + 1024 = 2048 samples -> 480 + 480 + 480 + 480 + 80 = 5 chunks!
    wait_aus(&aus_wfd, 5);
    let t_960 = hub.timeline().target_playout_us_for_sample(960).unwrap();
    let t_1024 = hub.timeline().target_playout_us_for_sample(1_024).unwrap();

    hub.stop_all();
    stop_v2.store(true, std::sync::atomic::Ordering::Release);
    stop_wfd.store(true, std::sync::atomic::Ordering::Release);
    h_v2.join().unwrap();
    h_wfd.join().unwrap();
    e_v2.stop();
    e_wfd.stop();

    let v2_got = aus_v2.lock().unwrap().clone();
    assert_eq!(v2_got.len(), 2);
    assert!(v2_got[1].pes_pts_us > v2_got[0].pes_pts_us);
    assert!((v2_got[1].wire_time_offset_us + v2_got[1].pes_pts_us).abs_diff(t_1024) <= 20);
    assert!((v2_got[1].wire_time_offset_us + v2_got[1].v2_inner_pts_us.unwrap()).abs_diff(t_1024) <= 20);

    let wfd_got = aus_wfd.lock().unwrap().clone();
    assert_eq!(wfd_got.len(), 5);
    for w in wfd_got.windows(2) {
        assert!(w[1].pes_pts_us > w[0].pes_pts_us, "WFD LPCM PES PTS rewound: {w:?}");
    }
    assert!((wfd_got[2].wire_time_offset_us + wfd_got[2].pes_pts_us).abs_diff(t_960) <= 20);
}

#[test]
fn loopback_f5_dual_in_flight_play_out_of_order_200_never_overrides_newer_455() {
    // [F5] dual in-flight PLAY regression (both out-of-order and in-order responses):
    // 1. Two PLAY(None) requests in flight (CSeq 7 and CSeq 9): receiver replies `9 -> 455` FIRST,
    //    then late `7 -> 200 OK`. `is_play_rejected()` MUST stay `true`, `wait_for_play_ack` MUST
    //    reject, and `broadcast_live_synced` MUST suppress media (0 wire frames) until a NEW
    //    `resume()` (CSeq 11) receives `11 -> 200 OK`!
    // 2. In-order dual PLAY (CSeq 13 and CSeq 15): `13 -> 200 OK` followed by `15 -> 455` leaves
    //    `is_play_rejected() == true` and gates media until `17 -> 200 OK`!
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta};

    let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<(u32, &'static str)>();
    let seen_play_cseqs = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u32>::new()));
    let seen_play_rx = std::sync::Arc::clone(&seen_play_cseqs);
    let wire_pts = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    let wire_pts_rx = std::sync::Arc::clone(&wire_pts);
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_rx = std::sync::Arc::clone(&stop);

    // Absolute initial offset (>= 60_000_000) so `resume()` sends offset-less `PLAY(None)`.
    let abs_o = 1_000_250_001u64;
    let mut eng = MiPlayStreamEngine::new(
        Ipv4Addr::LOCALHOST,
        false,
        AudioCodecPreference::AacOnly,
        abs_o,
    );
    eng.start(0).unwrap();
    let port = eng.control_port();
    let m3 = "wfd_audio_codecs: AAC 00000001 00\r\nwfd_video_formats: none\r\nwfd_client_rtp_ports: RTP/AVP/TCP;interleaved mode=play\r\n";

    let rx_h = thread::spawn(move || {
        let (mut sock, mut buf, _) = handshake_capturing_initial_time_offset(port, m3);
        sock.set_read_timeout(Some(Duration::from_millis(10))).unwrap();
        let mut tmp = [0u8; 4096];
        while !stop_rx.load(std::sync::atomic::Ordering::Acquire) {
            while let Ok((cseq, status)) = cmd_rx.try_recv() {
                let resp = format!("RTSP/1.0 {}\r\nCSeq: {}\r\n\r\n", status, cseq);
                let _ = sock.write_all(resp.as_bytes());
            }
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
                                    let pts_90k = decode_wire_pes_pts_90khz(&pkt[off + 9..off + 14]);
                                    wire_pts_rx
                                        .lock()
                                        .unwrap()
                                        .push((pts_90k as u128 * 1_000_000 / 90_000) as u64);
                                }
                            }
                        }
                    }
                    buf.drain(..4 + len);
                } else if let Some((msg, consumed)) = RtspMessage::try_decode(&buf) {
                    buf.drain(..consumed);
                    if let Some(cseq) = msg.cseq() {
                        let body = String::from_utf8_lossy(&msg.body);
                        if msg.start_line.starts_with("SET_PARAMETER ")
                            && body.contains("wfd_trigger_method: PLAY")
                        {
                            seen_play_rx.lock().unwrap().push(cseq);
                        } else {
                            let _ = sock.write_all(
                                format!("RTSP/1.0 200 OK\r\nCSeq: {}\r\n\r\n", cseq).as_bytes(),
                            );
                        }
                    }
                } else {
                    break;
                }
            }
            match sock.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(ref e)
                    if e.kind() == std::io::ErrorKind::WouldBlock
                        || e.kind() == std::io::ErrorKind::TimedOut
                        || e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => break,
            }
        }
    });
    wait_until_streaming(&eng);

    let wait_plays = |n: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while seen_play_cseqs.lock().unwrap().len() < n && Instant::now() < dl {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(seen_play_cseqs.lock().unwrap().len() >= n);
    };
    let wait_pts = |n: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while wire_pts.lock().unwrap().len() < n && Instant::now() < dl {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(wire_pts.lock().unwrap().len() >= n);
    };

    let base_cap = abs_o + 64_000 - 250_000;
    let mut hub = MiPlayGroupSession::default();
    hub.enable_sync_timeline(250_000);
    hub.attach_live(1, 0, &eng, 64_000).unwrap();

    // Frame 0 hits wire.
    let au0 = make_tagged_adts_frame(0);
    assert_eq!(
        hub.broadcast_live_synced(
            1,
            &au0,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 0,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap),
            },
            false,
        )
        .unwrap()
        .delivered,
        1
    );
    wait_pts(1);

    // Part 1: Out-of-order dual PLAY (7 & 9 in flight): reply `9 -> 455` FIRST, then late `7 -> 200`!
    let seq0 = eng.play_ack_seq();
    eng.pause().unwrap();
    eng.resume().unwrap(); // PLAY #1 (CSeq 7)
    eng.pause().unwrap();
    eng.resume().unwrap(); // PLAY #2 (CSeq 9)
    wait_plays(2);
    let (cseq_a, cseq_b) = {
        let v = seen_play_cseqs.lock().unwrap();
        (v[0], v[1])
    };
    assert!(cseq_b > cseq_a);

    // Reply newer `cseq_b -> 455` first!
    cmd_tx.send((cseq_b, "455 Method Not Valid")).unwrap();
    let dl_r = Instant::now() + Duration::from_secs(2);
    while !eng.is_play_rejected() && Instant::now() < dl_r {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(eng.is_play_rejected());

    // Now reply older `cseq_a -> 200 OK`: MUST NOT clear `is_play_rejected()` or advance `play_ack_seq`!
    cmd_tx.send((cseq_a, "200 OK")).unwrap();
    let dl_p = Instant::now() + Duration::from_secs(2);
    while eng.is_play_pending() && Instant::now() < dl_p {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(
        eng.is_play_rejected(),
        "stale PLAY {cseq_a} 200 OK MUST NOT override newer PLAY {cseq_b} 455 rejection"
    );
    assert_eq!(eng.play_ack_seq(), seq0);
    assert!(eng.wait_for_play_ack(seq0, Duration::from_millis(50)).is_err());

    // Media MUST stay suppressed (0 wire frames)!
    let au1 = make_tagged_adts_frame(1_024);
    let rep1 = hub
        .broadcast_live_synced(
            1,
            &au1,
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
    assert_eq!(rep1.delivered, 0);
    assert_eq!(rep1.suppressed_gated, 1);
    assert_eq!(wire_pts.lock().unwrap().len(), 1);

    // Fresh `resume()` (CSeq 11) -> `11 -> 200 OK` DOES clear `play_rejected` and resumes media!
    eng.resume().unwrap();
    wait_plays(3);
    let cseq_c = seen_play_cseqs.lock().unwrap()[2];
    assert!(cseq_c > cseq_b);
    cmd_tx.send((cseq_c, "200 OK")).unwrap();
    eng.wait_for_play_ack(seq0, Duration::from_secs(2)).unwrap();
    assert!(!eng.is_play_rejected());

    let au2 = make_tagged_adts_frame(2_048);
    assert_eq!(
        hub.broadcast_live_synced(
            1,
            &au2,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 2_048,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 42_666),
            },
            false,
        )
        .unwrap()
        .delivered,
        1
    );
    wait_pts(2);

    // Part 2: In-order dual PLAY (`d -> 200`, then `e -> 455`) MUST leave `is_play_rejected == true`!
    eng.pause().unwrap();
    eng.resume().unwrap();
    eng.pause().unwrap();
    eng.resume().unwrap();
    wait_plays(5);
    let (cseq_d, cseq_e) = {
        let v = seen_play_cseqs.lock().unwrap();
        (v[3], v[4])
    };
    cmd_tx.send((cseq_d, "200 OK")).unwrap();
    cmd_tx.send((cseq_e, "455 Method Not Valid")).unwrap();
    let dl_io = Instant::now() + Duration::from_secs(2);
    while (eng.is_play_pending() || !eng.is_play_rejected()) && Instant::now() < dl_io {
        thread::sleep(Duration::from_millis(2));
    }
    assert!(eng.is_play_rejected());
    let au3 = make_tagged_adts_frame(3_072);
    let rep3 = hub
        .broadcast_live_synced(
            1,
            &au3,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 3_072,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 64_000),
            },
            false,
        )
        .unwrap();
    assert_eq!(rep3.delivered, 0);
    assert_eq!(rep3.suppressed_gated, 1);

    // Final `resume()` (`f -> 200`) restores delivery!
    let seq_before_f = eng.play_ack_seq();
    eng.resume().unwrap();
    wait_plays(6);
    let cseq_f = seen_play_cseqs.lock().unwrap()[5];
    cmd_tx.send((cseq_f, "200 OK")).unwrap();
    eng.wait_for_play_ack(seq_before_f, Duration::from_secs(2))
        .unwrap();
    assert!(!eng.is_play_rejected());
    let au4 = make_tagged_adts_frame(4_096);
    assert_eq!(
        hub.broadcast_live_synced(
            1,
            &au4,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 4_096,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(base_cap + 85_333),
            },
            false,
        )
        .unwrap()
        .delivered,
        1
    );
    wait_pts(3);

    hub.stop_all();
    stop.store(true, std::sync::atomic::Ordering::Release);
    rx_h.join().unwrap();
    eng.stop();
}

#[test]
fn loopback_f9_multi_au_private_lpcm_probe_never_rewinds_public_wire_pts() {
    // [F9] multi-AU private LPCM probe regression (BOTH V2 LPCM and standard WFD LPCM):
    // 1. V2 LPCM: public `s=0, n=1024`, then private `s=1024, n=2048` (emits 2 wire AUs at
    //    `T(1024)-O` and `T(2048)-O`). Subsequent public `s=1024` MUST NOT rewind wire PTS back
    //    to `T(1024)-O` (it gates cleanly instead), and subsequent public `s=3072` keeps wire PTS
    //    strictly monotonic!
    // 2. Standard WFD LPCM: public `s=0, n=480`, then private `s=480, n=960` (emits 2 wire AUs at
    //    `T(480)-O` and `T(960)-O`). Subsequent public `s=480` MUST NOT rewind wire PTS back to
    //    `T(480)-O`, and all wire PES PTS remain strictly monotonic!
    use miplay_core::{MiPlayGroupSession, SourceFrameMeta};

    let wait_aus = |vec: &std::sync::Mutex<Vec<ReassembledLpcmAu>>, min_n: usize| {
        let dl = Instant::now() + Duration::from_secs(3);
        while vec.lock().unwrap().len() < min_n && Instant::now() < dl {
            thread::sleep(Duration::from_millis(2));
        }
        assert!(vec.lock().unwrap().len() >= min_n);
    };

    // --- V2 LPCM ---
    let (mut e_v2, stop_v2, aus_v2, h_v2) = spawn_reassembling_lpcm_receiver(true, 250_000);
    let o_v2 = e_v2.clock_anchor().0;
    let cap_v2 = o_v2 + 64_000 - 250_000;
    let mut hub_v2 = MiPlayGroupSession::default();
    hub_v2.enable_sync_timeline(250_000);
    hub_v2.attach_live(1, 0, &e_v2, 64_000).unwrap();

    let v2_pub0 = make_sample_indexed_pcm(0, 1_024, 0x1111);
    assert_eq!(
        hub_v2
            .broadcast_live_synced(
                1,
                &v2_pub0,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_v2),
                },
                false,
            )
            .unwrap()
            .delivered,
        1
    );
    wait_aus(&aus_v2, 1);

    // Multi-AU private probe: 2048 samples splits into TWO 1024-sample wire AUs!
    let v2_priv_2048 = make_sample_indexed_pcm(1_024, 2_048, 0x2222);
    assert_eq!(
        hub_v2
            .broadcast_live_synced(
                1,
                &v2_priv_2048,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_024,
                    sample_count: 2_048,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_v2 + 21_333),
                },
                true,
            )
            .unwrap()
            .delivered,
        1
    );
    wait_aus(&aus_v2, 3);

    // Attempting public `s=1024` MUST NOT emit a rewound wire PTS (85_322 < 106_655)!
    let v2_pub1 = make_sample_indexed_pcm(1_024, 1_024, 0x3333);
    let rep_v2_rewind = hub_v2
        .broadcast_live_synced(
            1,
            &v2_pub1,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 1_024,
                sample_count: 1_024,
                source_rate: 48_000,
                capture_clock_us: Some(cap_v2 + 21_333),
            },
            false,
        )
        .unwrap();
    assert_eq!(
        rep_v2_rewind.delivered, 0,
        "public V2 frame after multi-AU private probe must NOT emit rewound wire PTS"
    );
    assert_eq!(rep_v2_rewind.suppressed_gated, 1);
    assert_eq!(rep_v2_rewind.reanchor_plans.len(), 1);
    // Complete reanchor and emit public `s=2048` -> wire PTS stays strictly monotonic!
    let plan_v2 = rep_v2_rewind.reanchor_plans[0];
    e_v2.update_time_offset_us(plan_v2.required_time_offset_us)
        .unwrap();
    e_v2.wait_for_time_offset_ack(plan_v2.base_commit_seq, Duration::from_secs(2))
        .unwrap();
    hub_v2
        .confirm_member_reanchor(1, plan_v2.generation, plan_v2.required_time_offset_us)
        .unwrap();
    let v2_pub2 = make_sample_indexed_pcm(3_072, 1_024, 0x4444);
    assert_eq!(
        hub_v2
            .broadcast_live_synced(
                1,
                &v2_pub2,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 3_072,
                    sample_count: 1_024,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_v2 + 64_000),
                },
                false,
            )
            .unwrap()
            .delivered,
        1
    );
    wait_aus(&aus_v2, 4);

    hub_v2.stop_all();
    stop_v2.store(true, std::sync::atomic::Ordering::Release);
    h_v2.join().unwrap();
    e_v2.stop();

    let v2_got = aus_v2.lock().unwrap().clone();
    assert_eq!(v2_got.len(), 4);
    for w in v2_got.windows(2) {
        assert!(
            w[1].pes_pts_us >= w[0].pes_pts_us,
            "V2 LPCM wire PES PTS rewound after multi-AU private probe: {} -> {}",
            w[0].pes_pts_us,
            w[1].pes_pts_us
        );
    }

    // --- Standard WFD LPCM ---
    let (mut e_wfd, stop_wfd, aus_wfd, h_wfd) = spawn_reassembling_lpcm_receiver(false, 250_000);
    let o_wfd = e_wfd.clock_anchor().0;
    let cap_wfd = o_wfd + 64_000 - 250_000;
    let mut hub_wfd = MiPlayGroupSession::default();
    hub_wfd.enable_sync_timeline(250_000);
    hub_wfd.attach_live(1, 0, &e_wfd, 64_000).unwrap();

    let wfd_pub0 = make_sample_indexed_pcm(0, 480, 0x5555);
    assert_eq!(
        hub_wfd
            .broadcast_live_synced(
                1,
                &wfd_pub0,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 0,
                    sample_count: 480,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_wfd),
                },
                false,
            )
            .unwrap()
            .delivered,
        1
    );
    wait_aus(&aus_wfd, 1);

    // Multi-AU WFD private probe: 960 samples splits into TWO 480-sample wire AUs!
    let wfd_priv_960 = make_sample_indexed_pcm(480, 960, 0x6666);
    assert_eq!(
        hub_wfd
            .broadcast_live_synced(
                1,
                &wfd_priv_960,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 480,
                    sample_count: 960,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_wfd + 10_000),
                },
                true,
            )
            .unwrap()
            .delivered,
        1
    );
    wait_aus(&aus_wfd, 3);

    // Attempting public `s=480` MUST NOT emit a rewound wire PTS (`74_000 < 84_000`)!
    let wfd_pub1 = make_sample_indexed_pcm(480, 480, 0x7777);
    let rep_wfd_rewind = hub_wfd
        .broadcast_live_synced(
            1,
            &wfd_pub1,
            SourceFrameMeta {
                source_epoch: 1,
                first_sample: 480,
                sample_count: 480,
                source_rate: 48_000,
                capture_clock_us: Some(cap_wfd + 10_000),
            },
            false,
        )
        .unwrap();
    assert_eq!(
        rep_wfd_rewind.delivered, 0,
        "public WFD frame after multi-AU private probe must NOT emit rewound wire PTS"
    );
    assert_eq!(rep_wfd_rewind.suppressed_gated, 1);
    assert_eq!(rep_wfd_rewind.reanchor_plans.len(), 1);
    let plan_wfd = rep_wfd_rewind.reanchor_plans[0];
    e_wfd
        .update_time_offset_us(plan_wfd.required_time_offset_us)
        .unwrap();
    e_wfd
        .wait_for_time_offset_ack(plan_wfd.base_commit_seq, Duration::from_secs(2))
        .unwrap();
    hub_wfd
        .confirm_member_reanchor(1, plan_wfd.generation, plan_wfd.required_time_offset_us)
        .unwrap();
    let wfd_pub2 = make_sample_indexed_pcm(1_440, 480, 0x8888);
    assert_eq!(
        hub_wfd
            .broadcast_live_synced(
                1,
                &wfd_pub2,
                SourceFrameMeta {
                    source_epoch: 1,
                    first_sample: 1_440,
                    sample_count: 480,
                    source_rate: 48_000,
                    capture_clock_us: Some(cap_wfd + 30_000),
                },
                false,
            )
            .unwrap()
            .delivered,
        1
    );
    wait_aus(&aus_wfd, 4);

    hub_wfd.stop_all();
    stop_wfd.store(true, std::sync::atomic::Ordering::Release);
    h_wfd.join().unwrap();
    e_wfd.stop();

    let wfd_got = aus_wfd.lock().unwrap().clone();
    assert_eq!(wfd_got.len(), 4);
    for w in wfd_got.windows(2) {
        assert!(
            w[1].pes_pts_us >= w[0].pes_pts_us,
            "WFD LPCM wire PES PTS rewound after multi-AU private probe: {} -> {}",
            w[0].pes_pts_us,
            w[1].pes_pts_us
        );
    }
}

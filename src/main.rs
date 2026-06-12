use anyhow::Result;
use axum::{
    extract::ws::{Message, WebSocket, WebSocketUpgrade},
    routing::get,
    Router,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::Mutex;
use tower_http::cors::CorsLayer;
use tracing::{info, warn};
use webrtc::{
    api::{APIBuilder, setting_engine::SettingEngine},
    ice::{mdns::MulticastDnsMode, network_type::NetworkType},
    ice_transport::{ice_candidate::RTCIceCandidateInit, ice_server::RTCIceServer},
    peer_connection::{
        configuration::RTCConfiguration, peer_connection_state::RTCPeerConnectionState,
        sdp::session_description::RTCSessionDescription,
    },
};
use webrtc::api::media_engine::MediaEngine;
use webrtc::rtp_transceiver::rtp_codec::RTPCodecType;

use webrtc_server::ffmpeg::FfmpegWriter;

#[derive(Serialize, Deserialize)]
struct Signal {
    #[serde(rename = "type")]
    msg_type: Option<String>,
    sdp: Option<String>,

    candidate: Option<RTCIceCandidateInit>,
}

async fn handle_connection(ws: WebSocket) -> Result<()> {
    let (tx, mut rx) = ws.split();
    let tx = Arc::new(Mutex::new(tx));

    let mut setting_engine = SettingEngine::default();
    // setting_engine.set_network_types(vec![NetworkType::Udp4]);
    // setting_engine.set_include_loopback_candidate(true);
    setting_engine.set_ice_multicast_dns_mode(MulticastDnsMode::QueryOnly);
    // setting_engine.set_interface_filter(Box::new(|iface| {
    //     iface.contains("wlan0")
    // }));
    // setting_engine.set_multicast_dns_host_name("0.0.0.0".to_owned());

    let mut m = MediaEngine::default();
    m.register_default_codecs()?;   // <-- this is the critical missing call

    let api = APIBuilder::new()
        .with_media_engine(m)
        .with_setting_engine(setting_engine)
        .build();

    // Create RTC peer connection configuration
    // let config = RTCConfiguration {
    //     ice_servers: vec![RTCIceServer {
    //         urls: vec!["stun:stun.fitauto.ru:3478".to_owned()],
    //         ..Default::default()
    //     }],
    //     ..Default::default()
    // };

    let pc = Arc::new(api.new_peer_connection(RTCConfiguration::default()).await?);

    pc.on_negotiation_needed(Box::new(|| {
        info!("negotiation_needed");
        Box::pin(async {})
    }));

    pc.on_ice_gathering_state_change(Box::new(|s| {
        info!("ICE Gathering state: {:?}", s);
        Box::pin(async {})
    }));

    pc.on_ice_connection_state_change(Box::new(|s| {
        info!("ICE state: {:?}", s);
        Box::pin(async {})
    }));

    pc.on_peer_connection_state_change(Box::new(|s| {
        info!("PC state: {:?}", s);
        Box::pin(async {})
    }));

    //
    // ICE -> Browser
    //
    let ws_tx = tx.clone();

    pc.on_ice_candidate(Box::new(move |c| {
        let ws_tx = ws_tx.clone();

        Box::pin(async move {
            match c {
                Some(c) => {
                    let json = c.to_json().unwrap();

                    info!("send {}", json.candidate);

                    let msg = Signal {
                        msg_type: Some(String::from("new-ice-candidate")),
                        sdp: None,
                        candidate: Some(json),
                    };

                    let txt = serde_json::to_string(&msg).unwrap();

                    let _ = ws_tx
                        .lock()
                        .await
                        .send(axum::extract::ws::Message::Text(txt.into()))
                        .await;
                }

                None => {
                    info!("ICE gathering complete");
                }
            }
        })
    }));

    //
    // FfmpegWriter lives on a dedicated thread because ffmpeg-next types are
    // not Send/Sync. The WebRTC callback queues VP8 payloads via mpsc.
    //
    let (vp8_tx, mut vp8_rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    let _writer_thread = std::thread::Builder::new()
        .name("ffmpeg-writer".into())
        .spawn(move || {
            let mut writer = match FfmpegWriter::new() {
                Ok(w) => w,
                Err(e) => {
                    warn!("FfmpegWriter init failed: {e}");
                    return;
                }
            };
            info!("FfmpegWriter started on dedicated thread");
            let mut frames: u64 = 0;
            while let Some(payload) = vp8_rx.blocking_recv() {
                if let Err(e) = writer.write(&payload) {
                    warn!("Error writing to ffmpeg: {e}");
                }
                frames += 1;
                if frames % 30 == 0 {
                    info!("FfmpegWriter processed {frames} frames");
                }
            }
            info!("FfmpegWriter thread exiting after {frames} frames");
        });

    //
    // Track reception
    //
    let vp8_tx_track = vp8_tx.clone();

    pc.on_track(Box::new(move |track, _, _| {
        let vp8_tx = vp8_tx_track.clone();
        Box::pin(async move {
            info!(
                "track received id={} codec={:?}",
                track.id(),
                track.codec().capability.mime_type
            );

            let mut frame_count: u64 = 0;

            loop {
                let (rtp_packet, _) = match track.read_rtp().await {
                    Ok(pkt) => pkt,
                    Err(e) => {
                        warn!("Error reading RTP: {}", e);
                        break;
                    }
                };

                let payload: Bytes = rtp_packet.payload;
                if vp8_tx.send(payload).is_err() {
                    warn!("FfmpegWriter channel closed; stopping track");
                    break;
                }

                frame_count += 1;
                if frame_count % 30 == 0 {
                    info!("Received {} frames", frame_count);
                }
            }
        })
    }));

    //
    // Signaling
    //
    while let Some(msg) = rx.next().await {
        let msg = msg?;

        if let axum::extract::ws::Message::Text(txt) = msg {
            let signal: Signal = serde_json::from_str(&txt)?;

            if let Some("offer") = signal.msg_type.as_deref() {
                let offer = RTCSessionDescription::offer(signal.sdp.unwrap())?;

                pc.set_remote_description(offer).await?;

                let answer = pc.create_answer(None).await?;

                pc.set_local_description(answer.clone()).await?;

                let reply = Signal {
                    msg_type: Some("answer".into()),
                    sdp: Some(answer.sdp),
                    candidate: None,
                };

                let txt = serde_json::to_string(&reply)?;

                tx.lock()
                    .await
                    .send(axum::extract::ws::Message::Text(txt.into()))
                    .await?;
            }

            if let Some(candidate) = signal.candidate {
                info!("receive {}", candidate.candidate);
                pc.add_ice_candidate(candidate).await?;
            }
        }
    }

    Ok(())
}

// const WIDTH: u32 = 640;
// const HEIGHT: u32 = 480;
// const FPS: u64 = 30;
//
// #[derive(Debug, Serialize, Deserialize, Clone)]
// struct SignalMessage {
//     #[serde(rename = "type")]
//     msg_type: Option<String>,
//     sdp: Option<String>,
//     candidate: Option<IceCandidate>,
// }
//
// #[derive(Debug, Serialize, Deserialize, Clone)]
// struct IceCandidate {
//     candidate: String,
//     #[serde(rename = "sdpMid")]
//     sdp_mid: Option<String>,
//     #[serde(rename = "sdpMLineIndex")]
//     sdp_mline_index: Option<u16>,
// }
//
// impl From<IceCandidate> for RTCIceCandidateInit {
//     fn from(val: IceCandidate) -> Self {
//         RTCIceCandidateInit {
//             candidate: val.candidate,
//             sdp_mid: val.sdp_mid,
//             sdp_mline_index: val.sdp_mline_index,
//             ..Default::default()
//         }
//     }
// }
//
// struct FfmpegWriter {
//     child: Child,
// }
//
// impl FfmpegWriter {
//     fn new() -> Result<Self> {
//         let child = std::process::Command::new("ffmpeg")
//             .args([
//                 "-f", "rawvideo",
//                 "-pix_fmt", "bgr24",
//                 "-s", &format!("{WIDTH}x{HEIGHT}"),
//                 "-r", &FPS.to_string(),
//                 "-i", "-",
//                 "-f", "v4l2",
//                 "/dev/video10",
//             ])
//             .stdin(Stdio::piped())
//             .spawn()?;
//
//         Ok(Self { child })
//     }
//
//     fn write(&mut self, data: &[u8]) -> Result<()> {
//         use std::io::Write;
//         if let Some(ref mut stdin) = self.child.stdin {
//             stdin.write_all(data)?;
//             stdin.flush()?;
//         }
//         Ok(())
//     }
// }
//
// impl Drop for FfmpegWriter {
//     fn drop(&mut self) {
//         let _ = self.child.kill();
//     }
// }
//
// async fn handle_connection(ws: WebSocket) {
//     let (ws_sender, mut ws_receiver) = ws.split();
//     let ws_tx = Arc::new(tokio::sync::Mutex::new(ws_sender));
//
//     let mut setting_engine = SettingEngine::default();
//     setting_engine.set_network_types(vec![NetworkType::Udp4]);
//     setting_engine.set_include_loopback_candidate(true);
//
//     let api = APIBuilder::new()
//         .with_setting_engine(setting_engine)
//         .build();
//
//     let config = RTCConfiguration {
//         ice_servers: vec![],
//         ..Default::default()
//     };
//
//     let peer_connection = match api.new_peer_connection(config).await {
//         Ok(pc) => Arc::new(pc),
//         Err(e) => {
//             warn!("Failed to create peer connection: {}", e);
//             return;
//         }
//     };
//
//     let pc = Arc::clone(&peer_connection);
//     let ffmpeg = Arc::new(RwLock::new(None::<FfmpegWriter>));
//     let pending_candidates: Arc<RwLock<Vec<IceCandidate>>> = Arc::new(RwLock::new(Vec::new()));
//
//     // Handle connection state changes
//     let ff_clone = Arc::clone(&ffmpeg);
//     let pc_clone = Arc::clone(&peer_connection);
//     peer_connection
//         .on_peer_connection_state_change(Box::new(move |state| {
//             let ff = Arc::clone(&ff_clone);
//             let pc = Arc::clone(&pc_clone);
//             Box::pin(async move {
//                 info!("Peer connection state: {:?}", state);
//                 if state == RTCPeerConnectionState::Closed || state == RTCPeerConnectionState::Failed {
//                     let mut f = ff.write().await;
//                     *f = None;
//                 }
//                 if state == RTCPeerConnectionState::Connected {
//                     if let Some(rd) = pc.remote_description().await {
//                         info!("Remote description SDP type: {:?}", rd.sdp_type);
//                     }
//                 }
//             })
//         }));
//
//     // Send ICE candidates to browser
//     let ws_tx_clone = Arc::clone(&ws_tx);
//     peer_connection
//         .on_ice_candidate(Box::new(move |candidate| {
//             let ws_tx = Arc::clone(&ws_tx_clone);
//             Box::pin(async move {
//                 if let Some(c) = candidate {
//                     if let Ok(init) = c.to_json() {
//                         info!("Sending local ICE candidate: {}", init.candidate);
//                         let msg = SignalMessage {
//                             msg_type: None,
//                             sdp: None,
//                             candidate: Some(IceCandidate {
//                                 candidate: init.candidate,
//                                 sdp_mid: init.sdp_mid,
//                                 sdp_mline_index: init.sdp_mline_index,
//                             }),
//                         };
//                         let mut tx = ws_tx.lock().await;
//                         let _ = tx
//                             .send(Message::Text(serde_json::to_string(&msg).unwrap().into()))
//                             .await;
//                     }
//                 }
//             })
//         }));
//
//     // Handle incoming tracks
//     let ff_clone = Arc::clone(&ffmpeg);
//     peer_connection
//         .on_track(Box::new(move |track, _, _| {
//             let ff = Arc::clone(&ff_clone);
//
//             Box::pin(async move {
//                 info!("Track received: {:?}, kind: {:?}", track.id(), track.kind());
//
//                 let mut frame_count: u64 = 0;
//
//                 loop {
//                     let (rtp_packet, _) = match track.read_rtp().await {
//                         Ok(pkt) => pkt,
//                         Err(e) => {
//                             warn!("Error reading RTP: {}", e);
//                             break;
//                         }
//                     };
//
//                     let payload = &rtp_packet.payload;
//
//                     {
//                         let mut ff_guard = ff.write().await;
//                         if ff_guard.is_none() {
//                             *ff_guard = FfmpegWriter::new().ok();
//                             info!("FFmpeg process started");
//                         }
//
//                         if let Some(ref mut ff) = ff_guard.as_mut() {
//                             if let Err(e) = ff.write(payload) {
//                                 warn!("Error writing to ffmpeg: {}", e);
//                             }
//                         }
//                     }
//
//                     frame_count += 1;
//                     if frame_count % 30 == 0 {
//                         info!("Received {} frames", frame_count);
//                     }
//                 }
//             })
//         }));
//
//     // Handle signaling
//     info!("Waiting for signaling messages...");
//     while let Some(msg) = ws_receiver.next().await {
//         match msg {
//             Ok(Message::Text(text)) => {
//                 info!("Received message: {} bytes", text.len());
//                 let signal: SignalMessage = match serde_json::from_str(&text) {
//                     Ok(s) => s,
//                     Err(e) => {
//                         warn!("Failed to parse signal: {}", e);
//                         continue;
//                     }
//                 };
//
//                 match signal.msg_type.as_deref() {
//                     Some("offer") => {
//                         if let Some(sdp) = signal.sdp {
//                             info!("Processing offer");
//                             let desc = match RTCSessionDescription::offer(sdp) {
//                                 Ok(d) => d,
//                                 Err(e) => {
//                                     warn!("Failed to create offer: {}", e);
//                                     continue;
//                                 }
//                             };
//
//                             if let Err(e) = pc.set_remote_description(desc).await {
//                                 warn!("Failed to set remote description: {}", e);
//                                 continue;
//                             }
//                             info!("Remote description set");
//
//                             // Add pending candidates
//                             {
//                                 let mut pending = pending_candidates.write().await;
//                                 for candidate in pending.drain(..) {
//                                     if let Err(e) = pc.add_ice_candidate(candidate.into()).await {
//                                         warn!("Failed to add pending ICE candidate: {}", e);
//                                     } else {
//                                         info!("Added pending ICE candidate");
//                                     }
//                                 }
//                             }
//
//                             let answer = match pc.create_answer(None).await {
//                                 Ok(a) => a,
//                                 Err(e) => {
//                                     warn!("Failed to create answer: {}", e);
//                                     continue;
//                                 }
//                             };
//
//                             if let Err(e) = pc.set_local_description(answer.clone()).await {
//                                 warn!("Failed to set local description: {}", e);
//                                 continue;
//                             }
//                             info!("Answer created and local description set");
//
//                             let response = SignalMessage {
//                                 msg_type: Some(answer.sdp_type.to_string()),
//                                 sdp: Some(answer.sdp),
//                                 candidate: None,
//                             };
//
//                             let mut tx = ws_tx.lock().await;
//                             if let Err(e) = tx
//                                 .send(Message::Text(
//                                     serde_json::to_string(&response).unwrap().into(),
//                                 ))
//                                 .await
//                             {
//                                 warn!("Failed to send answer: {}", e);
//                             } else {
//                                 info!("Answer sent");
//                             }
//                         }
//                     }
//                     _ => {
//                         if let Some(candidate) = signal.candidate {
//                             info!("Received ICE candidate: {}", candidate.candidate);
//
//                             // Check if it's an mDNS candidate
//                             if candidate.candidate.contains(".local") {
//                                 info!("Skipping mDNS candidate (privacy mode)");
//                                 continue;
//                             }
//
//                             let has_remote = pc.remote_description().await.is_some();
//
//                             if has_remote {
//                                 if let Err(e) = pc.add_ice_candidate(candidate.clone().into()).await {
//                                     warn!("Failed to add ICE candidate: {}", e);
//                                 } else {
//                                     info!("Added ICE candidate from {}", candidate.candidate);
//                                 }
//                             } else {
//                                 let mut pending = pending_candidates.write().await;
//                                 pending.push(candidate);
//                                 info!("Queued ICE candidate (no remote desc)");
//                             }
//                         }
//                     }
//                 }
//             }
//             Ok(Message::Close(_)) => {
//                 info!("WebSocket closed");
//                 break;
//             }
//             Err(e) => {
//                 warn!("WebSocket error: {}", e);
//                 break;
//             }
//             _ => {}
//         }
//     }
//
//     let _ = pc.close().await;
//     info!("Peer connection closed");
// }

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let app = Router::new()
        .route(
            "/ws",
            get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(async |ws| {
                    let _ = handle_connection(ws).await;
                })
            }),
        )
        .layer(CorsLayer::permissive());

    let addr: SocketAddr = "0.0.0.0:8000".parse().unwrap();
    info!("Server listening on {}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}

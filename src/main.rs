use anyhow::Result;
use axum::{
    Router,
    extract::ws::{WebSocket, WebSocketUpgrade},
    routing::get,
};
use futures_util::{SinkExt, StreamExt};
use rtp::packet::Packet;
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    sync::Arc,
};
use tokio::sync::Mutex;
use tower_http::cors::CorsLayer;
use tracing::{error, info, warn};
use v4l::{Device, Format, FourCC, buffer::Type, io::mmap::Stream, video::Output};
use webrtc::{
    api::{
        APIBuilder, interceptor_registry::register_default_interceptors,
        setting_engine::SettingEngine,
        media_engine::MediaEngine,
    },
    ice::mdns::MulticastDnsMode,
    ice_transport::ice_candidate::RTCIceCandidateInit,
    interceptor::registry::Registry,
    media::io::{ivf_reader::IVFFileHeader},
    peer_connection::{
        configuration::RTCConfiguration,
        sdp::session_description::RTCSessionDescription,
    },
};
use webrtc_server::writer::DeviceWriter;

#[derive(Serialize, Deserialize)]
struct Signal {
    #[serde(rename = "type")]
    msg_type: Option<String>,
    sdp: Option<String>,

    candidate: Option<RTCIceCandidateInit>,
}

enum Cmd {
    New(Packet),
    Repeat,
}

fn v4l_stream(path: &str) -> Result<Stream<'_>> {
    let dev = Device::with_path(path)?;

    // Tell the device what we're about to write.
    let fmt = Format::new(320, 240, FourCC::new(b"YUYV"));
    let _ = dev.set_format(&fmt)?;

    // MMAP'd output stream: Stream<'_, Mmap> is also used for output devices,
    // the buffer Type tells the kernel which queue to use.
    Stream::new(&dev, Type::VideoOutput).map_err(anyhow::Error::new)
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

    let mut media_engine = MediaEngine::default();
    media_engine.register_default_codecs()?; // <-- this is the critical missing call

    let registry = Registry::default();
    register_default_interceptors(registry, &mut media_engine)?;

    let api = APIBuilder::new()
        .with_media_engine(media_engine)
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

    let is_vp9 = false;

    let (tx_track, mut rx_track) = tokio::sync::mpsc::unbounded_channel::<Packet>();

    let tx_track = tx_track.clone();
    pc.on_track(Box::new(move |track, _, _| {
        let tx_track = tx_track.clone();

        Box::pin(async move {
            info!(
                "track received id={} codec={:?}",
                track.id(),
                track.codec().capability.mime_type
            );

            loop {
                let (rtp_packet, _) = match track.read_rtp().await {
                    Ok(pkt) => pkt,
                    Err(e) => {
                        warn!("Error reading RTP: {}", e);
                        break;
                    }
                };

                let _ = tx_track.send(rtp_packet);
            }
        })
    }));

    let (cmd_tx, cmd_rx) = std::sync::mpsc::channel::<Cmd>();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();

    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(tokio::time::Duration::from_millis(33)); // ~30 FPS
        loop {
            tokio::select! {
                Some(pkt) = rx_track.recv() => cmd_tx.send(Cmd::New(pkt)).unwrap(),
                _ = ticker.tick() => cmd_tx.send(Cmd::Repeat).unwrap(),
                _ = &mut stop_rx => break,
            }
        }
    });

    tokio::task::spawn_blocking(move || {
        let mut writer: Option<DeviceWriter<Stream>> = None;

        for cmd in cmd_rx {
            match cmd {
                Cmd::New(rtp_packet) => {
                    let payload = &rtp_packet.payload;
                    let marker = rtp_packet.header.marker;
                    info!(
                        "{:?} {} {}",
                        rtp_packet.header.timestamp,
                        marker,
                        payload.len()
                    );

                    if writer.is_none() {
                        match v4l_stream("/dev/video10") {
                            Ok(stream) => {
                                writer = DeviceWriter::new(
                                    stream,
                                    &IVFFileHeader {
                                        signature: *b"DKIF",                               // 0-3
                                        version: 0,                                        // 4-5
                                        header_size: 32,                                   // 6-7
                                        four_cc: if is_vp9 { *b"VP90" } else { *b"VP80" }, // 8-11
                                        width: 640,                                        // 12-13
                                        height: 480,                                       // 14-15
                                        timebase_denominator: 30,                          // 16-19
                                        timebase_numerator: 1,                             // 20-23
                                        num_frames: 900,                                   // 24-27
                                        unused: 0,                                         // 28-31
                                    },
                                )
                                .ok();
                            }
                            Err(e) => {
                                error!("Unable to open stream: {e}");
                            }
                        };
                    }

                    if let Some(w) = writer.as_mut() {
                        if let Err(e) = w.write_rtp(&rtp_packet) {
                            error!("write_rtp error: {e}");
                        }
                    }
                }
                Cmd::Repeat => {
                    if let Some(w) = writer.as_mut() {
                        if let Err(e) = w.write_last() {
                            error!("write_rtp repeat error: {e}");
                        }
                    }
                }
            }
        }
    });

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

    let _ = stop_tx.send(());     // break the producer
    Ok(())
}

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

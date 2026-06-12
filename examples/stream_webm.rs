//! Stream a local .webm/.mp4 file into a v4l2 loopback device.
//!
//! Usage:
//!   cargo run --example stream_webm -- sample-5s-720p.webm /dev/video10
//!
//! Prereq:
//!   sudo modprobe v4l2loopback video_nr=10 card_label="v4l2loopback" exclusive_caps=1

use anyhow::{Context, Result};
use ffmpeg_next as ffmpeg;
use std::time::{Duration, Instant};
use webrtc_server::ffmpeg::{FfmpegWriter, PassThrough};

fn main() -> Result<()> {
    ffmpeg::init()?;

    let path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "sample-5s-720p.webm".into());
    let device = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "/dev/video10".into());
    let realtime = std::env::args().any(|a| a == "--re" || a == "-re");

    println!("Streaming {path} -> {device} (realtime={realtime})");

    let mut ictx = ffmpeg::format::input(&path).with_context(|| format!("open {path}"))?;
    let input_stream = ictx
        .streams()
        .best(ffmpeg::media::Type::Video)
        .context("no video stream")?;
    let video_index = input_stream.index();
    let time_base = input_stream.time_base();

    let decoder_ctx =
        ffmpeg::codec::context::Context::from_parameters(input_stream.parameters())?;
    let mut decoder = decoder_ctx.decoder().video()?;

    let width = decoder.width() as u32;
    let height = decoder.height() as u32;
    let codec_id = decoder.codec().map(|c| c.id());
    println!("{width}x{height} codec={codec_id:?}");

    let mut writer = FfmpegWriter::with_processor(&device, width, height, PassThrough)?;
    let mut frame = ffmpeg::frame::Video::empty();

    let start = Instant::now();
    let mut frame_count: u64 = 0;

    for (stream, packet) in ictx.packets() {
        if stream.index() != video_index {
            continue;
        }
        decoder
            .send_packet(&packet)
            .context("decoder.send_packet")?;
        while decoder.receive_frame(&mut frame).is_ok() {
            if realtime {
                pace(frame.pts().unwrap_or(0), time_base, start);
            }
            writer.write_frame(&frame)?;
            frame_count += 1;
        }
    }

    decoder.send_eof()?;
    while decoder.receive_frame(&mut frame).is_ok() {
        writer.write_frame(&frame)?;
        frame_count += 1;
    }
    writer.flush()?;

    println!("wrote {frame_count} frames in {:?}", start.elapsed());
    Ok(())
}

fn pace(pts: i64, time_base: ffmpeg::Rational, start: Instant) {
    if pts <= 0 {
        return;
    }
    let seconds = pts as f64 * time_base.0 as f64 / time_base.1 as f64;
    let target = Duration::from_secs_f64(seconds);
    let elapsed = start.elapsed();
    if target > elapsed {
        std::thread::sleep(target - elapsed);
    }
}

use anyhow::{Context, Result};
use ffmpeg_next as ffmpeg;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

const EAGAIN: i32 = 11;

pub const DEFAULT_DEVICE: &str = "/dev/video10";
pub const DEFAULT_WIDTH: u32 = 640;
pub const DEFAULT_HEIGHT: u32 = 480;

/// Hook for per-frame processing (e.g. faceswap). Default is pass-through.
pub trait FrameProcessor: Send {
    fn process(&mut self, frame: &ffmpeg::frame::Video) -> Result<()>;
}

/// No-op processor.
pub struct PassThrough;

impl FrameProcessor for PassThrough {
    fn process(&mut self, _frame: &ffmpeg::frame::Video) -> Result<()> {
        Ok(())
    }
}

/// In-process VP8 → v4l2 writer.
///
/// Uses `ffmpeg-next` to decode VP8 packets, run an optional `FrameProcessor`
/// (e.g. faceswap), and stream YUV420 frames into a `v4l2loopback` device.
pub struct FfmpegWriter<P: FrameProcessor = PassThrough> {
    decoder: ffmpeg::decoder::Video,
    frame: ffmpeg::frame::Video,
    device: File,
    width: u32,
    height: u32,
    processor: P,
}

impl FfmpegWriter {
    /// Backwards-compatible default: 640×480, /dev/video10, no processor.
    pub fn new() -> Result<Self> {
        Self::with_processor(DEFAULT_DEVICE, DEFAULT_WIDTH, DEFAULT_HEIGHT, PassThrough)
    }
}

impl<P: FrameProcessor> FfmpegWriter<P> {
    pub fn with_processor(
        device: impl AsRef<Path>,
        width: u32,
        height: u32,
        processor: P,
    ) -> Result<Self> {
        ffmpeg::init().context("ffmpeg init")?;

        let device_path = device.as_ref().to_path_buf();
        let device_str = device_path
            .to_str()
            .context("device path is not valid UTF-8")?;

        // Best-effort: tell v4l2loopback to accept raw YUV420 at our size.
        // ffmpeg with -frames:v 1 sets VIDIOC_S_FMT, writes one black frame,
        // and exits. v4l2loopback keeps the format for subsequent writers.
        let _ = std::process::Command::new("ffmpeg")
            .args([
                "-f",
                "lavfi",
                "-i",
                &format!("color=c=black:s={width}x{height}:r=30"),
                "-pix_fmt",
                "yuv420p",
                "-f",
                "v4l2",
                "-frames:v",
                "1",
                "-loglevel",
                "error",
                device_str,
            ])
            .status();

        let codec = ffmpeg::codec::decoder::find(ffmpeg::codec::Id::VP8)
            .context("VP8 decoder not found")?;
        let context = ffmpeg::codec::context::Context::new_with_codec(codec);
        let decoder = context.decoder().video().context("create VP8 decoder")?;

        let device = OpenOptions::new()
            .write(true)
            .open(&device_path)
            .with_context(|| format!("open {}", device_path.display()))?;

        Ok(Self {
            decoder,
            frame: ffmpeg::frame::Video::empty(),
            device,
            width,
            height,
            processor,
        })
    }

    /// Feed one VP8 payload (e.g. a single RTP packet) to the decoder.
    /// Drains any complete frames and writes them to the v4l2 device.
    pub fn write(&mut self, vp8_payload: &[u8]) -> Result<()> {
        let mut packet = ffmpeg::Packet::copy(vp8_payload);
        packet.set_stream(0);
        self.decoder
            .send_packet(&packet)
            .context("decoder.send_packet")?;
        self.drain()
    }

    /// Write an already-decoded frame to the v4l2 device.
    /// Used by the example and by any pipeline that decodes outside this writer.
    pub fn write_frame(&mut self, frame: &ffmpeg::frame::Video) -> Result<()> {
        self.processor.process(frame)?;
        write_yuv420(&mut self.device, frame)
    }

    /// Signal end of stream to the decoder and drain remaining frames.
    pub fn flush(&mut self) -> Result<()> {
        self.decoder.send_eof().context("decoder.send_eof")?;
        self.drain()
    }

    fn drain(&mut self) -> Result<()> {
        loop {
            match self.decoder.receive_frame(&mut self.frame) {
                Ok(()) => self.handle_frame()?,
                Err(ffmpeg::Error::Eof) | Err(ffmpeg::Error::Other { errno: EAGAIN }) => break,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    fn handle_frame(&mut self) -> Result<()> {
        self.processor.process(&self.frame)?;
        write_yuv420(&mut self.device, &self.frame)
    }
}

impl<P: FrameProcessor> Drop for FfmpegWriter<P> {
    fn drop(&mut self) {
        let _ = self.flush();
    }
}

/// Write a Video frame to a v4l2 device as raw YUV420 (YU12).
/// Handles non-contiguous plane strides correctly.
fn write_yuv420(file: &mut File, frame: &ffmpeg::frame::Video) -> Result<()> {
    let w = frame.width() as usize;
    let h = frame.height() as usize;
    let y_stride = frame.stride(0);
    let u_stride = frame.stride(1);
    let v_stride = frame.stride(2);
    let y = frame.data(0);
    let u = frame.data(1);
    let v = frame.data(2);

    for row in 0..h {
        file.write_all(&y[row * y_stride..row * y_stride + w])?;
    }
    for row in 0..(h / 2) {
        file.write_all(&u[row * u_stride..row * u_stride + w / 2])?;
    }
    for row in 0..(h / 2) {
        file.write_all(&v[row * v_stride..row * v_stride + w / 2])?;
    }
    Ok(())
}

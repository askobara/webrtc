use anyhow::Result;
// use byteorder::{LittleEndian, WriteBytesExt};
use bytes::{Bytes, BytesMut};
use ffmpeg_next::{
    codec::{self, Id},
    decoder, frame, packet,
};
use rtp::packetizer::Depacketizer;
use tracing::info;
use v4l::io::traits::OutputStream;
use webrtc::media::io::ivf_reader::IVFFileHeader;
use yuv::{
    YuvPackedImageMut, YuvPlanarImage, yuv420_to_yuyv422,
};

/// DeviceWriter is used to take RTP packets and write them to an IVF on disk
pub struct DeviceWriter<W: for<'a> OutputStream<'a, Item = [u8]>> {
    stream: W,
    count: u64,
    seen_key_frame: bool,
    current_frame: Option<BytesMut>,
    is_vp9: bool,
    decoder: decoder::Video,
    last: Option<Vec<u8>>,
}

fn make_raw_vp8_decoder() -> Result<decoder::Video> {
    if let Some(codec) = decoder::find(Id::VP8) {
        let ctx = codec::Context::new_with_codec(codec);

        ctx.decoder().video().map_err(anyhow::Error::new)
    } else {
        anyhow::bail!("No Vp8 Codec");
    }
}

impl<W: for<'a> OutputStream<'a, Item = [u8]>> DeviceWriter<W> {
    /// new initialize a new IVF writer with an io.Writer output
    pub fn new(stream: W, header: &IVFFileHeader) -> Result<Self> {
        let w = DeviceWriter {
            stream,
            count: 0,
            seen_key_frame: false,
            current_frame: None,
            is_vp9: &header.four_cc != b"VP80",
            decoder: make_raw_vp8_decoder()?,
            last: None,
        };

        Ok(w)
    }

    /// write_rtp adds a new packet and writes the appropriate headers for it
    pub fn write_rtp(&mut self, packet: &rtp::packet::Packet) -> Result<()> {
        if packet.payload.is_empty() {
            info!("empty frame");
            return Ok(());
        }

        let mut depacketizer: Box<dyn Depacketizer> = if self.is_vp9 {
            Box::<rtp::codecs::vp9::Vp9Packet>::default()
        } else {
            Box::<rtp::codecs::vp8::Vp8Packet>::default()
        };

        let payload = depacketizer.depacketize(&packet.payload)?;

        let is_key_frame = payload[0] & 0x01;

        if (!self.seen_key_frame && is_key_frame == 1)
            || (self.current_frame.is_none() && !depacketizer.is_partition_head(&packet.payload))
        {
            return Ok(());
        }

        self.seen_key_frame = true;
        let frame_length = if let Some(current_frame) = &mut self.current_frame {
            current_frame.extend(payload);
            current_frame.len()
        } else {
            let mut current_frame = BytesMut::new();
            current_frame.extend(payload);
            let frame_length = current_frame.len();
            self.current_frame = Some(current_frame);
            frame_length
        };

        if !packet.header.marker {
            return Ok(());
        } else if let Some(current_frame) = &self.current_frame {
            if current_frame.is_empty() {
                return Ok(());
            }
        } else {
            return Ok(());
        }

        // self.writer.write_u32::<LittleEndian>(frame_length as u32)?; // Frame length
        // self.writer.write_u64::<LittleEndian>(self.count)?; // PTS
        // self.count += 1;

        let frame_content = if let Some(current_frame) = self.current_frame.take() {
            current_frame.freeze()
        } else {
            Bytes::new()
        };

        let mut packet = packet::Packet::copy(&frame_content);
        // packet.set_pts(Some(pts));
        packet.set_stream(0);

        self.decoder.send_packet(&packet)?;
        let mut frame = frame::Video::empty();
        while self.decoder.receive_frame(&mut frame).is_ok() {
            info!("{}x{}", frame.width(), frame.height());

            let width = frame.width() as u32;
            let height = frame.height() as u32;
            let mut yuyv_buf = vec![0u8; (width as usize) * 2 * (height as usize)];

            let planes = YuvPlanarImage {
                y_plane: &frame.data(0),
                y_stride: frame.stride(0) as u32,
                u_plane: &frame.data(1),
                u_stride: frame.stride(1) as u32,
                v_plane: &frame.data(2),
                v_stride: frame.stride(2) as u32,
                width: width,
                height: height,
            };

            let mut packed_image: YuvPackedImageMut<u8> = YuvPackedImageMut {
                width: width,
                height: height,
                yuy: yuv::BufferStoreMut::Borrowed(&mut yuyv_buf),
                yuy_stride: width * 2,
            };

            yuv420_to_yuyv422(&mut packed_image, &planes)?;

            self.last = Some(yuyv_buf);
            // yuv420_to_rgb(
            //     &planes,
            //     &mut rgb,
            //     width * 3,
            //     YuvRange::Limited,
            //     YuvStandardMatrix::Bt601,
            // )?;
            //
            // self.last = ImageBuffer::<Rgb<u8>, _>::from_raw(width, height, rgb);

            self.write_last()?;
        }

        Ok(())
    }

    pub fn write_last(&mut self) -> Result<()> {
        let Some(bytes) = self.last.take() else {
            return Ok(());
        };

        let (buf, meta) = OutputStream::next(&mut self.stream)?;
        let n = bytes.len().min(buf.len());
        buf[..n].copy_from_slice(&bytes[..n]);
        meta.bytesused = n as u32;

        self.count += 1;
        if self.count % 30 == 0 {
            info!("Received {} frames", self.count);
        }

        Ok(())
    }

    /// close stops the recording
    fn close(&mut self) -> Result<()> {
        // Update the frame count
        // self.writer.seek(SeekFrom::Start(24))?;
        // self.writer.write_u32::<LittleEndian>(self.count as u32)?;
        //
        // self.writer.flush()?;
        Ok(())
    }
}

use core::fmt;
use std::{
    collections::{HashMap, VecDeque},
    fmt::{Debug, Formatter},
    net::SocketAddr,
    time::Duration,
};

use moonlight_common_crypto::{SharedCryptoProvider, disabled::CRYPTO_PROVIDER_DISABLED};
use moonlight_common_types::{
    error::Error,
    ping::packet::SunshinePing,
    video::{FrameIndex, ServerFrameType, frame::VideoFrame, packet::VIDEO_RECV_BUFFERED_PACKETS},
};
use sans_io_time::Instant;
use tracing::{Level, debug, info, instrument, trace};

use crate::stream::{
    ping::sender::{PingSender, PingSenderConfig},
    runtime::{Receive, Transmit, UdpStream},
    soonest,
    video::depayloader::{VideoDepayloader, VideoDepayloaderConfig},
};

#[cfg(test)]
#[path = "stream_tests.rs"]
mod tests;

/// The time window a frame has for all packets to be received
const FULL_FRAME_RECEIVE_TIMEOUT: Duration = Duration::from_millis(100);
/// The time between each idr request
const IDR_REQUEST_TIMEOUT: Duration = Duration::from_millis(1000);

#[derive(Debug)]
#[allow(clippy::large_enum_variant)]
pub enum VideoStreamEvent {
    OnFrame(VideoFrame),
    SignalIdr,
}

#[derive(Debug, Clone)]
pub struct VideoStreamConfig {
    pub addr: SocketAddr,
    pub queue: VideoDepayloaderConfig,
    pub fps: u32,
    pub sunshine_ping: Option<SunshinePing>,
}

pub struct VideoStream {
    addr: SocketAddr,
    last_now: Instant,
    ping_sender: PingSender,
    depayloader: VideoDepayloader,
    first_packet: Option<Instant>,
    first_frame: Option<Instant>,
    last_frame: Instant,
    current_frame: Option<FrameIndex>,
    frames_first_seen: HashMap<FrameIndex, Instant>,
    last_idr_request: Option<Instant>,
    idr_deadline: Instant,
    events: VecDeque<VideoStreamEvent>,
}

impl VideoStream {
    pub fn new_unencrypted(now: Instant, config: VideoStreamConfig) -> Self {
        Self::new(now, config, &CRYPTO_PROVIDER_DISABLED)
    }

    #[instrument(level = Level::DEBUG, skip(crypto_provider))]
    pub fn new(
        now: Instant,
        config: VideoStreamConfig,
        crypto_provider: SharedCryptoProvider,
    ) -> Self {
        debug!("new video stream");

        let depayloader = VideoDepayloader::new(config.queue, crypto_provider);

        Self {
            addr: config.addr,
            last_now: now,
            ping_sender: PingSender::new(
                now,
                PingSenderConfig {
                    sunshine_ping: config.sunshine_ping,
                },
            ),
            first_packet: None,
            first_frame: None,
            frames_first_seen: Default::default(),
            depayloader,
            // the stream starts at frame index 1
            current_frame: None,
            last_frame: now,
            last_idr_request: None,
            idr_deadline: now + IDR_REQUEST_TIMEOUT,
            events: Default::default(),
        }
    }

    fn discard_frames_before(&mut self, current_frame: FrameIndex) {
        self.frames_first_seen
            .retain(|&frame_index, _| frame_index >= current_frame);

        loop {
            // TODO: maybe add a lower bound in the depayloader directly?
            let mut old_frames: [FrameIndex; 200] = [FrameIndex(0); _];
            let mut old_frames_len = 0;

            for known_frame in self.depayloader.known_frames() {
                if known_frame >= current_frame || old_frames_len >= old_frames.len() {
                    break;
                }

                old_frames[old_frames_len] = known_frame;
                old_frames_len += 1;
            }

            if old_frames_len == 0 {
                break;
            }

            for old_frame in &old_frames[..old_frames_len] {
                self.depayloader.discard_frame(*old_frame);
            }
        }
    }

    fn earliest_pending_frame_seen(&self, current_frame: FrameIndex) -> Option<Instant> {
        self.depayloader
            .known_frames()
            .filter(|&frame_index| frame_index >= current_frame)
            .filter_map(|frame_index| self.frames_first_seen.get(&frame_index).copied())
            .min()
    }

    fn video_timeout(&self) -> Option<Instant> {
        match self.current_frame {
            Some(current_frame) => self
                .earliest_pending_frame_seen(current_frame)
                .map(|first_seen| first_seen + FULL_FRAME_RECEIVE_TIMEOUT),
            None => Some(self.idr_deadline),
        }
    }

    fn do_idr_request(&mut self) {
        // unsync video stream
        self.current_frame = None;

        let next_allowed = self.last_idr_request.map(|last| last + IDR_REQUEST_TIMEOUT);

        if next_allowed.is_none_or(|allowed| self.last_now >= allowed) {
            self.last_idr_request = Some(self.last_now);
            // move idr deadline forward
            self.idr_deadline = self.last_now + IDR_REQUEST_TIMEOUT;

            info!(now = ?self.last_now, waiting_for_idr_since = ?self.idr_deadline, "requesting idr and unsyncing video stream");

            self.events.push_back(VideoStreamEvent::SignalIdr);
        } else if let Some(allowed) = next_allowed {
            self.idr_deadline = allowed;

            debug!(now = ?self.last_now, next_idr_deadline = ?self.idr_deadline, "unsyncing video stream; delaying idr request due to throttle");
        }
    }

    fn update(&mut self, now: Instant) -> Result<(), Error> {
        // Discard stale frames before recording first-seen timestamps so late
        // duplicates never re-populate frames_first_seen or arm a timeout.
        if let Some(current_frame) = self.current_frame {
            self.discard_frames_before(current_frame);
        }

        // Add the first seen numbers
        for frame_index in self.depayloader.known_frames() {
            self.frames_first_seen.entry(frame_index).or_insert(now);
        }

        loop {
            let mut frame_to_return = None;

            if let Some(current_frame) = self.current_frame {
                // If we're synced just use the current frame
                if self.depayloader.is_frame_available(current_frame) {
                    frame_to_return = Some(current_frame);
                }
            } else {
                // Search for idrs, if we're waiting for one, or we're not in sync
                for frame_index in self.depayloader.available_frames() {
                    let frame = self
                        .depayloader
                        .frame_metadata(frame_index)
                        .expect("the frame should have metadata at this point");

                    if frame.frame_type == ServerFrameType::Idr {
                        debug!(now = ?now, frame_metadata = ?frame, "received idr");

                        frame_to_return = Some(frame.frame_index);
                    }
                }
            }

            let Some(frame_index) = frame_to_return else {
                break;
            };

            if self.first_frame.is_none() {
                debug!(now = %now, "received first frame");
                self.first_frame = Some(now);
            }

            self.last_frame = now;

            let next_frame = FrameIndex(frame_index.0 + 1);
            self.current_frame = Some(next_frame);

            let frame = self
                .depayloader
                .take_frame(frame_index)
                .expect("VideoStream::update, take_frame");
            self.events.push_back(VideoStreamEvent::OnFrame(frame));

            self.discard_frames_before(next_frame);
        }

        if let Some(deadline) = self.video_timeout()
            && now >= deadline
        {
            self.do_idr_request();
        }

        Ok(())
    }

    pub fn request_idr(&mut self) {
        info!("requesting idr on behalf of the video decoder");

        // Push event
        self.events.push_back(VideoStreamEvent::SignalIdr);
    }
}

impl Debug for VideoStream {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "[VideoStream]")
    }
}

impl Drop for VideoStream {
    fn drop(&mut self) {
        info!("terminated video stream");
    }
}

impl UdpStream for VideoStream {
    type Event = VideoStreamEvent;

    fn poll_transmit(&mut self) -> Option<Transmit> {
        let data = self.ping_sender.poll_transmit()?;

        Some(Transmit {
            destination: self.addr,
            data,
        })
    }

    fn poll_timeout(&self) -> Option<Instant> {
        soonest(self.video_timeout(), self.ping_sender.poll_timeout())
    }

    fn poll_event(&mut self) -> Option<Self::Event> {
        self.events.pop_front()
    }

    fn handle_timeout(&mut self, now: Instant) -> Result<(), Error> {
        self.last_now = now;

        self.ping_sender.handle_timeout(now);
        self.update(now)?;

        Ok(())
    }

    fn handle_receive(&mut self, now: Instant, receive: Receive) -> Result<(), Error> {
        self.last_now = now;

        self.ping_sender.handle_timeout(now);

        if self.addr != receive.source {
            self.update(now)?;

            trace!(stream_addr = %self.addr, recv_addr = %receive.source, "received packet from non stream address");
            return Ok(());
        }

        if self.first_packet.is_none() {
            info!(now = %now, "received first video packet");

            self.first_packet = Some(now);
        }

        self.depayloader.handle_packet(receive.data)?;

        self.update(now)?;

        Ok(())
    }

    fn recv_buffer_hint(&self) -> Option<usize> {
        // See https://github.com/moonlight-stream/moonlight-common-c/blob/435bc6a5a4852c90cfb037de1378c0334ed36d8e/src/VideoStream.c#L331-L333
        Some(VIDEO_RECV_BUFFERED_PACKETS * self.depayloader.packet_size())
    }
}

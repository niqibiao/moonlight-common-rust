use std::{
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    time::Duration,
};

use moonlight_common_types::{
    server::ServerVersion,
    video::{FrameIndex, ServerFrameType, VideoFormat},
};
use sans_io_time::Instant;

use crate::stream::{
    ping::sender::{PingSender, PingSenderConfig},
    runtime::{Receive, Transmit, UdpStream, drive_sleep, drive_until},
    video::{
        depayloader::VideoDepayloaderConfig,
        payloader::{VideoPayloader, VideoPayloaderConfig},
        stream::{
            FULL_FRAME_RECEIVE_TIMEOUT, IDR_REQUEST_TIMEOUT, VideoStream, VideoStreamConfig,
            VideoStreamEvent,
        },
    },
};

const ADDR: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(192, 168, 178, 1), 47998));

fn sunshine_gen_7_431() -> ServerVersion {
    ServerVersion::new(7, 1, 431, -1)
}

#[test]
fn ping_behavior_before_receiving_data() {
    // While no data is received the audio stream should mimic the ping sender
    let mut now = Instant::ZERO;

    let mut stream_now = now;
    let mut stream = VideoStream::new_unencrypted(
        now,
        VideoStreamConfig {
            addr: ADDR,
            queue: VideoDepayloaderConfig {
                packet_size: 1024,
                format: VideoFormat::Av1Main8,
                server_version: sunshine_gen_7_431(),
                encryption: None,
            },
            fps: 60,
            sunshine_ping: None,
        },
    );

    let mut sender = PingSender::new(
        now,
        PingSenderConfig {
            sunshine_ping: None,
        },
    );

    for _ in 0..10 {
        now = sender.poll_timeout().unwrap();
        let transmits = std::iter::from_fn(|| {
            sender.poll_transmit().map(|data| Transmit {
                destination: ADDR,
                data,
            })
        })
        .collect::<Vec<_>>();

        let _ = drive_until(&mut stream, now, &mut stream_now, &transmits);

        sender.handle_timeout(now);
    }
}

#[test]
fn request_idr_on_loss_and_recover() {
    let mut now = Instant::ZERO;

    let mut stream = VideoStream::new_unencrypted(
        now,
        VideoStreamConfig {
            addr: ADDR,
            queue: VideoDepayloaderConfig {
                packet_size: 1024,
                format: VideoFormat::Av1Main8,
                server_version: sunshine_gen_7_431(),
                encryption: None,
            },
            fps: 60,
            sunshine_ping: None,
        },
    );

    let mut payloader = VideoPayloader::new_unencrypted(VideoPayloaderConfig {
        server_version: sunshine_gen_7_431(),
        packet_size: 1024,
        max_data_shards_per_block: 100,
        fec: None,
        encryption: None,
    });

    // send the first packet
    payloader
        .push_frame(0, None, ServerFrameType::Idr, &[0, 1, 2, 3, 4])
        .unwrap();
    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &payloader.poll_packet().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(payloader.poll_packet(), None);

    // Simulate dropping frames 2..=4, then receiving frame 5 (creating an observable gap)
    for _ in 0..3 {
        payloader
            .push_frame(0, None, ServerFrameType::PFrame, &[0, 1, 2, 3, 4])
            .unwrap();
        assert!(payloader.poll_packet().is_some());
        assert_eq!(payloader.poll_packet(), None);
    }

    payloader
        .push_frame(0, None, ServerFrameType::PFrame, &[0, 1, 2, 3, 4])
        .unwrap();
    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &payloader.poll_packet().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(payloader.poll_packet(), None);

    // Wait until an idr request
    let events = drive_sleep(&mut stream, &mut now, FULL_FRAME_RECEIVE_TIMEOUT, &[]);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, VideoStreamEvent::SignalIdr)),
        "no idr request: {events:?}"
    );

    // Insert the next Idr and test for receive
    payloader
        .push_frame(0, None, ServerFrameType::Idr, &[0, 1, 2, 3, 4])
        .unwrap();
    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &payloader.poll_packet().unwrap(),
            },
        )
        .unwrap();
    assert_eq!(payloader.poll_packet(), None);

    let events = drive_until(&mut stream, now, &mut now, &[]);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, VideoStreamEvent::OnFrame(frame) if frame.metadata.frame_index == FrameIndex(6))),
        "no frame: {events:?}"
    );
}

fn new_test_stream_and_payloader(now: Instant) -> (VideoStream, VideoPayloader) {
    let stream = VideoStream::new_unencrypted(
        now,
        VideoStreamConfig {
            addr: ADDR,
            queue: VideoDepayloaderConfig {
                packet_size: 1024,
                format: VideoFormat::Av1Main8,
                server_version: sunshine_gen_7_431(),
                encryption: None,
            },
            fps: 60,
            sunshine_ping: None,
        },
    );

    let payloader = VideoPayloader::new_unencrypted(VideoPayloaderConfig {
        server_version: sunshine_gen_7_431(),
        packet_size: 1024,
        max_data_shards_per_block: 100,
        fec: None,
        encryption: None,
    });

    (stream, payloader)
}

fn drain_events(stream: &mut VideoStream) -> Vec<VideoStreamEvent> {
    std::iter::from_fn(|| stream.poll_event()).collect()
}

fn push_and_deliver_frame(
    stream: &mut VideoStream,
    payloader: &mut VideoPayloader,
    now: Instant,
    frame_type: ServerFrameType,
    payload: &[u8],
) -> Vec<VideoStreamEvent> {
    payloader.push_frame(0, None, frame_type, payload).unwrap();
    while let Some(packet) = payloader.poll_packet() {
        stream
            .handle_receive(
                now,
                Receive {
                    source: ADDR,
                    data: &packet,
                },
            )
            .unwrap();
    }
    drain_events(stream)
}

fn assert_no_idr(events: &[VideoStreamEvent]) {
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, VideoStreamEvent::SignalIdr)),
        "unexpected idr request: {events:?}"
    );
}

fn count_idr(events: &[VideoStreamEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, VideoStreamEvent::SignalIdr))
        .count()
}

#[test]
fn stays_synced_across_idle_intervals() {
    let mut now = Instant::ZERO;
    let (mut stream, mut payloader) = new_test_stream_and_payloader(now);

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(1)
    ));
    assert_eq!(stream.poll_timeout(), stream.ping_sender.poll_timeout());

    let idle_gaps = [
        Duration::from_millis(167),
        Duration::from_millis(167),
        Duration::from_millis(500),
        Duration::from_millis(2000),
    ];

    for (idx, gap) in idle_gaps.into_iter().enumerate() {
        let idle_events = drive_sleep(&mut stream, &mut now, gap, &[]);
        assert_no_idr(&idle_events);

        let expected_index = FrameIndex((idx + 2) as u32);
        let events = push_and_deliver_frame(
            &mut stream,
            &mut payloader,
            now,
            ServerFrameType::PFrame,
            &[1, 2, 3, 4],
        );
        assert_no_idr(&events);
        assert!(
            matches!(
                events.as_slice(),
                [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == expected_index
            ),
            "expected frame {expected_index:?}, got {events:?}"
        );
        assert_eq!(stream.current_frame, Some(FrameIndex(expected_index.0 + 1)));
    }
}

#[test]
fn partial_frame_timeout_triggers_idr_and_recovers() {
    let mut now = Instant::ZERO;
    let (mut stream, mut payloader) = new_test_stream_and_payloader(now);

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(1)
    ));

    let idle_events = drive_sleep(&mut stream, &mut now, Duration::from_millis(200), &[]);
    assert_no_idr(&idle_events);

    // Push a multi-packet PFrame and deliver only the first packet
    let large_payload = vec![0xAB; 2500];
    payloader
        .push_frame(0, None, ServerFrameType::PFrame, &large_payload)
        .unwrap();
    let packets: Vec<_> = std::iter::from_fn(|| payloader.poll_packet()).collect();
    assert!(
        packets.len() >= 2,
        "expected multi-packet frame, got {} packets",
        packets.len()
    );
    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &packets[0],
            },
        )
        .unwrap();
    assert!(drain_events(&mut stream).is_empty());

    let events = drive_sleep(
        &mut stream,
        &mut now,
        FULL_FRAME_RECEIVE_TIMEOUT - Duration::from_millis(1),
        &[],
    );
    assert_no_idr(&events);
    assert_eq!(stream.current_frame, Some(FrameIndex(2)));

    let events = drive_sleep(&mut stream, &mut now, Duration::from_millis(2), &[]);
    assert_eq!(count_idr(&events), 1, "expected single idr: {events:?}");
    assert_eq!(stream.current_frame, None);

    // PFrame while unsynced must be ignored
    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::PFrame,
        &[5, 6, 7, 8],
    );
    assert!(
        events.is_empty(),
        "expected no events while unsynced: {events:?}"
    );

    // IDR restores sync
    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[9, 8, 7, 6],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(4)
    ));
    assert_eq!(stream.current_frame, Some(FrameIndex(5)));
}

#[test]
fn skipped_frame_triggers_idr_after_timeout() {
    let mut now = Instant::ZERO;
    let (mut stream, mut payloader) = new_test_stream_and_payloader(now);

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(1)
    ));

    let idle_events = drive_sleep(&mut stream, &mut now, Duration::from_millis(300), &[]);
    assert_no_idr(&idle_events);

    // Drop frame 2 and deliver frame 3
    payloader
        .push_frame(0, None, ServerFrameType::PFrame, &[1, 2, 3, 4])
        .unwrap();
    assert!(payloader.poll_packet().is_some());
    assert_eq!(payloader.poll_packet(), None);

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::PFrame,
        &[1, 2, 3, 4],
    );
    assert!(
        events.is_empty(),
        "unexpected events for out-of-order frame 3: {events:?}"
    );

    let events = drive_sleep(
        &mut stream,
        &mut now,
        FULL_FRAME_RECEIVE_TIMEOUT - Duration::from_millis(1),
        &[],
    );
    assert_no_idr(&events);
    assert_eq!(stream.current_frame, Some(FrameIndex(2)));

    let events = drive_sleep(&mut stream, &mut now, Duration::from_millis(2), &[]);
    assert_eq!(count_idr(&events), 1, "expected single idr: {events:?}");
    assert_eq!(stream.current_frame, None);

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(4)
    ));
    assert_eq!(stream.current_frame, Some(FrameIndex(5)));
}

#[test]
fn idr_request_throttled_within_idr_timeout() {
    let mut now = Instant::ZERO;
    let (mut stream, mut payloader) = new_test_stream_and_payloader(now);

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(1)
    ));

    let _ = drive_sleep(&mut stream, &mut now, Duration::from_millis(10), &[]);

    // Drop frame 2, deliver frame 3 at t=10ms -> first SignalIdr at t=110ms
    payloader
        .push_frame(0, None, ServerFrameType::PFrame, &[1, 2, 3, 4])
        .unwrap();
    assert!(payloader.poll_packet().is_some());
    assert!(
        push_and_deliver_frame(
            &mut stream,
            &mut payloader,
            now,
            ServerFrameType::PFrame,
            &[1, 2, 3, 4],
        )
        .is_empty()
    );

    let events = drive_sleep(&mut stream, &mut now, FULL_FRAME_RECEIVE_TIMEOUT, &[]);
    assert_eq!(
        count_idr(&events),
        1,
        "expected first idr at 110ms: {events:?}"
    );
    assert_eq!(stream.current_frame, None);
    assert_eq!(now, Instant::ZERO + Duration::from_millis(110));

    // Recover with IDR frame 4 at t=150ms
    let events = drive_sleep(&mut stream, &mut now, Duration::from_millis(40), &[]);
    assert_no_idr(&events);
    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(4)
    ));

    let _ = drive_sleep(&mut stream, &mut now, Duration::from_millis(10), &[]);

    // Drop frame 5, deliver frame 6 at t=160ms -> unsyncs at t=260ms without immediate SignalIdr
    payloader
        .push_frame(0, None, ServerFrameType::PFrame, &[1, 2, 3, 4])
        .unwrap();
    assert!(payloader.poll_packet().is_some());
    assert!(
        push_and_deliver_frame(
            &mut stream,
            &mut payloader,
            now,
            ServerFrameType::PFrame,
            &[1, 2, 3, 4],
        )
        .is_empty()
    );

    let events = drive_sleep(&mut stream, &mut now, FULL_FRAME_RECEIVE_TIMEOUT, &[]);
    assert_no_idr(&events);
    assert_eq!(stream.current_frame, None);
    assert_eq!(now, Instant::ZERO + Duration::from_millis(260));
    assert!(stream.poll_timeout().unwrap() > now);

    // Throttled until t=1110ms (110ms + 1000ms)
    let events = drive_sleep(&mut stream, &mut now, Duration::from_millis(849), &[]);
    assert_no_idr(&events);

    let events = drive_sleep(&mut stream, &mut now, Duration::from_millis(1), &[]);
    assert_eq!(
        count_idr(&events),
        1,
        "expected second idr at 1110ms: {events:?}"
    );
    assert_eq!(now, Instant::ZERO + Duration::from_millis(1110));
}

#[test]
fn frames_first_seen_is_pruned_as_stream_advances() {
    let mut now = Instant::ZERO;
    let (mut stream, mut payloader) = new_test_stream_and_payloader(now);

    payloader
        .push_frame(0, None, ServerFrameType::Idr, &[1, 2, 3, 4])
        .unwrap();
    let frame1_packet = payloader.poll_packet().unwrap();
    assert_eq!(payloader.poll_packet(), None);

    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &frame1_packet,
            },
        )
        .unwrap();
    assert!(matches!(
        drain_events(&mut stream).as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(1)
    ));

    for i in 2..=51 {
        let events = push_and_deliver_frame(
            &mut stream,
            &mut payloader,
            now,
            ServerFrameType::PFrame,
            &[1, 2, 3, 4],
        );
        assert!(matches!(
            events.as_slice(),
            [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(i)
        ));
    }
    assert!(stream.frames_first_seen.is_empty());

    // Partial frame 52 creates exactly one tracked entry
    let large_payload = vec![0xCD; 2500];
    payloader
        .push_frame(0, None, ServerFrameType::PFrame, &large_payload)
        .unwrap();
    let packets: Vec<_> = std::iter::from_fn(|| payloader.poll_packet()).collect();
    assert!(packets.len() >= 2);
    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &packets[0],
            },
        )
        .unwrap();
    assert!(drain_events(&mut stream).is_empty());
    assert_eq!(stream.frames_first_seen.len(), 1);

    let events = drive_sleep(&mut stream, &mut now, FULL_FRAME_RECEIVE_TIMEOUT, &[]);
    assert_eq!(count_idr(&events), 1);
    assert_eq!(stream.current_frame, None);

    // Frame 53 arrives while unsynced; IDR frame 54 recovers and prunes older entries
    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::PFrame,
        &[1, 2, 3, 4],
    );
    assert!(events.is_empty());

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(54)
    ));
    assert_eq!(stream.current_frame, Some(FrameIndex(55)));
    assert!(stream.frames_first_seen.is_empty());

    // Replaying a late packet from frame 1 must not leak into frames_first_seen or depayloader
    stream
        .handle_receive(
            now,
            Receive {
                source: ADDR,
                data: &frame1_packet,
            },
        )
        .unwrap();
    assert!(stream.frames_first_seen.is_empty());
    assert_eq!(stream.depayloader.known_frames().count(), 0);
}

#[test]
fn initial_unsynced_requests_idr_after_idr_timeout() {
    let mut now = Instant::ZERO;
    let (mut stream, mut payloader) = new_test_stream_and_payloader(now);

    let events = drive_sleep(
        &mut stream,
        &mut now,
        IDR_REQUEST_TIMEOUT - Duration::from_millis(1),
        &[],
    );
    assert_no_idr(&events);

    let events = drive_sleep(&mut stream, &mut now, Duration::from_millis(1), &[]);
    assert_eq!(count_idr(&events), 1, "expected initial idr: {events:?}");

    let events = push_and_deliver_frame(
        &mut stream,
        &mut payloader,
        now,
        ServerFrameType::Idr,
        &[1, 2, 3, 4],
    );
    assert!(matches!(
        events.as_slice(),
        [VideoStreamEvent::OnFrame(frame)] if frame.metadata.frame_index == FrameIndex(1)
    ));
    assert_eq!(stream.current_frame, Some(FrameIndex(2)));
}

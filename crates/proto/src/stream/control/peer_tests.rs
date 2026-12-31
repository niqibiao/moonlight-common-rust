use std::{net::SocketAddr, time::Duration};

use moonlight_common_types::{
    control::{
        EstimatedRttInfo, KeyAction, KeyCode, KeyFlags, KeyModifiers,
        packet::{ControlPacket, ControlPacketConfig, EnetChannel, TerminationReason},
    },
    server::ServerVersion,
};
use sans_io_time::Instant;
use tracing::{debug, info};

use crate::stream::{
    control::{
        input_batcher::ClientInputEvent,
        peer::{
            ControlHost, ControlHostConfig, ControlHostEvent, ControlPeerConfig, ControlPeerId,
            ControlPeerRole,
        },
        stream::{ControlStream, ControlStreamConfig, ControlStreamEvent},
    },
    runtime::{Receive, UdpStream},
};

fn transfer<S, D>(peer_a: (SocketAddr, &mut S), peer_b: (SocketAddr, &mut D), now: Instant)
where
    S: UdpStream,
    D: UdpStream,
{
    let (peer_a_addr, peer_a_stream) = peer_a;
    let (peer_b_addr, peer_b_stream) = peer_b;

    'outer: loop {
        if let Some(transmit) = peer_a_stream.poll_transmit() {
            peer_b_stream
                .handle_receive(
                    now,
                    Receive {
                        source: peer_a_addr,
                        data: &transmit.data,
                    },
                )
                .unwrap();
            continue 'outer;
        }

        if let Some(transmit) = peer_b_stream.poll_transmit() {
            peer_a_stream
                .handle_receive(
                    now,
                    Receive {
                        source: peer_b_addr,
                        data: &transmit.data,
                    },
                )
                .unwrap();
            continue 'outer;
        }

        break;
    }
}

#[test]
fn termination_remains_available_until_delivered() {
    let client_addr: SocketAddr = "127.0.0.1:50000".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:47999".parse().unwrap();
    let version = ServerVersion::new(7, 1, 431, -1);
    let encryption = None;

    let mut now = Instant::ZERO;

    // Create Client
    let mut client = ControlStream::new_unencrypted(
        now,
        ControlStreamConfig {
            server_version: version,
            addr: server_addr,
            sunshine_connect_data: None,
            encryption,
            apollo_permissions: None,
        },
    )
    .unwrap();

    // Create Server
    let mut server = ControlHost::new_unencrypted(
        now,
        ControlHostConfig {
            peer_count: 1,
            peer_channel_count: EnetChannel::CHANNEL_COUNT,
        },
    )
    .unwrap();

    // Connect client to server
    let mut server_peer = None;
    let mut connected = false;
    for _ in 0..100 {
        transfer((client_addr, &mut client), (server_addr, &mut server), now);

        // Handle Server events
        while let Some(event) = server.poll_event() {
            if let ControlHostEvent::Connected { id, .. } = event {
                server
                    .configure_peer(
                        id,
                        ControlPeerConfig {
                            role: ControlPeerRole::Server,
                            encryption,
                            packets: ControlPacketConfig::new(version, encryption.is_some())
                                .unwrap(),
                        },
                    )
                    .unwrap();
                server_peer = Some(id);
            }
        }

        // Handle Client events
        while let Some(event) = client.poll_event() {
            connected |= matches!(event, ControlStreamEvent::Connect);
        }
        if connected && server_peer.is_some() {
            break;
        }

        // Advance time
        now += Duration::from_millis(10);
        client.handle_timeout(now).unwrap();
        server.handle_timeout(now).unwrap();
    }

    assert!(
        connected,
        "the client and server should be connected after 100 iterations"
    );

    // Send Packet from client to server
    // client
    //     .batch_input(ClientInputEvent::MouseMoveRelative {
    //         delta_x: 1,
    //         delta_y: 2,
    //     })
    //     .unwrap();

    // Send termination packet and disconnect client
    let termination_packet = ControlPacket::ServerTermination {
        reason: TerminationReason::GRACEFUL,
    };
    let (channel, kind) = termination_packet.channel(version);
    server
        .send(
            server_peer.unwrap(),
            channel,
            kind,
            termination_packet.clone(),
        )
        .unwrap();
    server.disconnect(server_peer.unwrap(), 0).unwrap();

    // Poll client for events
    let mut received_termination = false;
    let mut received_disconnect = false;

    for _ in 0..100 {
        if client.can_discard() {
            debug!("can discard client");
            break;
        }

        // Poll client events
        while let Some(event) = client.poll_event() {
            info!(event = ?event, "got event");
            match event {
                ControlStreamEvent::Packet(packet) => {
                    assert_eq!(packet, termination_packet);
                    received_termination = true;
                }
                ControlStreamEvent::Disconnect => {
                    received_disconnect = true;
                }
                _ => {}
            }
        }
        info!(received_disconnect, received_termination, "test state");

        // Transfer data
        transfer((client_addr, &mut client), (server_addr, &mut server), now);

        // Advance time
        now += Duration::from_millis(10);
        client.handle_timeout(now).unwrap();
        server.handle_timeout(now).unwrap();
    }

    // Only after polling client events, the stream can be terminated
    assert!(
        received_termination,
        "termination packet must reach the client"
    );
    assert!(received_disconnect, "disconnect must reach the client");
    assert!(client.can_discard(), "client can be discarded now");
}

fn connect_loopback_pair() -> (
    ControlStream,
    ControlHost,
    ControlPeerId,
    SocketAddr,
    SocketAddr,
    Instant,
) {
    let client_addr: SocketAddr = "127.0.0.1:50000".parse().unwrap();
    let server_addr: SocketAddr = "127.0.0.1:47999".parse().unwrap();
    let version = ServerVersion::new(7, 1, 431, -1);
    let encryption = None;

    let mut now = Instant::ZERO;

    let mut client = ControlStream::new_unencrypted(
        now,
        ControlStreamConfig {
            server_version: version,
            addr: server_addr,
            sunshine_connect_data: None,
            encryption,
            apollo_permissions: None,
        },
    )
    .unwrap();

    let mut server = ControlHost::new_unencrypted(
        now,
        ControlHostConfig {
            peer_count: 1,
            peer_channel_count: EnetChannel::CHANNEL_COUNT,
        },
    )
    .unwrap();

    let mut server_peer = None;
    let mut connected = false;
    for _ in 0..100 {
        transfer((client_addr, &mut client), (server_addr, &mut server), now);

        while let Some(event) = server.poll_event() {
            if let ControlHostEvent::Connected { id, .. } = event {
                server
                    .configure_peer(
                        id,
                        ControlPeerConfig {
                            role: ControlPeerRole::Server,
                            encryption,
                            packets: ControlPacketConfig::new(version, encryption.is_some())
                                .unwrap(),
                        },
                    )
                    .unwrap();
                server_peer = Some(id);
            }
        }

        while let Some(event) = client.poll_event() {
            connected |= matches!(event, ControlStreamEvent::Connect);
        }

        if connected && server_peer.is_some() {
            break;
        }

        now += Duration::from_millis(10);
        client.handle_timeout(now).unwrap();
        server.handle_timeout(now).unwrap();
    }

    assert!(connected, "client and server must connect");
    (
        client,
        server,
        server_peer.unwrap(),
        client_addr,
        server_addr,
        now,
    )
}

fn drain_server_packets(server: &mut ControlHost) -> Vec<ControlPacket> {
    let mut packets = Vec::new();
    while let Some(event) = server.poll_event() {
        if let ControlHostEvent::Receive { packet, .. } = event {
            packets.push(packet);
        }
    }
    packets
}

fn drain_transmits<S: UdpStream>(stream: &mut S) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while let Some(transmit) = stream.poll_transmit() {
        out.push(transmit.data.to_vec());
    }
    out
}

#[test]
fn mouse_move_sequenced_drops_stale_and_avoids_hol_blocking() {
    let (mut client, mut server, _server_peer, client_addr, _server_addr, mut now) =
        connect_loopback_pair();

    // 1. Drop first MouseMoveAbsolute and deliver only the second -> immediate delivery, no HOL blocking.
    let abs_1 = ControlPacket::MouseMoveAbsolute {
        x: 10,
        y: 10,
        unused: 0,
        reference_width: 1920,
        reference_height: 1080,
    };
    let abs_2 = ControlPacket::MouseMoveAbsolute {
        x: 20,
        y: 20,
        unused: 0,
        reference_width: 1920,
        reference_height: 1080,
    };
    client.send_raw_at(now, abs_1).unwrap();
    let dropped_1 = drain_transmits(&mut client);
    assert!(!dropped_1.is_empty());

    client.send_raw_at(now, abs_2.clone()).unwrap();
    let tx_2 = drain_transmits(&mut client);
    assert!(!tx_2.is_empty());
    for data in tx_2 {
        server
            .handle_receive(
                now,
                Receive {
                    source: client_addr,
                    data: &data,
                },
            )
            .unwrap();
    }
    assert_eq!(drain_server_packets(&mut server), vec![abs_2]);

    // 2. Deliver packet 4 before stale packet 3 -> packet 3 must be dropped by ENet sequencing.
    let abs_3 = ControlPacket::MouseMoveAbsolute {
        x: 30,
        y: 30,
        unused: 0,
        reference_width: 1920,
        reference_height: 1080,
    };
    let abs_4 = ControlPacket::MouseMoveAbsolute {
        x: 40,
        y: 40,
        unused: 0,
        reference_width: 1920,
        reference_height: 1080,
    };
    client.send_raw_at(now, abs_3).unwrap();
    let tx_3 = drain_transmits(&mut client);
    client.send_raw_at(now, abs_4.clone()).unwrap();
    let tx_4 = drain_transmits(&mut client);

    for data in tx_4 {
        server
            .handle_receive(
                now,
                Receive {
                    source: client_addr,
                    data: &data,
                },
            )
            .unwrap();
    }
    assert_eq!(drain_server_packets(&mut server), vec![abs_4]);

    for data in tx_3 {
        server
            .handle_receive(
                now,
                Receive {
                    source: client_addr,
                    data: &data,
                },
            )
            .unwrap();
    }
    assert!(
        drain_server_packets(&mut server).is_empty(),
        "stale sequenced MouseMoveAbsolute must be dropped"
    );

    // 3. Drop first MouseMoveRelative and deliver the next -> immediate delivery.
    let rel_1 = ControlPacket::MouseMoveRelative {
        delta_x: 5,
        delta_y: -3,
    };
    let rel_2 = ControlPacket::MouseMoveRelative {
        delta_x: 12,
        delta_y: 8,
    };
    client.send_raw_at(now, rel_1).unwrap();
    let _dropped_rel_1 = drain_transmits(&mut client);

    client.send_raw_at(now, rel_2.clone()).unwrap();
    for data in drain_transmits(&mut client) {
        server
            .handle_receive(
                now,
                Receive {
                    source: client_addr,
                    data: &data,
                },
            )
            .unwrap();
    }
    assert_eq!(drain_server_packets(&mut server), vec![rel_2]);

    // 4. Drop first transmission of reliable Keyboard packet -> ENet must retransmit it.
    let key = ControlPacket::Keyboard {
        action: KeyAction::Down,
        flags: KeyFlags::empty(),
        key_code: KeyCode(0x41),
        modifiers: KeyModifiers::empty(),
        zero: 0,
    };
    client.send_raw_at(now, key.clone()).unwrap();
    let _dropped_key = drain_transmits(&mut client);
    assert!(drain_server_packets(&mut server).is_empty());

    let mut received_key = false;
    for _ in 0..100 {
        now += Duration::from_millis(20);
        client.handle_timeout(now).unwrap();
        for data in drain_transmits(&mut client) {
            server
                .handle_receive(
                    now,
                    Receive {
                        source: client_addr,
                        data: &data,
                    },
                )
                .unwrap();
        }
        let packets = drain_server_packets(&mut server);
        if packets.contains(&key) {
            received_key = true;
            break;
        }
    }
    assert!(
        received_key,
        "reliable Keyboard packet must be retransmitted"
    );
}

fn run_rtt_loopback(use_fresh_clock: bool) -> EstimatedRttInfo {
    let (mut client, mut server, _server_peer, client_addr, server_addr, start_now) =
        connect_loopback_pair();

    let one_way = Duration::from_millis(1);
    let send_interval = Duration::from_millis(45);
    let total_sends = 40usize;
    let mut sent_count = 0usize;

    let mut now = start_now;
    let mut next_send = now + send_interval;
    let mut to_server: Vec<(Instant, Vec<u8>)> = Vec::new();
    let mut to_client: Vec<(Instant, Vec<u8>)> = Vec::new();

    let enqueue_outbound = |client: &mut ControlStream,
                            server: &mut ControlHost,
                            now: Instant,
                            to_server: &mut Vec<(Instant, Vec<u8>)>,
                            to_client: &mut Vec<(Instant, Vec<u8>)>| {
        while let Some(tx) = client.poll_transmit() {
            to_server.push((now + one_way, tx.data.to_vec()));
        }
        while let Some(tx) = server.poll_transmit() {
            to_client.push((now + one_way, tx.data.to_vec()));
        }
    };

    let end_time = start_now + send_interval * (total_sends as u32) + Duration::from_millis(100);
    while now <= end_time {
        // Deliver in-flight packets whose arrival time has been reached.
        let mut ready_server = Vec::new();
        to_server.retain(|(deliver_at, data)| {
            if *deliver_at <= now {
                ready_server.push(data.clone());
                false
            } else {
                true
            }
        });
        for data in ready_server {
            server
                .handle_receive(
                    now,
                    Receive {
                        source: client_addr,
                        data: &data,
                    },
                )
                .unwrap();
        }
        let _ = drain_server_packets(&mut server);

        let mut ready_client = Vec::new();
        to_client.retain(|(deliver_at, data)| {
            if *deliver_at <= now {
                ready_client.push(data.clone());
                false
            } else {
                true
            }
        });
        for data in ready_client {
            client
                .handle_receive(
                    now,
                    Receive {
                        source: server_addr,
                        data: &data,
                    },
                )
                .unwrap();
        }
        while client.poll_event().is_some() {}

        enqueue_outbound(
            &mut client,
            &mut server,
            now,
            &mut to_server,
            &mut to_client,
        );

        // Send reliable control packets on a 45ms cadence.
        if sent_count < total_sends && now >= next_send {
            if use_fresh_clock {
                client.send_raw_at(now, ControlPacket::RequestIdr).unwrap();
            } else {
                client.send_raw(ControlPacket::RequestIdr).unwrap();
            }
            sent_count += 1;
            next_send += send_interval;
            enqueue_outbound(
                &mut client,
                &mut server,
                now,
                &mut to_server,
                &mut to_client,
            );
        }

        // Drive timeouts strictly at each peer's poll_timeout() deadline.
        if client
            .poll_timeout()
            .is_some_and(|deadline| now >= deadline)
        {
            client.handle_timeout(now).unwrap();
        }
        if server
            .poll_timeout()
            .is_some_and(|deadline| now >= deadline)
        {
            server.handle_timeout(now).unwrap();
        }
        enqueue_outbound(
            &mut client,
            &mut server,
            now,
            &mut to_server,
            &mut to_client,
        );

        now += Duration::from_millis(1);
    }

    assert_eq!(sent_count, total_sends);
    client.estimated_rtt().unwrap()
}

#[test]
fn send_raw_at_preserves_accurate_rtt_under_45ms_cadence_and_2ms_rtt() {
    let stale = run_rtt_loopback(false);
    let fixed = run_rtt_loopback(true);

    println!(
        "rtt_loopback stale: rtt={:?} var={:?} rto={:?}",
        stale.rtt,
        stale.rtt_variance,
        stale.rtt + stale.rtt_variance * 4
    );
    println!(
        "rtt_loopback fixed: rtt={:?} var={:?} rto={:?}",
        fixed.rtt,
        fixed.rtt_variance,
        fixed.rtt + fixed.rtt_variance * 4
    );

    assert!(
        fixed.rtt <= Duration::from_millis(4),
        "expected fixed RTT close to 2ms, got {fixed:?}"
    );
    assert!(
        fixed.rtt_variance <= Duration::from_millis(3),
        "expected low fixed RTT variance, got {fixed:?}"
    );
    assert!(
        stale.rtt > fixed.rtt * 3,
        "expected stale clock to inflate RTT significantly: stale={stale:?}, fixed={fixed:?}"
    );
}

#[test]
fn batch_input_at_flushes_after_interval_and_coalesces_within_interval() {
    let (mut client, mut server, _server_peer, client_addr, _server_addr, mut now) =
        connect_loopback_pair();

    // After >1ms idle since initialization, batch_input_at flushes immediately.
    now += Duration::from_millis(2);
    client
        .batch_input_at(
            now,
            ClientInputEvent::MouseMoveRelative {
                delta_x: 3,
                delta_y: 4,
            },
        )
        .unwrap();
    let tx = drain_transmits(&mut client);
    assert!(
        !tx.is_empty(),
        "expected immediate flush after idle interval"
    );
    for data in tx {
        server
            .handle_receive(
                now,
                Receive {
                    source: client_addr,
                    data: &data,
                },
            )
            .unwrap();
    }
    assert_eq!(
        drain_server_packets(&mut server),
        vec![ControlPacket::MouseMoveRelative {
            delta_x: 3,
            delta_y: 4,
        }]
    );

    // Within <1ms of the previous flush, consecutive moves coalesce in InputBatcher.
    client
        .batch_input_at(
            now,
            ClientInputEvent::MouseMoveRelative {
                delta_x: 5,
                delta_y: -2,
            },
        )
        .unwrap();
    client
        .batch_input_at(
            now,
            ClientInputEvent::MouseMoveRelative {
                delta_x: 2,
                delta_y: 7,
            },
        )
        .unwrap();
    assert!(
        client.poll_transmit().is_none(),
        "moves within BATCH_INTERVAL_MS should coalesce"
    );

    now += Duration::from_millis(1);
    client.handle_timeout(now).unwrap();
    let tx = drain_transmits(&mut client);
    assert!(!tx.is_empty(), "expected coalesced flush after 1ms");
    for data in tx {
        server
            .handle_receive(
                now,
                Receive {
                    source: client_addr,
                    data: &data,
                },
            )
            .unwrap();
    }
    assert_eq!(
        drain_server_packets(&mut server),
        vec![ControlPacket::MouseMoveRelative {
            delta_x: 7,
            delta_y: 5,
        }]
    );
}

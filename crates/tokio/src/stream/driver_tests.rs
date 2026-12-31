use std::{collections::VecDeque, net::SocketAddr, time::Duration};

use moonlight_common_proto::stream::{
    control::{
        peer::{
            ControlHost, ControlHostConfig, ControlHostEvent, ControlPeerConfig, ControlPeerRole,
        },
        stream::{ControlStream, ControlStreamConfig, ControlStreamEvent},
    },
    runtime::{Receive, Transmit, UdpStream},
};
use moonlight_common_types::{
    Instant as SansInstant,
    control::packet::{ControlPacket, ControlPacketConfig, EnetChannel},
    error::Error,
    server::ServerVersion,
};
use tokio::{
    net::UdpSocket,
    select, spawn,
    time::{Instant, sleep, timeout},
};

use crate::stream::driver::StreamDriver;

#[derive(Debug, PartialEq)]
enum TestEvent {
    Other(i32),
    Timeout(SansInstant),
    Receive {
        now: SansInstant,
        #[allow(unused)]
        addr: SocketAddr,
        data: Vec<u8>,
    },
}
#[derive(Default)]
struct TestStream {
    transmits: VecDeque<Transmit>,
    events: VecDeque<TestEvent>,
    timeout: Option<SansInstant>,
    errors: Vec<Error>,
}
impl UdpStream for TestStream {
    type Event = TestEvent;

    fn poll_transmit(&mut self) -> Option<Transmit> {
        self.transmits.pop_front()
    }

    fn poll_event(&mut self) -> Option<Self::Event> {
        self.events.pop_front()
    }
    fn poll_timeout(&self) -> Option<SansInstant> {
        self.timeout
    }

    fn handle_receive(&mut self, now: SansInstant, receive: Receive) -> Result<(), Error> {
        self.events.push_back(TestEvent::Receive {
            now,
            addr: receive.source,
            data: receive.data.to_vec(),
        });

        if let Some(error) = self.errors.pop() {
            return Err(error);
        }
        Ok(())
    }
    fn handle_timeout(&mut self, now: SansInstant) -> Result<(), Error> {
        self.events.push_back(TestEvent::Timeout(now));

        if let Some(error) = self.errors.pop() {
            return Err(error);
        }
        Ok(())
    }
}

#[tokio::test]
async fn handle_timeout() {
    let base_time = Instant::now();

    let duration = Duration::from_millis(100);

    let stream = TestStream {
        timeout: Some(SansInstant::ZERO + duration),
        ..Default::default()
    };
    let mut driver = StreamDriver::new("test", base_time, stream).await.unwrap();

    select! {
        _ = sleep(Duration::from_millis(200)) => {
            panic!("timeout didn't happen");
        }
        result = driver.drive() => {
            let TestEvent::Timeout(timeout) = result.unwrap() else {
                panic!("invalid event");
            };

            let timeout_end = Instant::from_std(timeout.to_std(base_time.into_std()));
            let diff = if timeout_end > (base_time + duration) {
                timeout_end - (base_time + duration)
            } else {
                (base_time + duration) - timeout_end
            };

            assert!(diff <= Duration::from_millis(10), "driver slept too long or short");
        }
    }
}

#[tokio::test]
async fn handle_receive() {
    let socket = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    let base_time = Instant::now();
    let test_data = &[0, 1, 2, 3];
    let packet_duration = Duration::from_millis(100);

    let stream = TestStream {
        timeout: Some(SansInstant::ZERO + Duration::from_millis(200)),
        ..Default::default()
    };
    let mut driver = StreamDriver::new("test", base_time, stream).await.unwrap();

    let driver_addr = driver.socket.local_addr().unwrap();
    println!("driver_addr = {driver_addr}");

    spawn(async move {
        sleep(packet_duration).await;

        socket.send_to(test_data, driver_addr).await.unwrap();
    });

    select! {
        result = driver.drive() => {
            let TestEvent::Receive{
                now: timeout,
                addr: _,
                data,
            } = result.unwrap() else {
                panic!("invalid event");
            };

            assert_eq!(data, test_data);

            let timeout_end = Instant::from_std(timeout.to_std(base_time.into_std()));
            let diff = if timeout_end > (base_time + packet_duration) {
                timeout_end - (base_time + packet_duration)
            } else {
                (base_time + packet_duration) - timeout_end
            };

            assert!(diff <= Duration::from_millis(15), "driver slept too long or short");
        }
    }
}

#[tokio::test]
async fn handle_mixed() {
    let socket = UdpSocket::bind("0.0.0.0:0").await.unwrap();

    let base_time = Instant::now();
    let test_data = &[0, 1, 2, 3];
    let timeout_duration = Duration::from_millis(200);
    let packet_delay = Duration::from_millis(100);

    let stream = TestStream {
        timeout: Some(SansInstant::ZERO + timeout_duration),
        ..Default::default()
    };
    let mut driver = StreamDriver::new("test", base_time, stream).await.unwrap();

    // 1. Wait 100ms, then send a packet to the driver
    sleep(packet_delay).await;

    let mut driver_addr = driver.socket.local_addr().unwrap();
    if driver_addr.ip().is_unspecified() {
        driver_addr.set_ip(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
    }
    socket.send_to(test_data, driver_addr).await.unwrap();

    // 2. Drive the first time: Expecting the packet to be received
    select! {
        _ = sleep(Duration::from_millis(150)) => {
            panic!("packet was not received in time");
        }
        result = driver.drive() => {
            let TestEvent::Receive { now, addr: _, data } = result.unwrap() else {
                panic!("expected Receive event, got something else");
            };
            assert_eq!(data, test_data);

            let receive_time = Instant::from_std(now.to_std(base_time.into_std()));
            let diff = if receive_time > (base_time + packet_delay) {
                receive_time - (base_time + packet_delay)
            } else {
                (base_time + packet_delay) - receive_time
            };
            assert!(diff <= Duration::from_millis(15), "packet receive timing off");
        }
    }

    // 3. Drive the second time: Expecting the timeout to fire for the remaining ~100ms
    select! {
        _ = sleep(Duration::from_millis(200)) => {
            panic!("timeout didn't happen after packet processing");
        }
        result = driver.drive() => {
            let TestEvent::Timeout(timeout) = result.unwrap() else {
                panic!("expected Timeout event after packet processing");
            };

            let timeout_end = Instant::from_std(timeout.to_std(base_time.into_std()));
            let diff = if timeout_end > (base_time + timeout_duration) {
                timeout_end - (base_time + timeout_duration)
            } else {
                (base_time + timeout_duration) - timeout_end
            };
            assert!(diff <= Duration::from_millis(15), "driver slept too long or short for timeout");
        }
    }
}

#[tokio::test]
async fn deliver_events_before_error() {
    // -- Create Stream + Driver
    let mut driver = StreamDriver::new("test", Instant::now(), TestStream::default())
        .await
        .unwrap();
    let mut address = driver.socket.local_addr().unwrap();
    address.set_ip("127.0.0.1".parse().unwrap());

    let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    sender.send_to(&[1], address).await.unwrap();
    sender.send_to(&[2], address).await.unwrap();

    // Add event and error
    driver.stream_mut().events.push_front(TestEvent::Other(0));
    driver.stream_mut().errors.push(Error::ConnectionFailed);

    assert_eq!(
        timeout(Duration::from_secs(1), driver.drive())
            .await
            .unwrap()
            .unwrap(),
        TestEvent::Other(0),
        "event expected"
    );
    assert!(
        timeout(Duration::from_secs(1), driver.drive())
            .await
            .unwrap()
            .is_err(),
        "stream failure expected"
    );
}

#[tokio::test]
async fn try_flush_outbound_sends_immediately_without_drive() {
    let server_socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server_socket.local_addr().unwrap();
    let version = ServerVersion::new(7, 1, 431, -1);

    let base_time = Instant::now();
    let client = ControlStream::new_unencrypted(
        SansInstant::ZERO,
        ControlStreamConfig {
            server_version: version,
            addr: server_addr,
            sunshine_connect_data: None,
            encryption: None,
            apollo_permissions: None,
        },
    )
    .unwrap();
    let mut server = ControlHost::new_unencrypted(
        SansInstant::ZERO,
        ControlHostConfig {
            peer_count: 1,
            peer_channel_count: EnetChannel::CHANNEL_COUNT,
        },
    )
    .unwrap();

    let mut driver = StreamDriver::new("control", base_time, client)
        .await
        .unwrap();
    let client_addr = SocketAddr::new(
        std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        driver.socket.local_addr().unwrap().port(),
    );

    // Complete ENet handshake over 127.0.0.1 without calling driver.drive().
    let mut connected = false;
    let mut server_configured = false;
    let mut buf = [0u8; 2048];

    for _ in 0..100 {
        driver.try_flush_outbound().unwrap();
        while let Some(tx) = server.poll_transmit() {
            server_socket.send_to(&tx.data, client_addr).await.unwrap();
        }

        while let Ok((len, src)) = server_socket.try_recv_from(&mut buf) {
            server
                .handle_receive(
                    driver.now(),
                    Receive {
                        source: src,
                        data: &buf[..len],
                    },
                )
                .unwrap();
        }
        while let Some(event) = server.poll_event() {
            if let ControlHostEvent::Connected { id, .. } = event {
                server
                    .configure_peer(
                        id,
                        ControlPeerConfig {
                            role: ControlPeerRole::Server,
                            encryption: None,
                            packets: ControlPacketConfig::new(version, false).unwrap(),
                        },
                    )
                    .unwrap();
                server_configured = true;
            }
        }

        while let Ok((len, src)) = driver.socket.try_recv_from(&mut buf) {
            let now = driver.now();
            driver
                .stream_mut()
                .handle_receive(
                    now,
                    Receive {
                        source: src,
                        data: &buf[..len],
                    },
                )
                .unwrap();
        }
        while let Some(event) = driver.stream_mut().poll_event() {
            if matches!(event, ControlStreamEvent::Connect) {
                connected = true;
            }
        }

        if connected && server_configured {
            break;
        }

        sleep(Duration::from_millis(5)).await;
        let now = driver.now();
        driver.stream_mut().handle_timeout(now).unwrap();
        server.handle_timeout(now).unwrap();
    }
    assert!(connected && server_configured, "loopback handshake failed");

    // Flush any handshake ACK and drain stale packets before asserting immediate send.
    driver.try_flush_outbound().unwrap();
    while let Ok((len, src)) = server_socket.try_recv_from(&mut buf) {
        server
            .handle_receive(
                driver.now(),
                Receive {
                    source: src,
                    data: &buf[..len],
                },
            )
            .unwrap();
    }
    while server.poll_event().is_some() {}

    // Send a raw control packet and flush immediately WITHOUT calling driver.drive().
    let now = driver.now();
    driver
        .stream_mut()
        .send_raw_at(now, ControlPacket::RequestIdr)
        .unwrap();
    let sent = driver.try_flush_outbound().unwrap();
    assert!(sent >= 1, "expected try_flush_outbound to send immediately");
    assert!(driver.transmit.is_none());
    assert!(driver.stream_mut().poll_transmit().is_none());

    let (len, src) = timeout(
        Duration::from_millis(200),
        server_socket.recv_from(&mut buf),
    )
    .await
    .expect("server must receive packet immediately without driver.drive()")
    .unwrap();
    server
        .handle_receive(
            driver.now(),
            Receive {
                source: src,
                data: &buf[..len],
            },
        )
        .unwrap();

    let mut received_idr = false;
    while let Some(event) = server.poll_event() {
        if matches!(
            event,
            ControlHostEvent::Receive {
                packet: ControlPacket::RequestIdr,
                ..
            }
        ) {
            received_idr = true;
        }
    }
    assert!(received_idr, "server must decode ControlPacket::RequestIdr");
}

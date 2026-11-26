# RustyZmq

An asynchronous messaging library written in Rust, inspired by ZeroMQ.

<!--[![Crates.io][crates-badge]][crates-url]-->
[![MIT licensed][mit-badge]][mit-url]
[![Build Status][actions-badge]][actions-url]
[![Latest Release][release-badge]][release-url]

<!--[crates-badge]: https://img.shields.io/crates/v/rusty-zmq.svg
[crates-url]: https://crates.io/crates/RustyZmq-->
[mit-badge]: https://img.shields.io/badge/license-MIT-blue.svg
[mit-url]: https://github.com/soumyasen1809/RustyZmq/blob/main/LICENSE
[actions-badge]: https://github.com/soumyasen1809/RustyZmq/actions/workflows/rust.yml/badge.svg?branch=main
[actions-url]: https://github.com/soumyasen1809/RustyZmq/actions/workflows/rust.yml?query=branch%3Amain
[release-badge]: https://img.shields.io/github/v/release/soumyasen1809/RustyZmq?display_name=tag&include_prereleases&sort=semver
[release-url]: https://github.com/soumyasen1809/RustyZmq/releases/latest


RustyZmq provides communication patterns on top of TCP and Unix domain sockets, using Tokio for asynchronous I/O and concurrency.

**RustyZmq is a basic alternative to ZeroMQ, not a reimplementation or a wire-compatible replacement.** It uses its own message framing and transport implementation.

## Features

- Asynchronous communication using Tokio.
- TCP and Unix domain socket (IPC) transports.
- Four messaging patterns:
  - Point-to-Point
  - PUSH/PULL
  - PUB/SUB
  - REQ/REP
- Custom length-prefixed message framing.
- Type-level socket operation markers.
- Configurable heartbeat intervals, timeouts and retry behaviour.
- Optional reconnection after heartbeat retries are exhausted.
- Bounded per-connection message channels.
- Bounded per-client message queues for PUSH.
- Round-robin message distribution for PUSH/PULL.
- Concurrent message publishing to multiple subscribers.
- Caller-managed receive buffers.
- Send and receive timeout support in the underlying socket implementation.

## Messaging Patterns

### 1. Point-to-Point

Direct communication between two connected peers.

One endpoint sends messages while the other receives them.

```rust
use rusty_zmq::{
    operations::point_send_receive::{
        ZmqPointReceiverSocket,
        ZmqPointSenderSocket,
    },
    operations::zmq_operations::{PointReceive, PointSend},
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

#[tokio::main]
async fn main() -> Result<(), ZmqError> {
    let address = "tcp://127.0.0.1:5555";

    let listener = zmq_bind(&address).await?;

    let client = zmq_connect::<PointReceive>(&address, None, false).await?;
    let mut receiver = ZmqPointReceiverSocket::new(client);

    let server = zmq_accept::<PointSend>(listener.clone(), None, false).await?;
    let mut sender = ZmqPointSenderSocket::new(server);

    sender.zmq_send(b"Hello").await?;

    let mut buffer = [0u8; 1024];
    let received = receiver.zmq_receive(&mut buffer).await?;

    println!("Received: {:?}", &buffer[..received]);

    zmq_unbind(listener).await?;

    Ok(())
}
```

### 2. PUSH/PULL

PUSH distributes outgoing messages among connected PULL peers using round-robin scheduling.

Each connected peer has its own bounded message queue and a dedicated asynchronous writer task.

Characteristics:

- Messages are distributed among connected peers.
- Each connected peer receives messages through its own connection.
- Queue capacity is currently **10 messages per peer**.
- Sending to a full queue returns an error.
- Sending without connected peers returns an error.
- Removing a client adjusts the round-robin scheduling index.

The PUSH/PULL pattern is useful for distributing work among multiple consumers.

### 3. PUB/SUB

PUB broadcasts messages to subscribers registered for a matching topic.

Characteristics:

- Subscribers register their topic using `subscribe_topic()`.
- Publishers register subscribers using `add_subscriber()`.
- Publishers send messages using `zmq_publish()`.
- Only subscribers registered for the published topic receive the message.
- Publishing to multiple subscribers uses concurrent Tokio tasks.
- Subscribers can unsubscribe using `unsubscribe_topic()`.
- Publishers can explicitly remove subscribers using `remove_subscriber()`.
- Removing a subscriber waits for its unsubscribe message before removing it from the subscriber map.

Subscription and publication use the following topic framing:

| Field | Size | Description |
|---|---|---|
| Topic length | 4 bytes | Unsigned 32-bit big-endian integer. |
| Topic | Variable | UTF-8 topic bytes. |
| Payload | Variable | Application message bytes. |

Example:

```rust
use rusty_zmq::{
    operations::pub_sub::{
        ZmqPublisherSocket,
        ZmqSubscriberSocket,
    },
    operations::zmq_operations::{Pub, Sub},
    zmq_accept::zmq_accept,
    zmq_bind::{zmq_bind, zmq_unbind},
    zmq_connect::zmq_connect,
    zmq_error::ZmqError,
};

#[tokio::main]
async fn main() -> Result<(), ZmqError> {
    let address = "tcp://127.0.0.1:5555";

    let listener = zmq_bind(&address).await?;
    let mut publisher = ZmqPublisherSocket::new();

    let client = zmq_connect::<Sub>(&address, None, false).await?;
    let mut subscriber = ZmqSubscriberSocket::new(client);

    subscriber.subscribe_topic("NEWS").await?;

    let server = zmq_accept::<Pub>(listener.clone(), None, false).await?;
    let subscriber_id = publisher.add_subscriber(server).await?;

    publisher.zmq_publish("NEWS", b"Hello subscribers").await?;

    let mut buffer = [0u8; 1024];

    if let Some(message) = subscriber.zmq_subscribe(&mut buffer).await? {
        println!("Received: {:?}", String::from_utf8_lossy(&message));
    }

    subscriber.unsubscribe_topic().await?;
    publisher.remove_subscriber(subscriber_id).await?;

    zmq_unbind(listener).await?;

    Ok(())
}
```

### 4. REQ/REP

REQ/REP provides request-response communication between two peers.

The pattern uses explicit socket states:

- REQ cannot send another request while waiting for a response.
- REP cannot receive another request while waiting to send its response.
- A successful response returns both sockets to their respective ready states.

This enforces sequential request-response communication.

## Transport Layer

RustyZmq currently supports two transports.

| Transport | Address format | Description |
|---|---|---|
| TCP | `tcp://127.0.0.1:5555` | Communication over TCP connections. |
| IPC | `ipc:///tmp/rusty_zmq.sock` | Communication through Unix domain sockets. |

The transport implementation is based on Tokio networking primitives:

- `tokio::net::TcpListener`
- `tokio::net::TcpStream`
- `tokio::net::UnixListener`
- `tokio::net::UnixStream`

Both transports use the same message framing implementation.

The listener lifecycle is managed through `zmq_bind()`, `zmq_accept()` and `zmq_unbind()`.

Pending accept operations can be interrupted using a Tokio `CancellationToken` when a listener is unbound.

## Message Framing

RustyZmq uses its own length-prefixed message framing protocol.

Each message consists of:

| Field | Size | Description |
|---|---|---|
| Message length | 8 bytes | Unsigned 64-bit big-endian integer. |
| Payload | Variable | Message bytes. |

The sender encodes the payload length as a `u64`, followed by the payload.

The receiver uses an internal `ReadFrame` buffer to handle partial reads. It reads the 8-byte header, converts the length to `usize`, and reads the corresponding payload.

The current implementation has a maximum accepted incoming payload size of **1024 bytes**. The caller-provided receive buffer must also be large enough to hold the message; otherwise, the receive operation returns an error.

The protocol is independent of the underlying TCP or IPC transport.

## Heartbeat and Reconnection

RustyZmq implements heartbeat monitoring using `PING` and `PONG` control messages.

Heartbeat handling runs inside the asynchronous connection task alongside application message processing.

Characteristics:

- The connection periodically sends a `PING` message.
- A received `PING` triggers an immediate `PONG` response.
- A received `PONG` updates the heartbeat status.
- Missing or delayed heartbeat responses trigger retry handling.
- Retry handling uses exponential backoff.
- When the heartbeat retry limit is exhausted, the connection task returns a `HeartBeatRetryFinished` error.

Default heartbeat configuration:

| Parameter | Default |
|---|---:|
| Heartbeat interval | 2 seconds |
| Heartbeat timeout | 4 seconds |
| Reconnection backoff | 3 seconds |
| Heartbeat skip cutoff | 5 |

The heartbeat configuration can be customized using `SocketHeartBeatConfig`.

Both `zmq_connect()` and `zmq_accept()` accept an optional heartbeat configuration and a boolean indicating whether reconnection is allowed.

Reconnection behaviour:

ReconnectionPolicy:
| Policy | Behaviour |
|---|---|
| Disabled | Never attempt reconnection |
| Once | Attempt one reconnection after heartbeat retry exhaustion |

- Reconnection is disabled when `ReconnectionPolicy` is `None`.
- When `Once`, reconnection is attempted once after heartbeat retries are exhausted.
- A connecting socket establishes a new connection using its original communication type.
- An accepting socket waits for a new connection using its original listener.
- The existing application communication channels are reused for the replacement connection.

Reconnection is currently limited to heartbeat retry exhaustion. Other connection and I/O errors do not trigger the reconnection mechanism.

## Socket Timeouts

The underlying `ZmqSocket` implementation supports independent send and receive timeouts.

Internally, the timeout configuration is represented by `SocketTimeout`:

```rust
socket.set_send_timeout(Duration::from_secs(5));
socket.set_receive_timeout(Duration::from_secs(10));
```

By default, no timeout is configured.

The timeout handling applies to asynchronous application-channel operations:

- Send timeout: waiting to enqueue an outgoing message into the connection task's channel.
- Receive timeout: waiting for an incoming application message from the connection task's channel.

These timeouts do not represent end-to-end network delivery deadlines.

The timeout setters currently exist on the internal `ZmqSocket` implementation; the public messaging-pattern wrapper types do not expose these setters.

## Error Handling

RustyZmq exposes a common `ZmqError` type for handling failures.

Errors cover operations such as:

- Binding and connecting.
- Accepting connections.
- Sending and receiving messages.
- Socket and transport operations.
- Address and integer conversions.
- Messaging-pattern operations.
- Timeouts and heartbeat failures.
- Heartbeat retry exhaustion.
- Asynchronous task failures.
- Temporary directory operations used during testing.

Public operations return `Result` rather than requiring callers to handle failures through panics.

## Installation

Clone the repository:

```bash
git clone https://github.com/soumyasen1809/RustyZmq.git
cd RustyZmq
```

Build the project:

```bash
cargo build
```

Run the tests:

```bash
cargo test
```

For local development in another Rust project, add RustyZmq as a path dependency:

```toml
[dependencies]
rusty_zmq = { git = "https://github.com/soumyasen1809/RustyZmq", tag = "v-1.0.0" }
tokio = { version = "1", features = ["full"] }
```

RustyZmq uses Rust Edition 2024 and requires a compatible Rust toolchain (Rust 1.85 or newer).

## Design Goals

RustyZmq is intended to explore and provide a lightweight asynchronous messaging library with:

- Explicit connection management.
- Clear messaging-pattern semantics.
- Type-level separation of socket operations.
- Asynchronous TCP and IPC communication.
- Controlled per-client buffering.
- Heartbeat monitoring and optional reconnection.
- A simple, independent message framing protocol.
- Minimal unnecessary abstraction.

The project takes inspiration from ZeroMQ's messaging concepts while making independent decisions about its API, transport, framing and internal architecture.

## Project Status

RustyZmq is currently in its alpha stage.

The core messaging patterns, asynchronous transports, heartbeat monitoring and basic reconnection mechanism are implemented. The public API and internal architecture may evolve as the project develops.

## License

See the [LICENSE](LICENSE) file for licensing information.

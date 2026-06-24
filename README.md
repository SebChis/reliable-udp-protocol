# Reliable UDP Protocol Implementation

**Author:** Sebastian Chiselita (324CA)

## Overview
This repository contains a custom connection-oriented protocol built on top of UDP. It ensures reliable, error-free byte stream transmission between a client and a server over a lossy data link with variable latency.

## Key Features Implemented

### 1. Three-Way Handshake with Port Negotiation
- The client initiates the connection by sending a `SYN` packet to port 8032.
- The server creates a dedicated socket on a randomized port and replies with a `SYN-ACK`.
- The client replies with an `ACK` on the new port, successfully establishing the connection.

### 2. Selective Repeat ARQ (Automatic Repeat Request)
- The sender maintains an `unacked_packets` map (mapping `seq_num` to the respective packet).
- Upon a timeout (30ms), the sender retransmits all unacknowledged packets.
- The receiver buffers out-of-order packets in an `out_of_order_packets` map.
- Once the expected sequence number arrives, the receiver processes it along with all sequentially buffered packets.

### 3. Flow Control
- The receiver continuously communicates its `recv_window` (available buffer space) inside every `ACK` packet.
- The sender halts data transmission if `rwnd == 0` to prevent buffer overflow.
- **Window Update:** When the application layer reads data, the receiver actively sends an `ACK` containing the updated `rwnd`.

### 4. Zero-Window Probing
- If the sender has pending data to transmit but `rwnd == 0`, and there are no currently in-flight packets, it dispatches a zero-window probe.
- The receiver responds with an `ACK` detailing the current window state, preventing deadlocks.

### 5. Sequence Number Overflow-Safe Logic
- All `seq_num` comparisons utilize 16-bit arithmetic differences with a threshold of 32768.
- This ensures the correct and safe cyclic behavior (wrap-around) of sequence numbers over long transmissions.

## Core Data Structures (`lib.h`)

```cpp
struct InFlightPacket {
    poli_tcp_data_hdr hdr;
    char payload[MAX_DATA_SIZE];
};

// Added inside the 'connection' struct:
std::deque<char> send_buffer, recv_buffer;
std::map<uint16_t, InFlightPacket> unacked_packets, out_of_order_packets;
uint16_t send_base, next_seq_num, rwnd, rcv_base, recv_buffer_bytes;
```

### Protocol Packet Types (`protocol.h`)
The protocol classifies frames into distinct functional categories via specific type identifiers:
* `TYPE_SYN` (1) — Connection initiation request.
* `TYPE_SYN_ACK` (2) — Server acceptance and port redirection payload.
* `TYPE_ACK` (3) — Handshake finalization and frame acknowledgment.
* `TYPE_DATA` (4) — Encapsulated application-layer payload delivery.
* `TYPE_CTRL` (5) — Discrete control frames used for cumulative ACKs and window updates.

---

## Protocol Hyperparameters

| Parameter | Configuration Value | Context / Rationale |
| :--- | :--- | :--- |
| **Retransmission Timeout (RTO)** | `30 ms` | Tuned to handle network jitter while respecting a base ~4ms link RTT. |
| **Default Window Size** | `20 packets` | Maximum number of concurrent unacknowledged packets allowed in-flight. |
| **Maximum Segment Size (MSS)** | `512 bytes` | Maximum capacity allocated for the raw payload data per packet (`MAX_DATA_SIZE`). |

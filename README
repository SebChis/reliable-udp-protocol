Chiselita Sebastian, 324CA
# Implementare Protocol

## Ce am implementat

### 1. Three-Way Handshake cu negociere de port
- Client trimite SYN pe portul 8032
- Server creaza socket dedicat pe port aleator si raspunde cu SYN-ACK
- Client trimite ACK pe noul port, conexiunea e stabilita

### 2. Selective Repeat ARQ
- Sender mentine `unacked_packets` (map seq_num -> pachet)
- La timeout (30ms) retransmite toate pachetele neconfirmate
- Receiver bufereaza pachete out-of-order in `out_of_order_packets`
- Cand ajunge pachetul asteptat, se proceseaza si cele bufferate

### 3. Flow Control
- Receiver comunica `recv_window` (spatiu liber in buffer) in fiecare ACK
- Sender nu trimite daca `rwnd == 0`
- Window Update: cand aplicatia citeste date, receiver trimite ACK cu noul rwnd

### 4. Zero-Window Probe
- Daca sender are date dar rwnd=0 si nu mai are pachete in-flight, trimite probe
- Receiver raspunde cu starea curenta a ferestrei

### 5. Sequence number overflow-safe
- Toate comparatiile de seq_num folosesc diferenta pe 16 biti cu threshold 32768
- Permite ciclare corecta a numerelor de secventa

### 6. Structuri adaugate in lib.h

```cpp
struct InFlightPacket {
    poli_tcp_data_hdr hdr;
    char payload[MAX_DATA_SIZE];
};

// In struct connection:
std::deque<char> send_buffer, recv_buffer;
std::map<uint16_t, InFlightPacket> unacked_packets, out_of_order_packets;
uint16_t send_base, next_seq_num, rwnd, rcv_base, recv_buffer_bytes;
```

### 7. Tipuri de pachete (in protocol.h)

- TYPE_SYN (1), TYPE_SYN_ACK (2), TYPE_ACK (3) - handshake
- TYPE_DATA (4) - date
- TYPE_CTRL (5) - ACK-uri cumulative si flow control

### 8. Parametri

- Timerul retransmisie: **30ms** (ales pentru RTT ~4ms al link-ului)
- Fereastra implicita: 20 pachete
- MAX_DATA_SIZE: 512 bytes

# Key-Value Store Protocol Specification

This document describes the network protocols supported by the distributed key-value store.
The server supports **dual-protocol autodetection**: clients can connect and communicate using either the human-readable **Text Protocol** or the high-performance **Binary Protocol** on the same port.

---

## Protocol Autodetection
When a TCP connection is established, the server inspects the first two bytes:
- If `0x4B 0x56` (ASCII `'K'`, `'V'`), the connection is handled by the **Binary Framer**.
- Otherwise, the connection is handled by the **Text LineReader**.

---

## Phase 2: Binary Protocol

The binary protocol is designed for high throughput, zero-copy deserialization, and arbitrary binary payloads (including newlines, null bytes, and serialized objects).

### Fixed Header Layout (16 Bytes)

All requests and responses begin with a fixed 16-byte header in **Network Byte Order (Big-Endian)**.

```text
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|          Magic (0x4B56)       |    Version    | Opcode/Status |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                          Request ID                           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                 Key Length / Reserved (0)                     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                Value Length / Payload Length                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

### 1. Request Format

| Offset | Field | Type | Description |
|---|---|---|---|
| `0..1` | **Magic** | `uint16_t` | Constant `0x4B56` (`'K'`, `'V'`) |
| `2` | **Version** | `uint8_t` | Protocol version (`0x01`) |
| `3` | **Opcode** | `uint8_t` | `0x01` = `SET`, `0x02` = `GET`, `0x03` = `DELETE` |
| `4..7` | **Request ID** | `uint32_t` | Client-generated sequence ID (echoed in response) |
| `8..11` | **Key Length** | `uint32_t` | Length of Key in bytes ($\le 64\text{ KiB}$) |
| `12..15` | **Value Length** | `uint32_t` | Length of Value in bytes ($\le 16\text{ MiB}$) |
| `16..` | **Payload** | bytes | `Key Length` bytes followed by `Value Length` bytes |

### 2. Response Format

| Offset | Field | Type | Description |
|---|---|---|---|
| `0..1` | **Magic** | `uint16_t` | Constant `0x4B56` (`'K'`, `'V'`) |
| `2` | **Version** | `uint8_t` | Protocol version (`0x01`) |
| `3` | **Status** | `uint8_t` | `0x00` = `OK`<br>`0x01` = `NOT_FOUND`<br>`0x02` = `ERROR`<br>`0x03` = `SERVER_BUSY` |
| `4..7` | **Request ID** | `uint32_t` | Echoes the request's sequence ID |
| `8..11` | **Reserved** | `uint32_t` | Reserved for cluster flags (currently `0`) |
| `12..15` | **Payload Length**| `uint32_t`| Length of response payload |
| `16..` | **Payload** | bytes | Value bytes for `GET`, error string for `ERROR`, empty otherwise |

### Advantages Over Text Protocol
1. **Arbitrary Payloads:** Values can contain `\n`, `\0`, compressed blobs, protobufs, or images without corrupting the message boundary.
2. **Deterministic Framing:** Instead of searching character-by-character for `\n`, `BinaryFramer` reads 16 header bytes, reads the exact payload length, and dispatches in $O(1)$ time.
3. **Pipelining / Multiplexing:** `Request ID` allows matching responses across concurrent or out-of-order streams.

---

## Phase 1: Text-Based Protocol

The human-readable text protocol remains fully supported.

### Framing
- Commands and responses are framed as ASCII/UTF-8 strings delimited by a single newline character (`\n`).
- Carriage returns (`\r\n`) are stripped.
- Maximum line length: 64 KiB.

### Supported Commands
- `SET <key> <value>\n` $\rightarrow$ `OK\n`
- `GET <key>\n` $\rightarrow$ `<value>\n` or `NOT_FOUND\n`
- `DELETE <key>\n` $\rightarrow$ `OK\n` or `NOT_FOUND\n`

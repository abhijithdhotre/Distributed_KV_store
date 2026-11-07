# Protocol Architecture & Packet Specification

This document provides a comprehensive technical guide to the network protocols used in the Distributed Key-Value Store: the **Binary Protocol** and the **Text Protocol**. It explains the internal structure of their message packets, how messages are framed, and the socket I/O mechanics used to send and read them reliably over TCP.

---

## 1. Overview & Dual-Protocol Philosophy

The server listens on a single TCP port (default: `9000`) and supports two distinct communication protocols via **runtime autodetection**:

```mermaid
flowchart TD
    Client["Client Connection"] -->|Connects to port 9000| Server["KV Server"]
    Server --> Peek["Inspect First 2 Bytes"]
    Peek -->|0x4B 0x56 'KV'| BinaryPath["Binary Protocol Mode<br/>(BinaryFramer)"]
    Peek -->|Any other bytes| TextPath["Text Protocol Mode<br/>(LineReader)"]
    
    BinaryPath --> Handler["RequestHandler"]
    TextPath --> Handler
```

### Why Two Protocols?
- **Text Protocol (Phase 1):** Human-readable, command-line friendly, and easy to interact with using standard tools like `nc` (netcat), `telnet`, or simple shell scripts.
- **Binary Protocol (Phase 2):** High-efficiency, length-prefixed protocol designed for machine-to-machine production workloads. It eliminates delimiter scanning, supports arbitrary binary payloads (e.g., images, protobufs, embedded null bytes), and includes request IDs for pipelining.

---

## 2. Binary Protocol Specification

The binary protocol is structured around a fixed **16-byte header** followed by a variable-length payload. All integer fields are encoded in **Network Byte Order (Big-Endian)**.

### Fixed 16-Byte Header Layout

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
|                                                               |
|                 Variable-Length Payload ...                   |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

---

### Request Packet Structure

A request packet is emitted by the client to perform an operation on the key-value store.

```mermaid
flowchart LR
    subgraph Header["Fixed 16-Byte Header"]
        direction TB
        H1["Magic: 0x4B56 (2B)"]
        H2["Version: 0x01 (1B)"]
        H3["Opcode: SET/GET/DEL (1B)"]
        H4["Request ID (4B)"]
        H5["Key Length: K (4B)"]
        H6["Value Length: V (4B)"]
    end

    subgraph Payload["Variable Payload"]
        direction TB
        P1["Key Bytes (K bytes)"]
        P2["Value Bytes (V bytes)"]
    end

    Header --> Payload
```

#### Request Field Reference
| Byte Offset | Field Name | Type | Description |
|---|---|---|---|
| `0..1` | **Magic** | `uint16_t` | Constant identifier `0x4B56` (ASCII `'K'`, `'V'`). |
| `2` | **Version** | `uint8_t` | Protocol version; currently `0x01`. |
| `3` | **Opcode** | `uint8_t` | Command to execute:<br>• `0x01` = `SET`<br>• `0x02` = `GET`<br>• `0x03` = `DELETE` |
| `4..7` | **Request ID** | `uint32_t` | Sequence identifier chosen by client. Echoed back in the response. |
| `8..11` | **Key Length** | `uint32_t` | Size of key in bytes (Maximum: 64 KiB = `65,536` bytes). |
| `12..15` | **Value Length** | `uint32_t` | Size of value in bytes (Maximum: 16 MiB = `16,777,216` bytes). For `GET` and `DELETE`, this is set to `0`. |
| `16..` | **Payload** | bytes | Contiguous bytes: first `Key Length` bytes, immediately followed by `Value Length` bytes. |

---

### Response Packet Structure

A response packet is returned by the server for every received request.

```mermaid
flowchart LR
    subgraph Header["Fixed 16-Byte Header"]
        direction TB
        R1["Magic: 0x4B56 (2B)"]
        R2["Version: 0x01 (1B)"]
        R3["Status Code (1B)"]
        R4["Request ID (4B)"]
        R5["Reserved: 0x00000000 (4B)"]
        R6["Payload Length: P (4B)"]
    end

    subgraph Payload["Variable Payload"]
        direction TB
        RP["Payload Bytes (P bytes)<br/>(Value data or Error message)"]
    end

    Header --> Payload
```

#### Response Field Reference
| Byte Offset | Field Name | Type | Description |
|---|---|---|---|
| `0..1` | **Magic** | `uint16_t` | Constant identifier `0x4B56` (ASCII `'K'`, `'V'`). |
| `2` | **Version** | `uint8_t` | Protocol version; currently `0x01`. |
| `3` | **Status** | `uint8_t` | Operation outcome:<br>• `0x00` = `OK`<br>• `0x01` = `NOT_FOUND`<br>• `0x02` = `ERROR`<br>• `0x03` = `SERVER_BUSY` |
| `4..7` | **Request ID** | `uint32_t` | Identical to the `Request ID` from the client request. |
| `8..11` | **Reserved** | `uint32_t` | Set to `0` (reserved for future cluster routing / flags). |
| `12..15` | **Payload Length**| `uint32_t`| Length of the following response payload in bytes. |
| `16..` | **Payload** | bytes | For successful `GET`: retrieved value bytes.<br>For `ERROR`: human-readable error string.<br>For `OK` (SET/DELETE) or `NOT_FOUND`: length is `0` (no payload). |

---

### Binary Safety
Because lengths are explicitly declared in the header:
- Keys and values may contain **any byte pattern**, including null bytes (`\0`), newlines (`\n`), carriage returns (`\r`), or binary serialized formats (JSON, Protobuf, FlatBuffers, raw binary blobs).
- No byte escaping, encoding, or delimiter scanning is required.

---

## 3. Text Protocol Specification

The text protocol is a line-oriented ASCII protocol. Each request and response is framed by a newline (`\n`) character.

### Grammar & Framing
- Each command is a single line terminated by `\n` (LF). A trailing `\r` (CR) before `\n` is automatically stripped.
- Words are separated by whitespace (spaces or tabs).
- Maximum line length is enforced at **64 KiB** (`65,536` bytes) to prevent denial-of-service memory exhaustion.

### Client Request Grammar

```text
SET <key> <value>\n
GET <key>\n
DELETE <key>\n
```

1. **`SET <key> <value>\n`**:
   - `key`: The first token after `SET` (cannot contain spaces).
   - `value`: All characters remaining on the line after the key (may contain internal spaces).
2. **`GET <key>\n`**:
   - Requires exactly one argument (`key`). Extra tokens result in a syntax error.
3. **`DELETE <key>\n`**:
   - Requires exactly one argument (`key`). Extra tokens result in a syntax error.

### Server Response Grammar

| Command Outcome | Response Wire Format | Description |
|---|---|---|
| Successful `SET` | `OK\n` | Operation applied successfully. |
| Successful `GET` | `<value>\n` | The value associated with the key. |
| Key Not Found (`GET` or `DELETE`) | `NOT_FOUND\n` | Key does not exist in the store. |
| Successful `DELETE` | `OK\n` | Key existed and was deleted. |
| Syntax / Logic Error | `ERROR: <reason>\n` | Malformed line, missing arguments, or server issue. |
| Connection Overloaded | `ERROR: Server busy\n` | Max client connection limit reached. |

---

## 4. How Packets Are Sent Over Sockets

TCP is an unstructured byte stream protocol. It does **not** preserve application message boundaries:
- A single call to `write()` or `send()` does not guarantee that all bytes are transmitted in one network packet.
- In Linux, `::send()` can return a partial byte count if socket write buffers are congested.
- If a client abruptly disconnects, calling `send()` can trigger a fatal `SIGPIPE` signal that terminates the server process.

### Robust Sending: `send_all()`
To guarantee complete and safe delivery, the codebase provides `send_all()`:

```mermaid
flowchart TD
    Start["send_all(fd, data)"] --> Check{"Is data empty?"}
    Check -- Yes --> Success["Return true (Complete)"]
    Check -- No --> CallSend["send(fd, data.data(), data.size(), MSG_NOSIGNAL)"]
    
    CallSend --> Result{"send() Return Value (n)"}
    Result -- "n > 0" --> Advance["data.remove_prefix(n)"]
    Advance --> Check
    Result -- "n < 0 and errno == EINTR" --> CallSend
    Result -- "n < 0 (Other error)" --> Failure["Return false (Connection broken)"]
```

#### Key Implementation Details:
1. **`MSG_NOSIGNAL` Flag:** Passed to `::send()` so that broken connections return `-1` with `errno == EPIPE` instead of killing the process with `SIGPIPE`.
2. **Loop Iteration:** Advances a `std::string_view` or byte span until all remaining bytes are acknowledged by the kernel socket buffer.
3. **Interrupted Calls (`EINTR`):** Automatically retried without reporting an error.

---

## 5. How Packets Are Read & Framed

Because TCP delivers arbitrary streams of bytes, packets can arrive in two problematic ways:
1. **Packet Fragmentation:** A single request arrives in multiple smaller TCP chunks (e.g. 16-byte header arrives first, payload arrives 5 ms later).
2. **Pipelining / Concatenation:** Multiple requests sent by a fast client arrive concatenated in a single TCP read buffer.

```text
[ TCP Stream: Chunk 1 ] ---> [ Header (16B) + Partial Key (4B) ]
[ TCP Stream: Chunk 2 ] ---> [ Rest of Key + Value + Next Header (16B) ... ]
```

To solve this, the server uses dedicated stateful framers: **`BinaryFramer`** and **`LineReader`**.

---

### Reading Binary Packets: `BinaryFramer`

`BinaryFramer` accumulates bytes in an internal buffer and processes them in $O(1)$ time using length prefixes:

```mermaid
flowchart TD
    Start["BinaryFramer::next_request(fd, out, err)"] --> CheckHeader{"Buffer has at least<br/>16 bytes?"}
    
    CheckHeader -- No --> ReadSocket["Read more bytes from socket (recv)"]
    ReadSocket --> SocketCheck{"recv() status"}
    SocketCheck -- "n == 0" --> Closed["Return Closed"]
    SocketCheck -- "n < 0" --> Error["Return Error"]
    SocketCheck -- "n > 0" --> AppendBuf["Append bytes to internal buffer"] --> CheckHeader
    
    CheckHeader -- Yes --> ParseHeader["Decode 16-Byte Header<br/>(Magic, Version, Opcode, Lengths)"]
    ParseHeader --> ValidateHeader{"Header Valid?"}
    ValidateHeader -- No --> ProtoError["Return ProtocolError"]
    
    ValidateHeader -- Yes --> CheckPayload{"Buffer size >=<br/>16 + key_len + val_len?"}
    CheckPayload -- No --> ReadSocket
    
    CheckPayload -- Yes --> Extract["Extract Request Object<br/>Advance unread pointer"]
    Extract --> Compact["Slide / Compact buffer if needed"]
    Compact --> ReturnOk["Return Ok"]
```

#### Step-by-Step Framing Process:
1. **Header Check:** If fewer than 16 bytes exist in the buffer, call `::recv()` to fetch incoming network chunks.
2. **Header Decode:** Reads Big-Endian fields (`read_u16_be`, `read_u32_be`). Validates magic `0x4B56` and version `0x01`.
3. **Size Check:** Computes `total_expected = 16 + key_len + val_len`. If the buffer has not yet accumulated `total_expected` bytes, it continues reading from the socket without discarding the header.
4. **Zero-Copy Extraction:** Once `total_expected` bytes are present, extracts `req.key` and `req.value` directly using pointer offsets.
5. **Buffer Compaction:** Advances the read offset. When the buffer becomes empty, it resets offsets to avoid unnecessary allocations.

---

### Reading Text Lines: `LineReader`

`LineReader` buffers incoming bytes and searches for the delimiter `\n`:

```mermaid
flowchart TD
    Start["LineReader::next_line(fd, out)"] --> Scan{"Buffer contains '\n'?"}
    
    Scan -- Yes --> ExtractLine["Extract line up to '\n'<br/>Strip trailing '\r' if present"]
    ExtractLine --> ReturnLine["Return Line"]
    
    Scan -- No --> CheckLimit{"Buffer size > max_line_bytes (64KB)?"}
    CheckLimit -- Yes --> TooLong["Return TooLong (Close connection)"]
    
    CheckLimit -- No --> Compact["Compact consumed prefix"]
    Compact --> ReadChunk["recv(fd, chunk, 4096)"]
    ReadChunk --> Status{"recv() result"}
    Status -- "0" --> Closed["Return Closed"]
    Status -- "< 0" --> Error["Return Error"]
    Status -- "> 0" --> Append["Append chunk to buffer"] --> Scan
```

---

## 6. Runtime Protocol Autodetection

When a new client connects, the server performs protocol autodetection:

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Server as Server (Worker Thread)
    participant Framer as BinaryFramer / LineReader
    
    Client->>Server: Connect (TCP Handshake)
    Note over Server: Server reads initial 2 bytes
    Server->>Client: recv(fd, &buf, 2)
    
    alt Bytes == 0x4B 0x56 ('K', 'V')
        Note over Server: Binary Protocol Detected!
        Server->>Framer: Initialize BinaryFramer<br/>append_initial_bytes(0x4B, 0x56)
        loop Binary Request Loop
            Client->>Server: Send Binary Packet
            Server->>Client: Send Binary Response
        end
    else Any other bytes
        Note over Server: Text Protocol Detected!
        Server->>Framer: Initialize LineReader<br/>append_initial_bytes(first_2_bytes)
        loop Text Request Loop
            Client->>Server: Send "GET key\n"
            Server->>Client: Send "value\n"
        end
    end
```

### Why This Design Is Resilient:
- **Zero Byte Loss:** The 2 inspected bytes are never discarded; they are prepended directly into the framer's initial buffer.
- **Single Port Simplicity:** Clients can use text or binary without configuring separate ports.
- **One-Time Cost:** Autodetection runs only once per connection lifecycle during the initial handshake. Subsequent requests on the same connection proceed straight through their dedicated framer.

---

## 7. Protocol Comparison Summary

| Characteristic | Text Protocol | Binary Protocol |
|---|---|---|
| **Framing Method** | Delimiter-based (`\n`) | Length-prefixed (16-byte fixed header) |
| **Parsing Complexity** | Linear scan $O(N)$ for `\n` and spaces | $O(1)$ direct header offset decoding |
| **Binary Safety** | Keys/values cannot contain newlines or null bytes | 100% binary safe (arbitrary raw byte sequences) |
| **Pipelining Support** | Difficult to match out-of-order | Built-in `Request ID` field echoed in response |
| **Payload Size Limits** | Max line size: 64 KiB | Key: up to 64 KiB, Value: up to 16 MiB |
| **Primary Use Case** | Interactive debugging (`nc`, `telnet`, scripts) | Production high-concurrency client libraries |

# Key-Value Store Protocol Specification

This document describes the network protocol used to interact with the key-value store.

## Phase 1: Text-Based Protocol

In Phase 1, communication between clients and the server is handled via plain text over TCP.

### Framing
- Commands and responses are framed as ASCII/UTF-8 strings delimited by a single newline character (`\n`).
- Carriage returns (`\r\n`) are tolerated by the parser and stripped.
- Maximum line length is enforced (default: 64 KiB). Messages exceeding this limit will trigger an error and immediate disconnection.

### Case Sensitivity Rules
- **Command verbs** are case-insensitive (`SET`, `set`, `sEt` are all equivalent).
- **Keys and values** are strictly case-sensitive (`Key1` != `key1`).

### Supported Commands

#### 1. `SET <key> <value>`
- **Description:** Inserts or updates the value associated with `<key>`.
- **Arguments:**
  - `<key>`: Must be a non-empty string with no whitespace.
  - `<value>`: Everything following `<key>` up to the newline. May contain whitespace.
- **Success Response:** `OK\n`
- **Error Response:** `ERROR: Usage: SET key value\n`

#### 2. `GET <key>`
- **Description:** Retrieves the value associated with `<key>`.
- **Arguments:** Exactly one `<key>`. Extra arguments are rejected.
- **Success Response:** `<value>\n`
- **Missing Key Response:** `NOT_FOUND\n`
- **Error Response:** `ERROR: Usage: GET key\n` or `ERROR: Too many arguments. Usage: GET key\n`

#### 3. `DELETE <key>`
- **Description:** Removes `<key>` and its associated value from the store.
- **Arguments:** Exactly one `<key>`. Extra arguments are rejected.
- **Success Response (if key existed):** `OK\n`
- **Missing Key Response (if key did not exist):** `NOT_FOUND\n`
- **Error Response:** `ERROR: Usage: DELETE key\n` or `ERROR: Too many arguments. Usage: DELETE key\n`

### Error Responses
All server-side error responses begin with the prefix `ERROR: ` followed by a descriptive message and ending with `\n`.
Common errors:
- `ERROR: Unknown command\n`
- `ERROR: Line too long\n`
- `ERROR: Server busy\n`
- `ERROR: Internal error\n`

### Limitations of Text Protocol (Motivation for Phase 2 Binary Protocol)
1. **Values cannot contain raw newlines:** Newlines are reserved as line delimiters.
2. **Ambiguity:** If a key's value is literally `"NOT_FOUND"` or `"OK"`, a client cannot distinguish whether the key exists with that string or if it is a protocol status.
3. **Parsing Overhead:** String tokenization and scanning delimiters add CPU overhead compared to fixed-length binary headers.

These limitations are directly addressed by Phase 2 (Binary Protocol).

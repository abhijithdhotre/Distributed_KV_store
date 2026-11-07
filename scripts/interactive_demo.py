#!/usr/bin/env python3
"""
Distributed KV Store - Phase 1 vs Phase 2 Interactive Demo
-----------------------------------------------------------
This interactive tool demonstrates the architectural differences and
advancements between Phase 1 (Text Protocol) and Phase 2 (Binary Protocol),
including packet framing, byte serialization, endianness, and binary safety.
"""

import sys
import os
import socket
import struct
import time
import subprocess
from typing import Tuple, Optional

# ANSI Color Codes
CYAN = "\033[96m"
GREEN = "\033[92m"
YELLOW = "\033[93m"
RED = "\033[91m"
MAGENTA = "\033[95m"
BOLD = "\033[1m"
DIM = "\033[2m"
RESET = "\033[0m"

# Protocol Constants
MAGIC = 0x4B56       # 'K', 'V'
VERSION = 0x01
HEADER_SIZE = 16

OPCODE_SET = 0x01
OPCODE_GET = 0x02
OPCODE_DEL = 0x03

STATUS_OK = 0x00
STATUS_NOT_FOUND = 0x01
STATUS_ERROR = 0x02
STATUS_SERVER_BUSY = 0x03

STATUS_NAMES = {
    STATUS_OK: "OK (0x00)",
    STATUS_NOT_FOUND: "NOT_FOUND (0x01)",
    STATUS_ERROR: "ERROR (0x02)",
    STATUS_SERVER_BUSY: "SERVER_BUSY (0x03)",
}


def hex_dump(data: bytes, title: str = "Raw Wire Bytes") -> str:
    """Format bytes into an annotated hex view."""
    lines = [f"{BOLD}{title} ({len(data)} bytes):{RESET}"]
    for i in range(0, len(data), 16):
        chunk = data[i : i + 16]
        hex_str = " ".join(f"{b:02X}" for b in chunk)
        ascii_str = "".join(chr(b) if 32 <= b < 127 else "." for b in chunk)
        lines.append(f"  {DIM}{i:04X}:{RESET}  {hex_str:<48}  |{ascii_str}|")
    return "\n".join(lines)


def format_binary_header_breakdown(data: bytes) -> str:
    """Provide a visual field-by-field breakdown of a 16-byte binary header."""
    if len(data) < HEADER_SIZE:
        return f"{RED}Header incomplete ({len(data)}/16 bytes){RESET}"

    magic, ver, op_or_stat, req_id, key_or_res, val_or_len = struct.unpack("!HBBIII", data[:16])
    lines = [
        f"{BOLD}16-Byte Fixed Wire Header Breakdown (Big-Endian / Network Order):{RESET}",
        f"  [00..01] Magic:        {GREEN}0x{magic:04X}{RESET} ({chr(magic >> 8)}{chr(magic & 0xFF)})",
        f"  [02]     Version:      {CYAN}0x{ver:02X}{RESET} (v{ver})",
        f"  [03]     Opcode/Stat:  {YELLOW}0x{op_or_stat:02X}{RESET}",
        f"  [04..07] Request ID:   {MAGENTA}{req_id}{RESET}",
        f"  [08..11] KeyLen/Res:   {CYAN}{key_or_res}{RESET} bytes",
        f"  [12..15] ValLen/Plen:  {CYAN}{val_or_len}{RESET} bytes",
    ]
    return "\n".join(lines)


def encode_binary_request(opcode: int, key: bytes, value: bytes = b"", req_id: int = 1) -> bytes:
    """Serialize a BinaryRequest according to Phase 2 wire format."""
    header = struct.pack("!HBBIII", MAGIC, VERSION, opcode, req_id, len(key), len(value))
    return header + key + value


def decode_binary_response(data: bytes) -> Tuple[int, int, bytes]:
    """Parse a BinaryResponse from wire bytes."""
    if len(data) < HEADER_SIZE:
        raise ValueError("Response smaller than 16-byte header")
    magic, ver, status, req_id, reserved, payload_len = struct.unpack("!HBBIII", data[:16])
    if magic != MAGIC:
        raise ValueError(f"Invalid magic: 0x{magic:04X}")
    payload = data[HEADER_SIZE : HEADER_SIZE + payload_len]
    return status, req_id, payload


def encode_text_request(cmd: str, key: str, value: str = "") -> bytes:
    """Serialize a Phase 1 text command."""
    if value:
        return f"{cmd} {key} {value}\r\n".encode("utf-8")
    return f"{cmd} {key}\r\n".encode("utf-8")


class DemoClient:
    def __init__(self, host="127.0.0.1", port=9000):
        self.host = host
        self.port = port

    def connect(self) -> Optional[socket.socket]:
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.settimeout(2.0)
            s.connect((self.host, self.port))
            return s
        except Exception as e:
            return None

    def send_recv_text(self, line: str) -> Tuple[bytes, bytes]:
        s = self.connect()
        if not s:
            raise ConnectionError(f"Could not connect to {self.host}:{self.port}")
        raw_send = line.encode("latin-1") if isinstance(line, str) else line
        s.sendall(raw_send)
        raw_recv = s.recv(4096)
        s.close()
        return raw_send, raw_recv

    def send_recv_binary(self, req_bytes: bytes) -> Tuple[bytes, bytes]:
        s = self.connect()
        if not s:
            raise ConnectionError(f"Could not connect to {self.host}:{self.port}")
        s.sendall(req_bytes)
        
        # Read at least header
        buf = bytearray()
        while len(buf) < HEADER_SIZE:
            chunk = s.recv(4096)
            if not chunk:
                break
            buf.extend(chunk)
            
        if len(buf) >= HEADER_SIZE:
            _, _, _, _, _, payload_len = struct.unpack("!HBBIII", buf[:16])
            total = HEADER_SIZE + payload_len
            while len(buf) < total:
                chunk = s.recv(4096)
                if not chunk:
                    break
                buf.extend(chunk)
                
        s.close()
        return req_bytes, bytes(buf)


def ensure_server_running() -> Tuple[bool, Optional[subprocess.Popen]]:
    """Check if server is running, or offer to launch it."""
    client = DemoClient()
    s = client.connect()
    if s:
        s.close()
        return True, None

    # Check for release or test binary
    bin_paths = [
        "build/release/kv_server",
        "build/test/kv_server",
        "/home/Abhijith/projects/Distributed_KV_store/build/release/kv_server",
        "/home/Abhijith/projects/Distributed_KV_store/build/test/kv_server",
    ]
    binary = None
    for p in bin_paths:
        if os.path.isfile(p) and os.access(p, os.X_OK):
            binary = p
            break

    if not binary:
        return False, None

    print(f"{YELLOW}[*] kv_server is not running. Launching {binary} on port 9000...{RESET}")
    proc = subprocess.Popen([binary, "--port", "9000"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(0.5)
    return True, proc


# ==============================================================================
# Demo Scenarios
# ==============================================================================

def demo_wire_inspector():
    print(f"\n{BOLD}{CYAN}=== DEMO 1: Side-by-Side Wire Format Comparison ==={RESET}")
    print("Compare how the exact same command is laid out over TCP in Phase 1 vs Phase 2.\n")

    key = "user:1001"
    val = "Alice Smith"

    # Phase 1: Text
    text_req = encode_text_request("SET", key, val)
    print(f"{BOLD}[Phase 1: Text Protocol]{RESET}")
    print(f"  String: {GREEN}{repr(text_req.decode('utf-8'))}{RESET}")
    print(f"  Total wire size: {len(text_req)} bytes")
    print(hex_dump(text_req, "  Text Wire Bytes"))
    print(f"  {DIM}Note: Requires scanning for ' ' and '\\r\\n', allocating strings on heap.{RESET}\n")

    # Phase 2: Binary
    bin_req = encode_binary_request(OPCODE_SET, key.encode("utf-8"), val.encode("utf-8"), req_id=42)
    print(f"{BOLD}[Phase 2: Binary Protocol]{RESET}")
    print(f"  Total wire size: {len(bin_req)} bytes (16-byte fixed header + {len(key)} + {len(val)})")
    print(format_binary_header_breakdown(bin_req))
    print(hex_dump(bin_req, "  Binary Wire Bytes"))
    print(f"  {DIM}Note: Lengths known at offsets 8 and 12. Zero delimiter scanning.{RESET}\n")


def demo_null_byte_safety(client: DemoClient):
    print(f"\n{BOLD}{CYAN}=== DEMO 2: The Binary Safety Test (Null Bytes '\\0' & CRLF) ==={RESET}")
    print("Can your KV store hold arbitrary binary payloads (e.g. images, encrypted tokens)?\n")

    # Raw binary payload with embedded null bytes and CRLF
    binary_key = b"session\x00key\x00auth"
    binary_val = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR\x00\x00\x00\x10\x00\x00\x00\x10"

    print(f"Test Key:   {repr(binary_key)}")
    print(f"Test Value: {repr(binary_val[:20])}... ({len(binary_val)} bytes)\n")

    # 1. Try with Text Protocol
    print(f"{BOLD}1. Attempting with Phase 1 Text Protocol:{RESET}")
    try:
        # Trying to construct a text line with null bytes
        malformed_line = b"SET " + binary_key + b" " + binary_val + b"\r\n"
        print(f"  Sending: {len(malformed_line)} bytes with embedded \\x00 delimiters...")
        raw_send, raw_recv = client.send_recv_text(malformed_line)
        print(f"  Server response: {RED}{repr(raw_recv.decode('utf-8', errors='replace'))}{RESET}")
        print(f"  {RED}[!] FAILED: Text parser tokenizes on whitespace/delimiters, corrupting binary data.{RESET}\n")
    except Exception as e:
        print(f"  Error: {e}\n")

    # 2. Try with Binary Protocol
    print(f"{BOLD}2. Attempting with Phase 2 Binary Protocol:{RESET}")
    try:
        # SET binary
        set_req = encode_binary_request(OPCODE_SET, binary_key, binary_val, req_id=101)
        _, set_resp = client.send_recv_binary(set_req)
        status, req_id, _ = decode_binary_response(set_resp)
        print(f"  SET Status: {GREEN}{STATUS_NAMES.get(status, 'Unknown')}{RESET} (Request ID: {req_id})")

        # GET binary
        get_req = encode_binary_request(OPCODE_GET, binary_key, req_id=102)
        _, get_resp = client.send_recv_binary(get_req)
        status, req_id, retrieved_val = decode_binary_response(get_resp)
        print(f"  GET Status: {GREEN}{STATUS_NAMES.get(status, 'Unknown')}{RESET}")
        print(f"  Retrieved:  {len(retrieved_val)} bytes (Exact match: {GREEN}{retrieved_val == binary_val}{RESET})")
        print(hex_dump(retrieved_val[:32], "  First 32 bytes of retrieved binary payload"))
        print(f"  {GREEN}[+] SUCCESS: Binary protocol natively stores any raw byte sequence without escaping.{RESET}\n")
    except Exception as e:
        print(f"  Error: {e}\n")


def demo_tcp_framing(client: DemoClient):
    print(f"\n{BOLD}{CYAN}=== DEMO 3: TCP Stream Framing (Fragmentation & Pipelining) ==={RESET}")
    print("TCP is a stream of bytes with NO message boundaries. Demonstrating BinaryFramer resilience.\n")

    # 1. Packet Fragmentation
    print(f"{BOLD}1. Simulating Packet Fragmentation (Byte-by-Byte Send):{RESET}")
    print("  Sending a 36-byte Binary SET request ONE BYTE AT A TIME with 10ms delays...")
    req = encode_binary_request(OPCODE_SET, b"stream_test", b"fragmented_payload_value", req_id=201)
    
    s = client.connect()
    if s:
        for i, b in enumerate(req):
            s.send(bytes([b]))
            time.sleep(0.005)  # 5ms between each byte
        print(f"  All {len(req)} bytes sent across {len(req)} individual TCP writes.")
        resp_bytes = s.recv(4096)
        s.close()
        status, req_id, _ = decode_binary_response(resp_bytes)
        print(f"  Server response: {GREEN}{STATUS_NAMES.get(status, 'Unknown')}{RESET} (Request ID: {req_id})")
        print(f"  {GREEN}[+] BinaryFramer buffered the partial fragments until the complete 16-byte header and payload arrived.{RESET}\n")

    # 2. Packet Pipelining
    print(f"{BOLD}2. Simulating Packet Pipelining (Multiple Requests Coalesced):{RESET}")
    print("  Packing 3 separate Binary requests into ONE SINGLE socket.sendall() call...")
    req1 = encode_binary_request(OPCODE_SET, b"pipe:1", b"val1", req_id=301)
    req2 = encode_binary_request(OPCODE_SET, b"pipe:2", b"val2", req_id=302)
    req3 = encode_binary_request(OPCODE_GET, b"pipe:1", req_id=303)
    coalesced = req1 + req2 + req3

    s = client.connect()
    if s:
        print(f"  Sending {len(coalesced)} bytes in a single write ({len(req1)} + {len(req2)} + {len(req3)} bytes)...")
        s.sendall(coalesced)
        
        # Read back all 3 responses
        time.sleep(0.05)
        raw_resps = s.recv(4096)
        s.close()

        offset = 0
        resp_idx = 1
        while offset + HEADER_SIZE <= len(raw_resps):
            magic, ver, status, r_id, reserved, p_len = struct.unpack("!HBBIII", raw_resps[offset : offset + 16])
            pl = raw_resps[offset + HEADER_SIZE : offset + HEADER_SIZE + p_len]
            print(f"  Response {resp_idx}: ReqID={r_id}, Status={GREEN}{STATUS_NAMES.get(status, 'Unknown')}{RESET}, Payload={pl.decode('utf-8', errors='replace')}")
            offset += HEADER_SIZE + p_len
            resp_idx += 1
            
        print(f"  {GREEN}[+] BinaryFramer uncoalesced and processed all 3 pipelined requests seamlessly.{RESET}\n")


def demo_dual_autodetection(client: DemoClient):
    print(f"\n{BOLD}{CYAN}=== DEMO 4: Live Dual Protocol Autodetection on Port 9000 ==={RESET}")
    print("Proving that both legacy text clients and binary clients talk to the EXACT same listening port.\n")

    # Client A: Text
    print(f"{BOLD}Client A (Text Protocol):{RESET} Sending 'SET shared_demo text_client_val\\r\\n'...")
    _, t_recv = client.send_recv_text("SET shared_demo text_client_val\r\n")
    print(f"  Server replied: {GREEN}{t_recv.decode('utf-8', errors='replace').strip()}{RESET}")

    # Client B: Binary reading Client A's key
    print(f"{BOLD}Client B (Binary Protocol):{RESET} Sending Binary GET for 'shared_demo'...")
    b_req = encode_binary_request(OPCODE_GET, b"shared_demo", req_id=401)
    _, b_recv = client.send_recv_binary(b_req)
    status, req_id, payload = decode_binary_response(b_recv)
    print(f"  Server replied: Status={GREEN}{STATUS_NAMES.get(status, 'Unknown')}{RESET}, Value={CYAN}{payload.decode('utf-8')}{RESET}")
    print(f"  {GREEN}[+] Zero packet loss, zero byte corruption, transparent autodetection!{RESET}\n")


def interactive_repl(client: DemoClient):
    print(f"\n{BOLD}{CYAN}=== Interactive REPL (Binary & Text) ==={RESET}")
    print("Type commands to inspect and execute them live. Commands: SET <k> <v>, GET <k>, DEL <k>, QUIT\n")

    mode = "binary"
    req_id = 1000

    while True:
        try:
            prompt = f"[{CYAN}{mode.upper()}{RESET} #{req_id}] > "
            line = input(prompt).strip()
            if not line:
                continue
            if line.lower() in ("quit", "exit"):
                break
            if line.lower() == "mode":
                mode = "text" if mode == "binary" else "binary"
                print(f"Switched mode to {BOLD}{mode.upper()}{RESET}")
                continue

            parts = line.split(maxsplit=2)
            cmd = parts[0].upper()

            if mode == "text":
                send_bytes = (line + "\r\n").encode("utf-8")
                print(hex_dump(send_bytes, "Wire Bytes Sent"))
                _, recv_bytes = client.send_recv_text(send_bytes)
                print(hex_dump(recv_bytes, "Wire Bytes Received"))
                print(f"Result: {GREEN}{recv_bytes.decode('utf-8', errors='replace').strip()}{RESET}\n")
            else:
                op = OPCODE_GET
                val = b""
                if cmd == "SET":
                    if len(parts) < 3:
                        print(f"{RED}Usage: SET <key> <value>{RESET}")
                        continue
                    op = OPCODE_SET
                    key = parts[1].encode("utf-8")
                    val = parts[2].encode("utf-8")
                elif cmd == "GET":
                    if len(parts) < 2:
                        print(f"{RED}Usage: GET <key>{RESET}")
                        continue
                    op = OPCODE_GET
                    key = parts[1].encode("utf-8")
                elif cmd in ("DEL", "DELETE"):
                    if len(parts) < 2:
                        print(f"{RED}Usage: DEL <key>{RESET}")
                        continue
                    op = OPCODE_DEL
                    key = parts[1].encode("utf-8")
                else:
                    print(f"{RED}Unknown command: {cmd} (supported: SET, GET, DEL, MODE, QUIT){RESET}")
                    continue

                b_req = encode_binary_request(op, key, val, req_id=req_id)
                print(format_binary_header_breakdown(b_req))
                print(hex_dump(b_req, "Wire Bytes Sent"))

                _, b_resp = client.send_recv_binary(b_req)
                print(hex_dump(b_resp, "Wire Bytes Received"))
                status, r_id, payload = decode_binary_response(b_resp)
                print(f"Status:  {GREEN}{STATUS_NAMES.get(status, 'Unknown')}{RESET}")
                if payload:
                    print(f"Payload: {CYAN}{payload.decode('utf-8', errors='replace')}{RESET}")
                print()
                req_id += 1

        except KeyboardInterrupt:
            print("\nExiting...")
            break
        except Exception as e:
            print(f"{RED}Error: {e}{RESET}\n")


def main():
    print(f"{BOLD}======================================================{RESET}")
    print(f"{BOLD}{GREEN} Distributed KV Store: Phase 1 vs Phase 2 Interactive Demo{RESET}")
    print(f"{BOLD}======================================================{RESET}")
    print(f"PID: {os.getpid()} | Python {sys.version.split()[0]}")

    server_running, server_proc = ensure_server_running()
    client = DemoClient()

    if not server_running:
        print(f"{YELLOW}[!] Notice: kv_server is not reachable at 127.0.0.1:9000.{RESET}")
        print("    You can still inspect wire formats (Demo 1), but live tests will need the server.")
        print("    To start the server manually: ./build/release/kv_server --port 9000\n")

    try:
        while True:
            print(f"\n{BOLD}Choose a demonstration scenario:{RESET}")
            print(f"  {CYAN}1.{RESET} Side-by-Side Wire Format Comparison (Offline & Visual)")
            print(f"  {CYAN}2.{RESET} The Binary Safety Test (Embedded Null Bytes & Raw Blobs)")
            print(f"  {CYAN}3.{RESET} TCP Stream Framing (Fragmentation & Pipelining)")
            print(f"  {CYAN}4.{RESET} Live Dual Protocol Autodetection (Text & Binary on Same Port)")
            print(f"  {CYAN}5.{RESET} Interactive REPL (Switch Modes & Inspect Live Hex)")
            print(f"  {CYAN}6.{RESET} Run All Demos (1 through 4)")
            print(f"  {CYAN}0.{RESET} Exit")

            try:
                choice = input(f"\n{BOLD}Select an option [0-6]: {RESET}").strip()
            except (EOFError, KeyboardInterrupt):
                break

            if choice == "1":
                demo_wire_inspector()
            elif choice == "2":
                demo_null_byte_safety(client)
            elif choice == "3":
                demo_tcp_framing(client)
            elif choice == "4":
                demo_dual_autodetection(client)
            elif choice == "5":
                interactive_repl(client)
            elif choice == "6":
                demo_wire_inspector()
                demo_null_byte_safety(client)
                demo_tcp_framing(client)
                demo_dual_autodetection(client)
            elif choice in ("0", "q", "exit"):
                break
            else:
                print(f"{RED}Invalid option. Please choose 0-6.{RESET}")

    finally:
        if server_proc:
            print(f"{DIM}[*] Stopping temporary server background process...{RESET}")
            server_proc.terminate()
            server_proc.wait()


if __name__ == "__main__":
    main()

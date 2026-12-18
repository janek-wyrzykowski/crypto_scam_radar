import os
import queue
import socket
import threading
import time

from dotenv import load_dotenv
import websocket

load_dotenv()

NIFI_SERVER_IP = os.getenv("NIFI_SERVER_IP")
port_str = os.getenv("NIFI_SERVER_PORT")
NIFI_SERVER_PORT = int(port_str) if port_str else 9999
CERTSTREAM_URL = os.getenv("CERTSTREAM_URL", "ws://localhost:8080/domains-only")

# Larger batches = fewer FlowFiles and high throughput without lagging CertStream
BATCH_SIZE = 500
FLUSH_INTERVAL = 1.0
MAX_QUEUE_SIZE = 50000

if not NIFI_SERVER_IP:
    raise ValueError("[-] NIFI_SERVER_IP is not set in your .env file!")

event_queue: queue.Queue[str] = queue.Queue(maxsize=MAX_QUEUE_SIZE)
socket_lock = threading.Lock()
nifi_socket: socket.socket | None = None
dropped_local = 0


def connect_nifi() -> socket.socket:
    while True:
        try:
            print(f"[*] Connecting to NiFi at {NIFI_SERVER_IP}:{NIFI_SERVER_PORT}...")
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(15.0)
            sock.connect((NIFI_SERVER_IP, NIFI_SERVER_PORT))
            print("[+] Connected to NiFi!")
            return sock
        except Exception as e:
            print(f"[-] NiFi connection failed ({e}), retrying in 5s...")
            time.sleep(5)


def flush_batch(batch: list[str]) -> None:
    global nifi_socket
    if not batch:
        return

    payload = "".join(batch).encode("utf-8")

    with socket_lock:
        while True:
            try:
                if nifi_socket is None:
                    nifi_socket = connect_nifi()
                nifi_socket.sendall(payload)
                return
            except Exception as e:
                print(f"[-] Error sending batch to NiFi ({e}), reconnecting...")
                try:
                    if nifi_socket is not None:
                        nifi_socket.close()
                except Exception:
                    pass
                nifi_socket = None
                time.sleep(1)


def batch_worker() -> None:
    batch: list[str] = []
    last_flush = time.monotonic()

    while True:
        timeout = max(0.05, FLUSH_INTERVAL - (time.monotonic() - last_flush))
        try:
            item = event_queue.get(timeout=timeout)
            batch.append(item)
            # Drain additional queued messages quickly up to BATCH_SIZE
            while len(batch) < BATCH_SIZE:
                try:
                    batch.append(event_queue.get_nowait())
                except queue.Empty:
                    break
        except queue.Empty:
            pass

        now = time.monotonic()
        if len(batch) >= BATCH_SIZE or (batch and (now - last_flush) >= FLUSH_INTERVAL):
            flush_batch(batch)
            batch.clear()
            last_flush = now


def on_message(_ws, raw_message: str) -> None:
    """Fast-path zero-parse forwarding so Python keeps up with >15k certs/sec."""
    global dropped_local
    if '"dns_entries"' in raw_message or '"certificate_update"' in raw_message:
        line = raw_message if raw_message.endswith("\n") else raw_message + "\n"
        try:
            event_queue.put_nowait(line)
        except queue.Full:
            dropped_local += 1
            if dropped_local % 1000 == 1:
                print(
                    f"[-] Local queue full ({MAX_QUEUE_SIZE}); dropped {dropped_local} events"
                )


def on_error(_ws, error) -> None:
    print(f"[-] CertStream WebSocket error: {error}")


def on_close(_ws, close_status_code, close_msg) -> None:
    print(
        f"[-] CertStream WebSocket closed (code={close_status_code}, msg={close_msg}); reconnecting..."
    )


def on_open(_ws) -> None:
    print(f"[+] Connected to CertStream at {CERTSTREAM_URL}")


def run_forever() -> None:
    while True:
        ws = websocket.WebSocketApp(
            CERTSTREAM_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close,
        )
        ws.run_forever(ping_interval=20, ping_timeout=10)
        time.sleep(3)


if __name__ == "__main__":
    nifi_socket = connect_nifi()

    worker = threading.Thread(target=batch_worker, daemon=True)
    worker.start()

    print("[*] Starting zero-parse high-volume batched CertStream forwarder...")
    run_forever()

import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request


def wait_for_server(port: int, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/stock", timeout=1.0) as r:
                if r.status == 200:
                    return
        except Exception:
            time.sleep(0.05)
    raise RuntimeError("Server failed to start")


def main() -> None:
    port = 18923
    max_allowed = 5.0
    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = os.path.join(tmpdir, "test.db")
        proc = subprocess.Popen(
            [sys.executable, "fixtures/hardened_app.py", "--port", str(port), "--db", db_path],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            wait_for_server(port)
            t0 = time.monotonic()
            sock = socket.create_connection(("127.0.0.1", port), timeout=15.0)
            try:
                sock.sendall(b"POST /upload HTTP/1.1\r\n")
                for _ in range(12):
                    time.sleep(1.0)
                    try:
                        sock.sendall(b"X")
                    except OSError as exc:
                        elapsed = time.monotonic() - t0
                        print(f"Closed on send at {elapsed:.2f}s ({type(exc).__name__})")
                        sys.exit(0 if elapsed <= max_allowed else 1)
                    sock.settimeout(0.05)
                    try:
                        data = sock.recv(256)
                        if not data:
                            elapsed = time.monotonic() - t0
                            print(f"Closed (EOF) at {elapsed:.2f}s")
                            sys.exit(0 if elapsed <= max_allowed else 1)
                        if b"408" in data or b"HTTP/1.1" in data:
                            elapsed = time.monotonic() - t0
                            print(f"Server responded/closed at {elapsed:.2f}s: {data[:60]!r}")
                            sys.exit(0 if elapsed <= max_allowed else 1)
                    except socket.timeout:
                        pass
                    except OSError as exc:
                        elapsed = time.monotonic() - t0
                        print(f"Closed on recv at {elapsed:.2f}s ({type(exc).__name__})")
                        sys.exit(0 if elapsed <= max_allowed else 1)
                    finally:
                        sock.settimeout(15.0)
                elapsed = time.monotonic() - t0
                print(f"Still open after {elapsed:.2f}s (exceeded {max_allowed:.1f}s limit)")
                sys.exit(1)
            finally:
                sock.close()
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()


if __name__ == "__main__":
    main()

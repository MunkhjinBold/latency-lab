#!/usr/bin/env python3
"""
Latency Lab - CLIENT

Live mode (default): sends 20 probes/second over UDP AND over TCP at the same
time, and serves a live web dashboard at http://localhost:8080 :
    python client.py                       (server on this same computer)
    python client.py --host 192.168.0.12   (server on another computer)

Throughput mode: pushes a block of data over TCP and measures the speed
(also available as a button on the dashboard):
    python client.py --throughput 50       (50 MB)

Terminal-only mode (no web page):
    python client.py --no-web

What gets measured, per protocol:
  RTT (round-trip time)  now - send time stored inside the probe. Both times
                         come from THIS machine's clock, so no clock sync needed.
  Jitter                 average change in RTT between consecutive probes.
  Loss                   a UDP probe that hasn't come back after 1 s is lost.
                         TCP never loses data; it retransmits and arrives LATE.
  Out of order           a reply whose seq number is lower than one already seen.

Uses only the Python standard library: nothing to pip install.
"""
import argparse
import csv
import json
import os
import socket
import struct
import threading
import time
import webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

PROBE = struct.Struct("!Id")  # seq (uint32), send time (double) = 12 bytes
WINDOW = 5.0                  # seconds of history used for "current" averages
LOSS_TIMEOUT = 1.0            # UDP probe counts as lost after this many seconds
HERE = os.path.dirname(os.path.abspath(__file__))


def recv_exact(sock, n):
    """TCP is a byte STREAM, not messages: one recv() may return half a probe
    or one and a half probes. So keep reading until we have exactly n bytes."""
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("server closed the connection")
        buf += chunk
    return buf


# ----------------------------------------------------------------------------- stats
class ProbeStats:
    """Thread-safe record of one protocol's probe results."""

    def __init__(self, name, t0):
        self.name = name
        self.t0 = t0
        self.lock = threading.Lock()
        self.pending = {}   # seq -> send time
        self.records = []   # (sent_time_rel, seq, rtt_ms or None if lost)
        self.events = []    # append-only log streamed to the web page:
                            #   ["s", seq, send_time]  /  ["r", seq, rtt_ms or None]
        self.sent = self.received = self.lost = self.out_of_order = self.late = 0
        self.highest_seq = -1
        self.handshake_ms = None
        self.error = None

    def on_send(self, seq, t):
        with self.lock:
            self.pending[seq] = t
            self.events.append(["s", seq, round(t - self.t0, 4)])
            self.sent += 1

    def on_reply(self, seq, sent_at):
        now = time.perf_counter()
        with self.lock:
            if seq not in self.pending:
                self.late += 1  # came back after we'd already declared it lost
                return
            del self.pending[seq]
            self.received += 1
            if seq < self.highest_seq:
                self.out_of_order += 1
            else:
                self.highest_seq = seq
            rtt = (now - sent_at) * 1000
            self.records.append((sent_at - self.t0, seq, rtt))
            self.events.append(["r", seq, round(rtt, 3)])

    def expire(self, timeout):
        now = time.perf_counter()
        with self.lock:
            for seq, t in list(self.pending.items()):
                if now - t > timeout:
                    del self.pending[seq]
                    self.lost += 1
                    self.records.append((t - self.t0, seq, None))
                    self.events.append(["r", seq, None])

    def recent(self, span):
        """Records sent in the last `span` seconds, sorted by seq."""
        cutoff = time.perf_counter() - self.t0 - span
        out = []
        with self.lock:
            for rec in reversed(self.records):
                if rec[0] < cutoff - LOSS_TIMEOUT - 1:  # records are roughly time-ordered
                    break
                if rec[0] >= cutoff:
                    out.append(rec)
        out.sort(key=lambda r: r[1])
        return out

    def metrics(self, span=WINDOW):
        recs = self.recent(span)
        rtts = [r[2] for r in recs if r[2] is not None]
        lost = sum(1 for r in recs if r[2] is None)
        m = {"n": len(recs), "avg": None, "max": None, "jitter": None,
             "loss": (100.0 * lost / len(recs)) if recs else None}
        if rtts:
            m["avg"] = sum(rtts) / len(rtts)
            m["max"] = max(rtts)
            diffs = [abs(b - a) for a, b in zip(rtts, rtts[1:])]
            m["jitter"] = sum(diffs) / len(diffs) if diffs else 0.0
        return m


# ----------------------------------------------------------------------------- probers
def udp_prober(host, port, rate, stats, stop):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(0.2)
    stats.handshake_ms = 0.0  # UDP has no connection setup at all

    def receiver():
        while not stop.is_set():
            try:
                data, _ = sock.recvfrom(64)
            except socket.timeout:
                continue
            except OSError:
                # e.g. Windows reports "connection reset" if the server isn't running
                time.sleep(0.1)
                continue
            if len(data) == PROBE.size:
                stats.on_reply(*PROBE.unpack(data))

    threading.Thread(target=receiver, daemon=True).start()

    seq, interval, next_t = 0, 1.0 / rate, time.perf_counter()
    while not stop.is_set():
        t = time.perf_counter()
        stats.on_send(seq, t)  # record BEFORE sending: the reply can be very fast
        try:
            sock.sendto(PROBE.pack(seq, t), (host, port))
        except OSError as e:
            stats.error = f"UDP send failed: {e}"
        seq += 1
        stats.expire(LOSS_TIMEOUT)
        next_t += interval
        time.sleep(max(0.0, next_t - time.perf_counter()))


def tcp_prober(host, port, rate, stats, stop):
    try:
        t = time.perf_counter()
        sock = socket.create_connection((host, port), timeout=5)  # 3-way handshake happens here
        stats.handshake_ms = (time.perf_counter() - t) * 1000
        sock.settimeout(None)
        # Disable Nagle so our tiny probes are sent immediately, not batched.
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.sendall(b"E")  # echo mode
    except OSError as e:
        stats.error = f"TCP connect failed: {e}"
        return

    def receiver():
        try:
            while not stop.is_set():
                stats.on_reply(*PROBE.unpack(recv_exact(sock, PROBE.size)))
        except (OSError, ConnectionError) as e:
            if not stop.is_set():
                stats.error = f"TCP: {e}"

    threading.Thread(target=receiver, daemon=True).start()

    seq, interval, next_t = 0, 1.0 / rate, time.perf_counter()
    while not stop.is_set() and stats.error is None:
        t = time.perf_counter()
        stats.on_send(seq, t)
        try:
            sock.sendall(PROBE.pack(seq, t))
        except OSError as e:
            stats.error = f"TCP send failed: {e}"
            break
        seq += 1
        # No expire() here: TCP never loses data, it just delivers it late.
        next_t += interval
        time.sleep(max(0.0, next_t - time.perf_counter()))
    sock.close()


def throughput_test(host, port, megabytes, verbose=True):
    total = int(megabytes * 1_000_000)
    t = time.perf_counter()
    sock = socket.create_connection((host, port), timeout=10)  # 3-way handshake
    handshake = (time.perf_counter() - t) * 1000
    sock.settimeout(60)
    if verbose:
        print(f"TCP handshake (SYN, SYN-ACK, ACK): {handshake:.2f} ms")
        print(f"Sending {megabytes} MB over TCP...")
    sock.sendall(b"S" + struct.pack("!Q", total))
    chunk = memoryview(bytes(1 << 16))
    sent, start = 0, time.perf_counter()
    while sent < total:
        n = min(len(chunk), total - sent)
        sock.sendall(chunk[:n])
        sent += n
    got, _server_elapsed = struct.unpack("!Qd", recv_exact(sock, 16))
    elapsed = time.perf_counter() - start
    sock.close()
    mbps = got * 8 / elapsed / 1e6
    if verbose:
        print(f"Server confirmed {got / 1e6:.1f} MB received intact in {elapsed:.2f} s")
        print(f"Throughput: {mbps:.1f} Mbit/s")
    return {"megabytes": round(got / 1e6, 2), "seconds": round(elapsed, 3),
            "mbps": round(mbps, 1), "handshake_ms": round(handshake, 2)}


def sim_control(host, port, req):
    """Change (or just read) the server's simulated network, over TCP."""
    with socket.create_connection((host, port), timeout=5) as sock:
        sock.sendall(b"C" + (json.dumps(req) + "\n").encode())
        buf = b""
        while not buf.endswith(b"\n"):
            chunk = sock.recv(1024)
            if not chunk:
                break
            buf += chunk
    return json.loads(buf or b"{}")


# ----------------------------------------------------------------------------- verdict
def verdict_checks(m):
    """Plain-English verdict based on UDP numbers (what real-time apps experience)."""
    if not m["n"] or m["avg"] is None:
        return None
    rtt, jit, loss = m["avg"], m["jitter"], m["loss"]
    return [
        {"name": "Competitive gaming", "ok": rtt <= 50 and jit <= 10 and loss <= 1,
         "need": "RTT ≤ 50 ms, jitter ≤ 10 ms, loss ≤ 1%"},
        {"name": "Video calls", "ok": rtt <= 150 and jit <= 30 and loss <= 3,
         "need": "RTT ≤ 150 ms, jitter ≤ 30 ms, loss ≤ 3%"},
        {"name": "Streaming / browsing", "ok": rtt <= 300 and loss <= 10,
         "need": "RTT ≤ 300 ms, loss ≤ 10%"},
    ]


def fmt(v, unit="", nd=1):
    return "-" if v is None else f"{v:.{nd}f}{unit}"


def snapshot(s):
    with s.lock:
        counts = {"sent": s.sent, "received": s.received, "lost": s.lost,
                  "out_of_order": s.out_of_order, "handshake_ms": s.handshake_ms,
                  "error": s.error}
    counts["window"] = s.metrics()
    return counts


# ----------------------------------------------------------------------------- web
def make_handler(udp, tcp, args):
    page = os.path.join(HERE, "web", "index.html")

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *a):  # keep the terminal quiet
            pass

        def send_json(self, obj, code=200):
            body = json.dumps(obj).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def read_json(self):
            n = int(self.headers.get("Content-Length") or 0)
            try:
                return json.loads(self.rfile.read(n) or b"{}")
            except ValueError:
                return {}

        def do_GET(self):
            url = urlparse(self.path)
            if url.path in ("/", "/index.html"):
                try:
                    with open(page, "rb") as f:
                        body = f.read()
                except OSError:
                    self.send_error(404, "web/index.html not found next to client.py")
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif url.path == "/api/events":
                # The page asks "what happened since event #N?" ~10 times a second.
                q = parse_qs(url.query)
                out = {"now": round(time.perf_counter() - udp.t0, 4),
                       "target": f"{args.host}:{args.port}", "window_s": WINDOW}
                for key, s in (("udp", udp), ("tcp", tcp)):
                    since = int(q.get(key[0], ["0"])[0])
                    with s.lock:
                        new = s.events[since:since + 4000]
                    out[key] = {"events": new, "next": since + len(new), **snapshot(s)}
                out["verdict"] = verdict_checks(out["udp"]["window"])
                self.send_json(out)
            else:
                self.send_error(404)

        def do_POST(self):
            path = urlparse(self.path).path
            try:
                if path == "/api/sim":
                    self.send_json(sim_control(args.host, args.port, self.read_json()))
                elif path == "/api/throughput":
                    mb = max(1.0, min(float(self.read_json().get("mb", 20)), 500.0))
                    self.send_json(throughput_test(args.host, args.port, mb, verbose=False))
                else:
                    self.send_error(404)
            except (OSError, ValueError) as e:
                self.send_json({"error": str(e)}, 502)

    return Handler


# ----------------------------------------------------------------------------- output
def save_csv(udp, tcp):
    name = f"results_{datetime.now():%Y%m%d_%H%M%S}.csv"
    with open(name, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["protocol", "seq", "sent_time_s", "rtt_ms", "lost"])
        for s in (udp, tcp):
            with s.lock:
                recs = sorted(s.records, key=lambda r: r[1])
            for t, seq, rtt in recs:
                w.writerow([s.name, seq, f"{t:.4f}",
                            "" if rtt is None else f"{rtt:.3f}", int(rtt is None)])
    return name


def print_summary(udp, tcp):
    print("\n" + "=" * 40 + "\nFINAL SUMMARY")
    for s in (udp, tcp):
        with s.lock:
            rtts = [r[2] for r in s.records if r[2] is not None]
        avg = sum(rtts) / len(rtts) if rtts else None
        loss = 100 * s.lost / max(1, s.received + s.lost)
        print(f"{s.name}: sent={s.sent} received={s.received} lost={s.lost} ({loss:.1f}%) "
              f"out-of-order={s.out_of_order} avg RTT={fmt(avg, ' ms', 2)} "
              f"max RTT={fmt(max(rtts) if rtts else None, ' ms', 2)}")


def main():
    ap = argparse.ArgumentParser(description="Latency Lab client: TCP vs UDP network tester")
    ap.add_argument("--host", default="127.0.0.1", help="server IP address")
    ap.add_argument("--port", type=int, default=9999)
    ap.add_argument("--rate", type=float, default=20, help="probes per second per protocol")
    ap.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = until Ctrl+C)")
    ap.add_argument("--web-port", type=int, default=8080, help="port for the web dashboard")
    ap.add_argument("--no-web", action="store_true", help="print to the terminal instead")
    ap.add_argument("--no-browser", action="store_true", help="don't open the browser automatically")
    ap.add_argument("--throughput", type=float, metavar="MB", help="run a TCP throughput test instead")
    args = ap.parse_args()

    if args.throughput:
        throughput_test(args.host, args.port, args.throughput)
        return

    t0 = time.perf_counter()
    udp, tcp, stop = ProbeStats("UDP", t0), ProbeStats("TCP", t0), threading.Event()
    for fn, st in ((udp_prober, udp), (tcp_prober, tcp)):
        threading.Thread(target=fn, args=(args.host, args.port, args.rate, st, stop),
                         daemon=True).start()
    print(f"Probing {args.host}:{args.port} over UDP and TCP at {args.rate:g}/s each...")

    web = None
    if not args.no_web:
        try:
            web = ThreadingHTTPServer(("127.0.0.1", args.web_port), make_handler(udp, tcp, args))
        except OSError as e:
            print(f"Could not start the dashboard on port {args.web_port} ({e}). "
                  f"Try --web-port 8081")
            stop.set()
            return
        threading.Thread(target=web.serve_forever, daemon=True).start()
        url = f"http://localhost:{args.web_port}"
        print(f"Dashboard: {url}   (Ctrl+C here to stop)")
        if not args.no_browser:
            webbrowser.open(url)

    try:
        end = t0 + args.duration if args.duration else float("inf")
        while time.perf_counter() < end:
            time.sleep(1)
            if args.no_web:
                mu, mt = udp.metrics(), tcp.metrics()
                print(f"UDP rtt={fmt(mu['avg'], 'ms'):>9} jit={fmt(mu['jitter'], 'ms'):>8} "
                      f"loss={fmt(mu['loss'], '%'):>6} | TCP rtt={fmt(mt['avg'], 'ms'):>9} "
                      f"jit={fmt(mt['jitter'], 'ms'):>8} loss={fmt(mt['loss'], '%'):>6}"
                      + (f"  ! {udp.error or tcp.error}" if (udp.error or tcp.error) else ""))
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        if web:
            web.shutdown()
        time.sleep(0.3)
        print_summary(udp, tcp)
        print(f"Raw data saved to {save_csv(udp, tcp)}")


if __name__ == "__main__":
    main()

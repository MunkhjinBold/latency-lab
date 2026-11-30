#!/usr/bin/env python3
"""
Latency Lab - SERVER

Listens on ONE port number for TWO protocols (TCP and UDP ports are separate,
so both can use 9999 at the same time):

  UDP :9999  -> echoes every probe packet straight back
                (client uses this to measure latency, jitter, packet loss)

  TCP :9999  -> first byte from the client picks the mode:
                b"E"  echo mode: echoes fixed-size probe messages back
                b"S"  sink mode: swallows N bytes, reports how long it took
                      (client uses this to measure throughput)
                b"C"  control mode: one JSON line like {"loss": 4} changes
                      the simulated network (used by the web dashboard)

Network simulation (so you can demo a "bad network" on any machine):
  --loss   % of packets to "lose"
  --delay  extra one-way delay in ms
  --jitter extra random delay 0..N ms

  UDP: a "lost" packet is simply never sent back. That is real UDP behaviour:
       nobody notices, nobody resends.
  TCP: we cannot drop real TCP segments from inside a Python program (the OS
       kernel owns TCP). So we EMULATE what the kernel would do: the "lost"
       message is held back for one retransmission timeout (RTO = 200 ms,
       Linux's minimum) and every later message has to wait behind it,
       because TCP must deliver bytes in order (head-of-line blocking).
       For REAL loss on both protocols use `tc netem` (Linux) or
       `clumsy` (Windows) instead of these flags.

You can change the settings live while it runs. Type in this window:
  loss 20     delay 30     jitter 10     status     help
"""
import argparse
import asyncio
import json
import random
import socket
import struct
import threading
import time

PROBE = struct.Struct("!Id")   # 12 bytes: seq number (uint32), client send time (double)
RTO = 0.200                    # seconds; Linux minimum TCP retransmission timeout


class Settings:
    """Simulation settings. Shared with the console thread, so they can change live."""

    def __init__(self, loss_pct, delay_ms, jitter_ms):
        self.loss = loss_pct / 100.0
        self.delay = delay_ms / 1000.0
        self.jitter = jitter_ms / 1000.0

    def one_way_delay(self):
        return self.delay + random.uniform(0, self.jitter)

    def as_dict(self):
        return {"loss": round(self.loss * 100, 2), "delay": round(self.delay * 1000, 1),
                "jitter": round(self.jitter * 1000, 1)}

    def update(self, req):
        clamp = lambda v, hi: max(0.0, min(float(v), hi))
        if "loss" in req:
            self.loss = clamp(req["loss"], 100) / 100
        if "delay" in req:
            self.delay = clamp(req["delay"], 5000) / 1000
        if "jitter" in req:
            self.jitter = clamp(req["jitter"], 5000) / 1000

    def __str__(self):
        return (f"loss={self.loss * 100:.0f}%  delay={self.delay * 1000:.0f}ms  "
                f"jitter=0..{self.jitter * 1000:.0f}ms")


class Counters:
    udp_in = udp_dropped = 0
    tcp_conns = tcp_echoed = tcp_held = 0
    sink_bytes = 0


# ----------------------------------------------------------------------------- UDP
class UDPEcho(asyncio.DatagramProtocol):
    def __init__(self, settings):
        self.s = settings
        self.transport = None

    def connection_made(self, transport):
        self.transport = transport

    def datagram_received(self, data, addr):
        Counters.udp_in += 1
        if random.random() < self.s.loss:
            Counters.udp_dropped += 1
            return  # packet "lost": UDP has no ACKs, so no one will ever resend it
        # Each datagram is independent, so each gets its own random delay.
        # With enough jitter a later packet can overtake an earlier one:
        # UDP does NOT guarantee order.
        asyncio.get_running_loop().call_later(
            self.s.one_way_delay(), self.transport.sendto, data, addr)


# ----------------------------------------------------------------------------- TCP
async def handle_tcp(reader, writer, settings):
    sock = writer.get_extra_info("socket")
    # Disable Nagle's algorithm: otherwise the OS may batch our tiny 12-byte
    # replies together and add artificial delay to the latency measurement.
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    peer = writer.get_extra_info("peername")
    Counters.tcp_conns += 1
    try:
        mode = await reader.readexactly(1)
        if mode == b"E":
            print(f"[tcp] {peer[0]} connected (echo / latency mode)")
            await tcp_echo(reader, writer, settings)
        elif mode == b"S":
            print(f"[tcp] {peer[0]} connected (throughput mode)")
            await tcp_sink(reader, writer)
        elif mode == b"C":
            await tcp_control(reader, writer, settings)
    except (asyncio.IncompleteReadError, ConnectionError):
        pass
    finally:
        Counters.tcp_conns -= 1
        writer.close()


async def tcp_echo(reader, writer, settings):
    loop = asyncio.get_running_loop()
    last_send = 0.0

    def safe_write(data):
        if not writer.is_closing():
            writer.write(data)

    while True:
        data = await reader.readexactly(PROBE.size)
        send_at = loop.time() + settings.one_way_delay()
        if random.random() < settings.loss:
            # Emulated loss: the segment is retransmitted after one RTO.
            send_at += RTO
            Counters.tcp_held += 1
        # TCP is an ordered byte stream: this message can never be delivered
        # before the previous one. If the previous one is stuck waiting for a
        # retransmission, this one waits too (head-of-line blocking).
        # (+1 microsecond keeps send times strictly increasing; asyncio does not
        # promise to run two timers scheduled for the exact same time in order)
        send_at = max(send_at, last_send + 1e-6)
        last_send = send_at
        loop.call_at(send_at, safe_write, data)
        Counters.tcp_echoed += 1


async def tcp_control(reader, writer, settings):
    """One JSON line in, current settings out. TCP is right for this: a lost
    'set loss to 10%' command must not silently disappear."""
    line = await reader.readline()
    try:
        req = json.loads(line or b"{}")
        if req:
            settings.update(req)
            print(f"[sim] {settings}   (changed from web dashboard)")
    except (ValueError, TypeError):
        pass
    writer.write((json.dumps(settings.as_dict()) + "\n").encode())
    await writer.drain()


async def tcp_sink(reader, writer):
    (total,) = struct.unpack("!Q", await reader.readexactly(8))
    got = 0
    start = time.perf_counter()
    while got < total:
        chunk = await reader.read(min(1 << 16, total - got))
        if not chunk:
            break
        got += len(chunk)
    elapsed = time.perf_counter() - start
    Counters.sink_bytes += got
    writer.write(struct.pack("!Qd", got, elapsed))
    await writer.drain()
    print(f"[tcp] received {got / 1e6:.1f} MB in {elapsed:.2f}s "
          f"= {got * 8 / elapsed / 1e6:.1f} Mbit/s")


# ----------------------------------------------------------------------------- console
def console(settings):
    """Lets you change the simulated network while the demo is running."""
    while True:
        try:
            line = input().strip().split()
        except (EOFError, KeyboardInterrupt):
            return  # no interactive terminal (e.g. running in background)
        if not line:
            continue
        cmd, val = line[0].lower(), (float(line[1]) if len(line) > 1 else None)
        if cmd == "loss" and val is not None:
            settings.loss = val / 100
        elif cmd == "delay" and val is not None:
            settings.delay = val / 1000
        elif cmd == "jitter" and val is not None:
            settings.jitter = val / 1000
        elif cmd in ("status", "s"):
            pass
        else:
            print("commands: loss <percent> | delay <ms> | jitter <ms> | status")
            continue
        print(f"[sim] {settings}")


def local_ips():
    ips = set()
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))  # no packet is sent; just picks the outgoing interface
        ips.add(s.getsockname()[0])
        s.close()
    except OSError:
        pass
    return sorted(ips) or ["127.0.0.1"]


async def main():
    ap = argparse.ArgumentParser(description="Latency Lab server (UDP + TCP)")
    ap.add_argument("--host", default="0.0.0.0", help="interface to listen on (default: all)")
    ap.add_argument("--port", type=int, default=9999)
    ap.add_argument("--loss", type=float, default=0, help="simulated packet loss in %%")
    ap.add_argument("--delay", type=float, default=0, help="simulated extra delay in ms")
    ap.add_argument("--jitter", type=float, default=0, help="simulated random extra delay 0..N ms")
    args = ap.parse_args()
    settings = Settings(args.loss, args.delay, args.jitter)

    loop = asyncio.get_running_loop()
    await loop.create_datagram_endpoint(lambda: UDPEcho(settings),
                                        local_addr=(args.host, args.port))
    server = await asyncio.start_server(lambda r, w: handle_tcp(r, w, settings),
                                        args.host, args.port)

    print("=" * 60)
    print(f" Latency Lab server  |  UDP + TCP on port {args.port}")
    print(f" Clients connect to: {', '.join(local_ips())}")
    print(f" Simulation: {settings}")
    print(" Type 'help' for live commands. Ctrl+C to quit.")
    print("=" * 60)

    threading.Thread(target=console, args=(settings,), daemon=True).start()

    async with server:
        while True:
            await asyncio.sleep(10)
            print(f"[stats] UDP in={Counters.udp_in} dropped={Counters.udp_dropped} | "
                  f"TCP clients={Counters.tcp_conns} echoed={Counters.tcp_echoed} "
                  f"held-for-retransmit={Counters.tcp_held}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nbye")

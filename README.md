# Latency Lab: TCP vs UDP Network Tester

**Is your network good enough for gaming, video calls or streaming?** Latency Lab measures latency, jitter, packet loss and throughput using raw TCP and UDP sockets, and shows the two protocols side by side in a live web dashboard. You can *see* why games and calls use UDP while downloads use TCP.

![packet race](race.gif)


## Quick start (about 1 minute)
Requires **Python 3.8+**. No packages to install.

1. Download or clone this repository. Keep `server.py`, `client.py` and the `web/` folder together.
2. Open **two terminals** in the project folder.
3. Terminal 1: `python server.py`
4. Terminal 2: `python client.py`. The dashboard opens in your browser at **http://localhost:8080**.
5. On one computer the network is nearly perfect, so click **"Light loss 4%"** in the *Simulate a network* panel to see the UDP vs TCP difference.

Command name: Windows may need `py` instead of `python`; macOS/Linux may need `python3`. If Windows asks about the firewall, click Allow. If port 8080 is busy: `python client.py --web-port 8081`.

## The problem it solves
Speed tests only report bandwidth ("500 Mbps!"), but real-time apps break because of **latency, jitter and packet loss**, not bandwidth. Latency Lab measures those directly and gives a plain-English verdict, e.g. *"OK for streaming, not OK for video calls."*

## Run it
Python 3.8+ only. **Nothing to install**: it uses only the standard library.

```bash
# Terminal 1: the server
python server.py

# Terminal 2: the client (opens the dashboard at http://localhost:8080)
python client.py                        # server on the same computer
python client.py --host 192.168.0.12    # server on another computer (use the IP the server prints)
```
On Windows, use `py` instead of `python` if `python` isn't found.

In the dashboard you can:
- watch the **packet race**: every real probe as an animated dot
- see live **charts** of round-trip time, packet loss and jitter for both protocols
- read the **verdict** for gaming, video calls and streaming
- **simulate a bad network** (loss, delay, jitter) with one click
- run a **TCP throughput test**

Stop with **Ctrl+C** in the client terminal. A summary is printed and every measurement is saved to `results_<time>.csv`.

Other options: `python client.py --no-web` (terminal output only), `python client.py --throughput 50` (50 MB speed test in the terminal), `--web-port 8081` if 8080 is taken.

## How it uses TCP and UDP

| | UDP (port 9999) | TCP (port 9999) |
|---|---|---|
| What it carries | Probe packets, 20/s | Probe messages 20/s, bulk throughput test, simulator control commands |
| Setup | None: just send | 3-way handshake (timed and shown) |
| Lost packet | Gone forever, counted as **loss** | **Retransmitted**: no loss, but a **latency spike** |
| Ordering | Can arrive out of order (counted) | Always in order, so later data waits behind a lost packet (**head-of-line blocking**) |
| Message boundaries | Each `recvfrom()` = one whole packet | Byte stream: `recv_exact()` reassembles the 12-byte messages |

Each probe is 12 bytes: a sequence number (detects loss and reordering) and the client's send time (RTT = now − send time, measured with one clock, so no clock sync is needed).

```
 browser ◀── HTTP (localhost:8080) ──┐
                                     │
 client.py                           │                server.py
 ┌───────────────────────┐   UDP probes   ──▶   ┌────────────────────────┐
 │ UDP prober  (thread)  │   ◀──  echoes        │ UDP echo               │
 │ TCP prober  (thread)  │   TCP probes   ──▶   │ TCP 'E' echo           │
 │ throughput test       │   TCP bulk     ──▶   │ TCP 'S' sink           │
 │ simulator control     │   TCP command  ──▶   │ TCP 'C' control        │
 │ web dashboard server  │                      │ loss/delay simulator   │
 └───────────────────────┘                      └────────────────────────┘
```
TCP and UDP ports are separate, so both protocols share port number 9999. The first byte of each TCP connection picks its mode.

### Simulating a bad network
Use the buttons in the dashboard, start the server with `python server.py --loss 4 --delay 20 --jitter 15`, or type `loss 4` into the running server.

UDP loss is real: the server really drops the packet. TCP retransmission can't be triggered from inside a user program, because the operating system's kernel owns TCP. So the server **emulates** it: a "lost" TCP message is held for one retransmission timeout (200 ms, Linux's minimum RTO), and everything behind it waits, just as real TCP would. For real loss on both protocols, use `tc netem` (Linux) or [clumsy](https://jagt.github.io/clumsy/) (Windows) on a real network.

The packet race is shown in slow motion, because real trips take milliseconds. What happens to each dot (lost, stalled, colour = RTT) comes from the real measurements.

![dashboard](screenshot.png)

## Results
| Network | UDP avg RTT | UDP loss | TCP avg RTT | TCP worst RTT | TCP loss | Verdict |
|---|---|---|---|---|---|---|
| Localhost (127.0.0.1), simulated 4% loss, 20 ms delay, 0–15 ms jitter | 32.52 ms | 4.0% | 47.28 ms | 247.32 ms | 0% | Meets streaming/browsing target; misses gaming and video-call loss targets |


## Key observations
- With loss, **UDP shows loss but stable latency**, while **TCP shows 0% loss but latency spikes**. That's the core trade-off: reliability vs. timeliness.
- One lost TCP segment delays every message behind it (head-of-line blocking). This is why real-time apps (games, Zoom, Discord voice) use UDP.
- With high jitter, UDP packets arrive **out of order**; TCP never does.
- TCP pays a handshake (≈1 round trip) before any data; UDP doesn't.

## Files
- `server.py`: UDP echo, TCP echo / sink / control, network simulator
- `client.py`: probes, statistics, throughput test, web dashboard server
- `web/index.html`: the dashboard (packet race, charts, controls)
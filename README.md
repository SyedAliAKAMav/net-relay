# NetRelay

**Real sockets. Real messages. No frameworks.**

A lightweight TCP messaging and network-diagnostics CLI. Open a few terminals, connect clients, switch rooms, exchange messages and measure round-trip latency. Simple on the surface, networking underneath.

## Why this exists

An AI-assisted portfolio implementation inspired by my university Computer Communication and Networks coursework. It demonstrates practical socket programming, protocol design and concurrency. This is a new implementation, not the original coursework source.

## Run it

Python 3.10+; no third-party dependencies. Open three terminals in the project directory.

Terminal 1:

```bash
python server.py
```

Terminal 2:

```bash
python client.py --name Alice
```

Terminal 3:

```bash
python client.py --name Bob
```

On Windows, use `py` instead of `python` if necessary. Type a message in either client and press Enter. Use the same `--port` argument on all processes if port 8765 is occupied.

| Command | Action |
| --- | --- |
| `/join dev` | Join or create a room |
| `/users` | List users in the current room |
| `/ping` | Measure application-level round-trip time in milliseconds |
| `/stats` | Inspect server counters and uptime |
| `/help` | Show commands |
| `/quit` | Disconnect |

## Under the hood

```
Client A ── TCP ──┐
                  ├── Threaded server ── Room registry / counters
Client B ── TCP ──┘
```

- `protocol.py`: bounded newline-delimited UTF-8 JSON framing. TCP is a byte stream; frame boundaries are handled separately from socket reads.
- `server.py`: concurrent connections, room routing, shared-state locking, duplicate-name checks, request limits and timeouts.
- `client.py`: interactive terminal input, background receive thread, ping timing using a monotonic clock, keepalive and control-character sanitisation.
- `tests/test_relay.py`: framing tests and actual loopback TCP integration tests.

Each connection gets a bounded worker slot. Room broadcast scans the active client registry in O(n) time. The room registry uses a dictionary keyed by case-insensitive usernames. A per-connection write lock prevents interleaved outbound frames. Network I/O is performed outside the shared registry lock.

## Test

```bash
python -m unittest discover -s tests -v
```

## Security and scope

Local demonstration only. Both server and client use `127.0.0.1`; the server cannot bind to a public interface through its CLI. There are no credentials, third-party services, external network requests, file transfers, persistent chat logs or payment functionality. Messages and counters are held in memory; restarting the server clears them. This is not a secure messenger: usernames are not authenticated and traffic is not encrypted. Other local processes can connect. Do not send secrets or expose the service via port forwarding or tunnels. A real deployment would require authenticated sessions, TLS, stricter abuse controls and a production concurrency model.

## What's next

TLS in a controlled lab, structured protocol versioning and asynchronous I/O benchmarks.

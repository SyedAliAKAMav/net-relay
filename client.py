"""Interactive terminal client for NetRelay."""
import argparse
import secrets
import socket
import threading
import time
from protocol import encode, receive, ProtocolError
from server import HOST, valid_name

HELP = '''COMMANDS
  /join ROOM    Switch room
  /users        See users in your room
  /ping         Measure application round-trip latency
  /stats        View server counters
  /help         Show commands
  /quit         Disconnect
  Anything else is a chat message.'''


def safe(value):
    # Untrusted terminal output must not contain escape/control sequences.
    return ''.join(c if c.isprintable() else '?' for c in str(value))


class Client:
    def __init__(self, sock):
        self.sock = sock
        self.lock = threading.Lock()
        self.ping_lock = threading.Lock()
        self.pending = {}
        self.closed = threading.Event()

    def send(self, msg):
        with self.lock:
            self.sock.sendall(encode(msg))

    def ping(self, quiet=False):
        nonce = secrets.token_hex(8)
        with self.ping_lock:
            now = time.monotonic_ns()
            self.pending = {k: v for k, v in self.pending.items() if now - v[0] < 60_000_000_000}
            self.pending[nonce] = (now, quiet)
        self.send({'type': 'ping', 'nonce': nonce})

    def keepalive(self):
        while not self.closed.wait(15):
            try:
                self.ping(quiet=True)
            except (OSError, ProtocolError):
                self.closed.set()
                break

    def listen(self, stream):
        try:
            while not self.closed.is_set():
                m = receive(stream)
                if m is None:
                    break
                kind = m.get('type')
                if kind == 'chat':
                    print(f"\n[{safe(m.get('room'))}] {safe(m.get('from'))}: {safe(m.get('text'))}", flush=True)
                elif kind == 'pong':
                    with self.ping_lock:
                        pending = self.pending.pop(m.get('nonce'), None)
                    if pending and not pending[1]:
                        print(f'\nRTT: {(time.monotonic_ns() - pending[0]) / 1_000_000:.2f} ms', flush=True)
                elif kind == 'joined':
                    print(f"\nRoom: #{safe(m.get('room'))}", flush=True)
                elif kind == 'users':
                    print(f"\nUsers in #{safe(m.get('room'))}: " + ', '.join(map(safe, m.get('users', []))), flush=True)
                elif kind == 'stats':
                    print('\nSERVER STATS', flush=True)
                    for k in ('online', 'rooms', 'connections', 'messages', 'uptime_seconds'):
                        print(f'  {k:18} {safe(m.get(k))}', flush=True)
                else:
                    print(f"\n{safe(kind).upper()}: {safe(m.get('message', ''))}", flush=True)
        except (OSError, ProtocolError, TypeError):
            pass
        finally:
            self.closed.set()
            print('\nDisconnected. Press Enter to exit.', flush=True)

    def command(self, line):
        if line == '/quit':
            self.send({'type': 'quit'})
            return False
        if line == '/help':
            print(HELP)
        elif line == '/ping':
            self.ping()
        elif line in ('/users', '/stats'):
            self.send({'type': line[1:]})
        elif line.startswith('/join '):
            room = line[6:].strip()
            if valid_name(room):
                self.send({'type': 'join', 'room': room})
            else:
                print('Invalid room name.')
        elif line.startswith('/'):
            print('Unknown command. Try /help.')
        elif line.strip():
            if len(line) > 500 or not line.isprintable():
                print('Enter 1–500 printable characters.')
            else:
                self.send({'type': 'chat', 'text': line})
        return True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--name', required=True)
    parser.add_argument('--port', type=int, default=8765)
    args = parser.parse_args()
    if not valid_name(args.name):
        parser.error('Name must be 1–20 letters, digits, underscores or hyphens')
    if not 1 <= args.port <= 65535:
        parser.error('Port must be 1–65535')
    try:
        with socket.create_connection((HOST, args.port), timeout=5) as sock:
            with sock.makefile('rb') as stream:
                client = Client(sock)
                client.send({'type': 'hello', 'name': args.name})
                hello = receive(stream)
                if not hello or hello.get('type') != 'welcome':
                    print('Connection rejected:', safe((hello or {}).get('message', 'No response')))
                    return
                sock.settimeout(None)
                print(f'NETRELAY / connected as {args.name} / #lobby\n{HELP}\nLocal demo — no encryption or authentication.')
                reader = threading.Thread(target=client.listen, args=(stream,), daemon=True)
                keeper = threading.Thread(target=client.keepalive, daemon=True)
                reader.start(); keeper.start()
                try:
                    while not client.closed.is_set():
                        line = input('> ')
                        if client.closed.is_set() or not client.command(line):
                            break
                except (KeyboardInterrupt, EOFError):
                    pass
                finally:
                    client.closed.set()
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    reader.join(timeout=2)
                    keeper.join(timeout=2)
    except (OSError, ProtocolError) as exc:
        parser.exit(1, f'Connection failed: {safe(exc)}\n')


if __name__ == '__main__':
    main()

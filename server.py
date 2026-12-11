"""A local-only, threaded TCP messaging server."""
import argparse
import re
import socket
import socketserver
import threading
import time
from protocol import encode, receive, ProtocolError

HOST = '127.0.0.1'
NAME = re.compile(r'[A-Za-z0-9_-]{1,20}\Z')
MAX_CLIENTS = 24
MAX_TEXT = 500


def valid_name(value):
    return isinstance(value, str) and NAME.fullmatch(value) is not None


class RelayServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 16

    def __init__(self, port=8765):
        self.lock = threading.RLock()
        self.slots = threading.BoundedSemaphore(MAX_CLIENTS)
        self.members = {}
        self.connections = 0
        self.messages = 0
        self.started = time.monotonic()
        super().__init__((HOST, port), RelayHandler)

    def process_request(self, request, client_address):
        if not self.slots.acquire(blocking=False):
            try:
                request.settimeout(1)
                request.sendall(encode({'type': 'error', 'message': 'Server full'}))
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self.slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self.slots.release()

    def broadcast(self, room, message):
        with self.lock:
            recipients = [h for h in self.members.values() if h.room == room]
        for handler in recipients:
            handler.send(message)

    def stats(self):
        with self.lock:
            return {'type': 'stats', 'online': len(self.members),
                    'rooms': len({h.room for h in self.members.values()}),
                    'connections': self.connections, 'messages': self.messages,
                    'uptime_seconds': int(time.monotonic() - self.started)}


class RelayHandler(socketserver.StreamRequestHandler):
    def setup(self):
        self.request.settimeout(30)
        super().setup()
        self.send_lock = threading.Lock()
        self.name = None
        self.room = 'lobby'
        self.timestamps = []

    def send(self, message):
        try:
            with self.send_lock:
                self.request.sendall(encode(message))
            return True
        except (OSError, ProtocolError):
            try:
                self.request.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            return False

    def error(self, message):
        self.send({'type': 'error', 'message': message})

    def handle(self):
        try:
            hello = receive(self.rfile)
            if hello is None:
                return
            name = hello.get('name')
            if hello.get('type') != 'hello' or not valid_name(name):
                self.error('First message must be hello with a valid name')
                return
            with self.server.lock:
                if name.lower() in self.server.members:
                    duplicate = True
                else:
                    duplicate = False
                    self.name = name
                    self.server.members[name.lower()] = self
                    self.server.connections += 1
            if duplicate:
                self.error('Name already in use')
                return
            if not self.send({'type': 'welcome', 'name': name, 'room': self.room}):
                return
            self.server.broadcast(self.room, {'type': 'notice', 'message': f'{name} joined {self.room}'})
            while True:
                msg = receive(self.rfile)
                if msg is None or msg.get('type') == 'quit':
                    break
                now = time.monotonic()
                self.timestamps = [t for t in self.timestamps if now - t < 1]
                if len(self.timestamps) >= 20:
                    self.error('Too many requests; disconnecting')
                    break
                self.timestamps.append(now)
                self.dispatch(msg)
        except ProtocolError:
            self.error('Malformed or oversized message; disconnecting')
        except (OSError, TimeoutError):
            pass
        finally:
            if self.name is not None:
                with self.server.lock:
                    self.server.members.pop(self.name.lower(), None)
                self.server.broadcast(self.room, {'type': 'notice', 'message': f'{self.name} left {self.room}'})

    def dispatch(self, msg):
        kind = msg.get('type')
        if kind == 'chat':
            text = msg.get('text')
            if not isinstance(text, str) or not text.strip() or len(text) > MAX_TEXT or not text.isprintable():
                self.error('Enter 1–500 printable characters')
                return
            with self.server.lock:
                self.server.messages += 1
                room = self.room
            self.server.broadcast(room, {'type': 'chat', 'from': self.name, 'room': room, 'text': text})
        elif kind == 'join':
            room = msg.get('room')
            if not valid_name(room):
                self.error('Room names: 1–20 letters, digits, underscores or hyphens')
                return
            room = room.lower()
            with self.server.lock:
                old = self.room
                self.room = room
            self.send({'type': 'joined', 'room': room})
            if old != room:
                self.server.broadcast(old, {'type': 'notice', 'message': f'{self.name} left {old}'})
                self.server.broadcast(room, {'type': 'notice', 'message': f'{self.name} joined {room}'})
        elif kind == 'users':
            with self.server.lock:
                users = sorted(h.name for h in self.server.members.values() if h.room == self.room)
            self.send({'type': 'users', 'room': self.room, 'users': users})
        elif kind == 'ping':
            nonce = msg.get('nonce')
            if not isinstance(nonce, str) or not re.fullmatch(r'[0-9a-f]{16}', nonce):
                self.error('Invalid ping identifier')
                return
            self.send({'type': 'pong', 'nonce': nonce})
        elif kind == 'stats':
            self.send(self.server.stats())
        else:
            self.error('Unknown command')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8765)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error('Port must be 1–65535')
    try:
        with RelayServer(args.port) as server:
            print(f'NETRELAY | TCP server listening on {HOST}:{args.port}', flush=True)
            print('Local demo only. Ctrl+C to stop.', flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                print('\nServer stopped.')
    except OSError as exc:
        parser.exit(1, f'Cannot start server: {exc}\n')


if __name__ == '__main__':
    main()

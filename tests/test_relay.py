import io
import socket
import threading
import unittest
from protocol import encode, decode, receive, ProtocolError, MAX_FRAME
from server import RelayServer
from client import safe

class ProtocolTests(unittest.TestCase):
    def test_unicode_roundtrip(self):
        message = {'type': 'chat', 'text': 'Hello café'}
        self.assertEqual(decode(encode(message)), message)

    def test_coalesced_frames(self):
        stream = io.BytesIO(encode({'a': 1}) + encode({'b': 2}))
        self.assertEqual(receive(stream), {'a': 1})
        self.assertEqual(receive(stream), {'b': 2})
        self.assertIsNone(receive(stream))

    def test_reject_bad_frames(self):
        for data in (b'not json\n', b'[]\n', b'{}', b'\xff\n', b'x' * (MAX_FRAME + 2)):
            with self.subTest(data=data[:12]), self.assertRaises(ProtocolError):
                decode(data)

    def test_reject_oversized_outgoing(self):
        with self.assertRaises(ProtocolError):
            encode({'text': 'a' * MAX_FRAME})

    def test_exact_frame_limit_is_accepted(self):
        # JSON overhead is counted in bytes; the trailing newline is separate.
        overhead = len(encode({'text': ''})) - 1
        message = {'text': 'a' * (MAX_FRAME - overhead)}
        frame = encode(message)
        self.assertEqual(len(frame), MAX_FRAME + 1)
        self.assertEqual(decode(frame), message)

    def test_multibyte_text_counts_towards_frame_limit(self):
        overhead = len(encode({'text': ''})) - 1
        text = 'é' * ((MAX_FRAME - overhead) // 2)
        self.assertEqual(decode(encode({'text': text})), {'text': text})
        with self.assertRaises(ProtocolError):
            encode({'text': text + 'é'})

    def test_reject_nonfinite_outgoing_numbers(self):
        for number in (float('nan'), float('inf'), -float('inf')):
            with self.subTest(number=number), self.assertRaises(ProtocolError):
                encode({'value': number})

    def test_receive_rejects_truncated_frame_at_eof(self):
        with self.assertRaises(ProtocolError):
            receive(io.BytesIO(b'{"type":"chat"'))

    def test_strip_terminal_controls(self):
        self.assertEqual(safe('a\x1b[31m\nb'), 'a?[31m?b')

class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.server = RelayServer(0)
        self.thread = threading.Thread(target=self.server.serve_forever, kwargs={'poll_interval': .02}, daemon=True)
        self.thread.start()
        self.clients = []

    def tearDown(self):
        for sock, stream in self.clients:
            try: sock.shutdown(socket.SHUT_RDWR)
            except OSError: pass
            stream.close(); sock.close()
        self.server.shutdown(); self.server.server_close(); self.thread.join(2)

    def connect(self, name, expect='welcome', fragmented=False):
        sock = socket.create_connection(self.server.server_address, timeout=2)
        stream = sock.makefile('rb'); self.clients.append((sock, stream))
        data = encode({'type': 'hello', 'name': name})
        if fragmented:
            for i in range(0, len(data), 3): sock.sendall(data[i:i+3])
        else: sock.sendall(data)
        self.assertEqual(receive(stream)['type'], expect)
        return sock, stream

    def send(self, client, message): client[0].sendall(encode(message))

    def until(self, client, kind):
        for _ in range(20):
            msg = receive(client[1])
            self.assertIsNotNone(msg)
            if msg['type'] == kind: return msg
        self.fail(f'No {kind} response')

    def test_fragmented_handshake_and_ping(self):
        a = self.connect('Alice', fragmented=True)
        self.send(a, {'type':'ping', 'nonce':'0123456789abcdef'})
        self.assertEqual(self.until(a,'pong')['nonce'], '0123456789abcdef')

    def test_duplicate_case_insensitive_name(self):
        self.connect('Alice'); self.connect('alice', expect='error')

    def test_broadcast_and_stats(self):
        a = self.connect('Alice'); b = self.connect('Bob')
        self.send(a, {'type':'chat','text':'Hello Bob'})
        self.assertEqual(self.until(b,'chat')['text'], 'Hello Bob')
        self.send(a, {'type':'stats'})
        stats = self.until(a,'stats')
        self.assertEqual((stats['online'], stats['messages']), (2,1))

    def test_room_isolation(self):
        a = self.connect('Alice'); b = self.connect('Bob')
        self.send(b, {'type':'join','room':'Dev'}); self.until(b,'joined')
        self.send(a, {'type':'chat','text':'Lobby only'})
        self.send(b, {'type':'users'})
        # Any chat preceding the users reply would be a room isolation failure.
        while True:
            m = receive(b[1]); self.assertIsNotNone(m)
            self.assertNotEqual(m['type'], 'chat')
            if m['type'] == 'users': break
        self.assertEqual(m['users'], ['Bob'])

    def test_invalid_text_and_unknown_command(self):
        a = self.connect('Alice')
        self.send(a, {'type':'chat','text':'\x1b[31m'})
        self.assertEqual(self.until(a,'error')['type'],'error')
        self.send(a, {'type':'unsupported'})
        self.assertEqual(self.until(a,'error')['type'],'error')

    def test_malformed_frame_disconnects(self):
        a = self.connect('Alice'); a[0].sendall(b'not-json\n')
        self.until(a,'error'); self.assertIsNone(receive(a[1]))

    def test_server_loopback_only(self):
        self.assertEqual(self.server.server_address[0], '127.0.0.1')

if __name__ == '__main__': unittest.main()

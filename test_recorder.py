import struct
import tempfile
import unittest
import zlib
from pathlib import Path
import socket
import sys
import time
from concurrent.futures import ThreadPoolExecutor

from constants import MAX_FRAMES
from protocol import TouhouProtocol as Protocol
from replay_recorder import build_parser
if sys.platform.startswith("linux"):
    from service import ReplayService
    from spectator import build_core, RecorderArchive
    from spectator_replay_archive import Capture, replay_header


def match(seed=123, score=5):
    player = struct.pack("<4B20HB", 1, 2, score, 20, *range(20), 1)
    return b"\r\x04" + player * 2 + struct.pack("<BBIB", 3, 4, seed, 1)


def compressed(raw):
    data = zlib.compress(raw)
    return bytes([len(data)]) + data


def packet(position, end, *words, mid=1):
    raw = struct.pack("<IIBB", position, end, mid, len(words))
    return b"\r\x09" + compressed(raw + struct.pack(f"<{len(words)}H", *words))


def parse(*args, **kwargs):
    return Protocol.parse_game_replay(packet(*args, **kwargs)[2:])


class RecorderTest(unittest.TestCase):
    def test_invalid_packets(self):
        good = packet(2, 2, 12, 11)[2:]
        for invalid in (good[:-1], good + b"x", bytes([good[0]+1]) + good[1:] + b"x",
                        compressed(bytes(10000)), compressed(bytes(11)),
                        compressed(struct.pack("<IIBB", 2, 2, 1, 2)),
                        packet(1, 2, 12, 11)[2:], packet(2, 2, 12)[2:],
                        packet(102, 0, *range(102))[2:], packet(0, MAX_FRAMES*2+1)[2:]):
            self.assertIsNone(Protocol.parse_game_replay(invalid))
        self.assertEqual(len(parse(100, 0, *range(100))["inputs"]), 50)

    def test_match_limits(self):
        data = match()[2:]
        self.assertIsNotNone(Protocol.parse_game_match(data + b"x"))
        for invalid in (data[:-1], data + b"xx", b"\x14" + data[1:], data[:3] + b"\x13" + data[4:]):
            self.assertIsNone(Protocol.parse_game_match(invalid))


@unittest.skipUnless(sys.platform.startswith("linux"), "run under Linux or WSL")
class NativeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        build_core()

    def test_end_extension_and_conflict(self):
        capture = Capture(replay_header(match())[0])
        pair = struct.pack("<HH", 12, 11)
        capture.ingest(2, 2, pair, 1)
        capture.ingest(2, 2, pair, 1.5)
        self.assertEqual(capture.ready_since, 1)
        capture.ingest(2, 5, b"", 2)
        self.assertIsNone(capture.ready_since)
        capture.ingest(5, 5, struct.pack("<4H", 32, 31, 22, 21), 3)
        self.assertEqual(capture.frontier, 3)
        self.assertEqual(struct.unpack("<6H", capture.words), (11, 12, 21, 22, 31, 32))
        with self.assertRaises(ValueError):
            capture.ingest(2, 2, bytes(4), 4)

    def test_no_zero_fill(self):
        with tempfile.TemporaryDirectory() as folder:
            archive = RecorderArchive(Path(folder), {"ip": "lab"}, folder)
            try:
                data = match()
                message = bytes(32) + struct.pack("<H", len(data)) + data
                archive.ingest(message + struct.pack("<IIIBBHH", 4, 4, 4, 1, 2, 22, 21), 1)
                archive.settle(12)
                self.assertFalse(archive.captures)
                self.assertFalse(list(Path(folder).rglob("*.rep")))
            finally:
                archive.db.close()

    def udp(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.addCleanup(sock.close)
        sock.bind(("127.0.0.1", 0))
        sock.settimeout(2)
        return sock

    def receive(self, sock, prefix):
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            data, peer = sock.recvfrom(2048)
            if data.startswith(prefix):
                return data, peer
        self.fail(f"missing packet {prefix.hex()}")

    def test_upstream_redirect_downstream_requests_rematch_and_save(self):
        root, parent, viewer = self.udp(), self.udp(), self.udp()
        guid = bytes(range(16))
        success = struct.pack("<B12x32s32sI", 6, b"Host", b"Client", 1)
        with tempfile.TemporaryDirectory() as folder, ThreadPoolExecutor(1) as executor:
            args = build_parser().parse_args([
                "--once", "--target", "127.0.0.1:%d" % root.getsockname()[1],
                "--bind", "127.0.0.1", "--game-id", guid.hex(), "--allow-private-targets",
                "--output", folder, "--duration", "12"])
            service = ReplayService(args)
            task = executor.submit(service.run_once)
            try:
                hello, peer = self.receive(root, b"\x01")
                self.assertEqual(hello, Protocol.create_hello(*root.getsockname()))
                redirect = b"\x08\x01\0\0\0" + Protocol.pack_sockaddr(*parent.getsockname()) + bytes(48)
                root.sendto(redirect, peer)
                _, peer = self.receive(parent, b"\x01")
                parent.sendto(b"\x03", peer)
                init, _ = self.receive(parent, b"\x05")
                self.assertEqual(init, Protocol.create_init_request_spectate(guid))
                parent.sendto(success, peer)
                self.receive(parent, Protocol.create_spectate_replay_request(0, 0))
                parent.sendto(match(), peer)
                parent.sendto(packet(4, 4, 22, 21), peer)
                self.receive(parent, Protocol.create_spectate_replay_request(1, 0))
                parent.sendto(packet(2, 0, 12, 11), peer)

                from models import stats
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    games = stats.get_active_games_snapshot()
                    if games and games[0].status.startswith("UDP "):
                        entry = ("127.0.0.1", int(games[0].status.split()[1]))
                        break
                    time.sleep(.02)
                else:
                    self.fail("no verified root")
                viewer.sendto(Protocol.create_hello(*entry), entry)
                reply, _ = self.receive(viewer, b"\x08")
                leaf = ("127.0.0.1", struct.unpack_from(">H", reply, 7)[0])
                viewer.sendto(Protocol.create_hello(*leaf), leaf)
                self.receive(viewer, b"\x03")
                viewer.sendto(init, leaf)
                self.assertEqual(self.receive(viewer, b"\x06")[0], success)
                self.receive(parent, Protocol.create_chain(7))
                ask_match = Protocol.create_spectate_replay_request(0, 0)
                viewer.sendto(ask_match, leaf)
                self.receive(parent, ask_match)
                parent.sendto(match(), peer)
                self.assertEqual(self.receive(viewer, b"\r\x04")[0], match())
                request = Protocol.create_spectate_replay_request(1, 1)
                viewer.sendto(request, leaf)
                self.receive(parent, request)
                parent.sendto(packet(4, 4, 22, 21), peer)  # outside requested range
                response = packet(2, 4, 12, 11)
                parent.sendto(response, peer)
                self.assertEqual(self.receive(viewer, b"\r\x09")[0], response)
                parent.sendto(match(score=6), peer)
                parent.sendto(match(seed=124), peer)
                parent.sendto(packet(2, 2, 32, 31), peer)
                parent.sendto(b"\x0b", peer)
                self.receive(viewer, b"\x0b")
                task.result(4)
                files = {struct.unpack_from("<I", p.read_bytes(), 115)[0]: p
                         for p in Path(folder).rglob("*.rep")}
                self.assertEqual(set(files), {123, 124})
                self.assertIn("Host", files[123].name)
                self.assertIn("Client", files[123].name)
                self.assertEqual(struct.unpack("<I4H", files[123].read_bytes()[119:]),
                                 (4, 11, 12, 21, 22))
                self.assertEqual(struct.unpack("<I2H", files[124].read_bytes()[119:]),
                                 (2, 31, 32))
            finally:
                service.stop()

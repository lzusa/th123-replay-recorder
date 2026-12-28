import struct
import tempfile
import unittest
import zlib
from pathlib import Path
from unittest.mock import Mock, patch

from constants import MAX_FRAMES
from protocol import TouhouProtocol as Protocol
from replay_io import save_replay_simple
from service import ReplayService
from spectator import Capture, SpectatorClient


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

    def test_end_extension_and_conflict(self):
        capture = Capture(Protocol.parse_game_match(match()[2:]))
        capture.ingest(parse(2, 2, 12, 11), 1)
        capture.ingest(parse(2, 2, 12, 11), 1.5)
        self.assertEqual(capture.ready_since, 1)
        capture.ingest(parse(2, 5), 2)
        self.assertIsNone(capture.ready_since)
        capture.ingest(parse(5, 0, 32, 31, 22, 21), 3)
        self.assertEqual(capture.frontier, 3)
        self.assertEqual(capture.frames[2].host_input, 21)
        with self.assertRaises(ValueError):
            capture.ingest(parse(2, 2, 99, 11), 4)

    def test_no_zero_fill(self):
        capture = Capture(Protocol.parse_game_match(match()[2:]))
        capture.ingest(parse(4, 4, 22, 21), 1)
        self.assertFalse(capture.finish("idle").ended)
        capture.ingest(parse(2, 0, 12, 11), 2)
        replay = capture.finish("complete")
        replay.frames.pop(0)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "missing.rep"
            self.assertFalse(save_replay_simple(replay, path))
            self.assertFalse(path.exists())

    def test_switch_with_reused_id(self):
        client = SpectatorClient("127.0.0.1", 1234, {})
        client.sock = Mock()
        client.sock.recv.side_effect = [match(), packet(2, 0, 12, 11), match(seed=124),
                                        packet(2, 2, 22, 21), b"\x0b"]
        self.assertFalse(client.capture_replay().ended)
        replay = client.capture_replay()
        self.assertEqual(replay.match_data.random_seed, 124)
        self.assertEqual(replay.frames[0].host_input, 21)

    def test_once_tail_first(self):
        guid = bytes(range(16))
        success = struct.pack("<B12x32s32sI", 6, b"Host", b"Client", 1)
        with tempfile.TemporaryDirectory() as folder, patch("spectator.socket.socket") as factory:
            sock = factory.return_value
            sock.recv.side_effect = [b"\x03", success, match(), packet(4, 4, 22, 21),
                                     match(score=6), packet(2, 2, 99, 98, mid=2),
                                     packet(2, 0, 12, 11), b"\x0b"]
            service = ReplayService(output_dir=folder)
            service.get_spectatable_games = lambda: [{"ip": "127.0.0.1:1234", "game_id": guid.hex()}]
            service.run_once()
            sock.send.assert_any_call(b"\x05" + guid + bytes(4) + b"\x28" + bytes(43))
            sock.send.assert_any_call(b"\x04\x04\0\0\0")
            sock.send.assert_any_call(b"\x0e\x0b\0\0\0\0\x01")
            path, = Path(folder).rglob("*.rep")
            self.assertIn("Host", path.name)
            self.assertIn("Client", path.name)
            data = path.read_bytes()
            self.assertEqual(len(data), 0x7b + 8)
            self.assertEqual(data[60:63], b"\0\0\x01")
            self.assertEqual(data[109:112], b"\x01\0\x01")
            self.assertEqual(struct.unpack_from("<BBBI I4H", data, 0x70),
                             (3, 3, 4, 123, 4, 11, 12, 21, 22))

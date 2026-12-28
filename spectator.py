import socket
import time

from constants import CHARACTERS, SPECTATE_GAME_ID_CANDIDATES
from logging_config import log_error
from models import FrameInput, ReplayData, stats
from protocol import TouhouProtocol as Protocol


class Capture:
    """Track the live position in words and contiguous coverage in frame pairs."""

    def __init__(self, match, key=None):
        self.match = match
        self.key = key
        self.frames = {}
        self.frontier = self.position = self.end = 0
        self.ready_since = None
        self.updated = time.monotonic()

    def ingest(self, packet, now):
        if packet["match_id"] != self.match.match_id:
            return
        previous = len(self.frames), self.end
        position = packet["frame_id"]
        if packet["inputs"]:
            self.position = max(self.position, position)
        for item in packet["inputs"]:
            frame = FrameInput(item["frame"], item["client"], item["host"])
            if self.frames.setdefault(frame.frame_id, frame) != frame:
                raise ValueError("conflicting replay input")
        while self.frontier + 1 in self.frames:
            self.frontier += 1
        if packet["end_frame_id"] or self.end:
            target = (max(position, packet["end_frame_id"]) + 1) // 2
            if target > self.end:
                self.end = target
                self.ready_since = None
        if self.end and self.frontier >= self.end and self.ready_since is None:
            self.ready_since = now
        if previous != (len(self.frames), self.end):
            self.updated = now

    def finish(self, reason):
        replay = ReplayData(match_data=self.match, end_frame=self.end, debug_stop_reason=reason)
        if self.ready_since is not None and reason != "conflict":
            replay.frames = [self.frames[i] for i in range(1, self.end + 1)]
            replay.ended = True
        return replay


class SpectatorClient:
    def __init__(self, host, port, game_info):
        self.host, self.port = host, port
        self.ip_port = f"{host}:{port}"
        self.game_info = game_info
        self.sock = self.init_success_info = self.pending_match = None

    def _receive_packet(self, timeout=0.05):
        self.sock.settimeout(timeout)
        try:
            return self.sock.recv(4096)
        except socket.timeout:
            return None

    def connect(self):
        try:
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.sock.connect((self.host, self.port))
            hello = Protocol.create_hello(self.host, self.port)
            for _ in range(35):
                self.sock.send(hello)
                if self._receive_packet(0.128) == b"\x03":
                    break
            else:
                return False

            candidates = list(SPECTATE_GAME_ID_CANDIDATES)
            try:
                hint = bytes.fromhex(str(self.game_info.get("game_id", "")))
                if len(hint) == 16:
                    candidates.insert(0, hint)
            except ValueError:
                pass
            for game_id in dict.fromkeys(candidates):
                request = Protocol.create_init_request_spectate(game_id)
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    self.sock.send(request)
                    data = self._receive_packet(0.128)
                    if not data:
                        continue
                    if data[0] == 7:
                        if data == b"\x07\x01\0\0\0":
                            time.sleep(1)
                            continue
                        break
                    info = Protocol.parse_init_success(
                        data, self.game_info.get("host_name"), self.game_info.get("client_name"))
                    if info:
                        self.init_success_info = info
                        return True
            return False
        except OSError as exc:
            log_error(f"Connection to {self.ip_port}", exc, self.game_info)
            return False

    def capture_replay(self, duration=60.0):
        start = time.monotonic()
        next_poll = next_fill = next_status = 0
        capture = self.pending_match
        self.pending_match = None
        while True:
            now = time.monotonic()
            if capture and capture.ready_since is not None and now - capture.ready_since >= 1:
                return capture.finish("complete")
            if duration is not None and now - start >= duration:
                reason = "duration"
                break
            if now >= (capture.updated + 10 if capture else start + 20):
                reason = "idle"
                break

            mid = capture.match.match_id if capture else 0
            if now >= next_poll:
                self.sock.send(Protocol.create_chain())
                self.sock.send(Protocol.create_spectate_replay_request(
                    mid, capture.position if capture else 0))
                next_poll = now + 0.5
            if capture and now >= next_fill:
                frontier = 2 * capture.frontier
                if frontier < max(capture.position, 2 * capture.end):
                    self.sock.send(Protocol.create_spectate_replay_request(mid, frontier))
                    next_fill = now + 0.1
            if capture and now >= next_status:
                stats.update_game_capture(self.ip_port, mid, len(capture.frames),
                                          CHARACTERS[capture.match.host.character_id],
                                          CHARACTERS[capture.match.client.character_id])
                next_status = now + 1

            data = self._receive_packet()
            if data == b"\x0b":
                reason = "quit"
                break
            if not data or data[0] != 13:
                continue
            packet = Protocol.parse_host_game(data[1:])
            if packet and packet["type"] == "GAME_MATCH" and not packet["data"]:
                # Do not attach inputs from an unsupported configuration to the previous match.
                if capture:
                    return capture.finish("invalid_match")
                continue
            if not packet or not packet.get("data"):
                continue
            if packet["type"] == "GAME_MATCH":
                # Ignore the two deck ID bytes carrying mutable scores.
                key = data[:4] + data[5:49] + data[50:]
                if capture and key == capture.key:
                    continue
                incoming = Capture(packet["data"], key)
                if capture:
                    self.pending_match = incoming
                    return capture.finish("match_switch")
                capture = incoming
                next_poll = 0
            elif capture and packet["type"] == "GAME_REPLAY":
                try:
                    capture.ingest(packet["data"], now)
                except ValueError:
                    return capture.finish("conflict")

        return capture.finish(reason) if capture else ReplayData(debug_stop_reason=reason)

    def close(self):
        if self.sock:
            try:
                self.sock.send(b"\x0b")
            except OSError:
                pass
            self.sock.close()
            self.sock = None

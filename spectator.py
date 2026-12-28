"""Standalone controller for the unmodified SokuLobbies Linux data plane."""
import ipaddress
import os
from contextlib import closing, contextmanager
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import tempfile
import time

from constants import CHARACTERS, SPECTATE_GAME_ID_CANDIDATES
from logging_config import logger
from models import MatchData, PlayerData, ReplayData, stats
from protocol import TouhouProtocol
from replay_io import build_replay_filename, build_session_dir

NATIVE = Path(__file__).resolve().parent / "native"
CORE = NATIVE / "SokuSpectatorCore"
# The upstream archive imports its adjacent spectator_archive module by name.
sys.path.insert(0, str(NATIVE))
from spectator_replay_archive import ReplayArchive
sys.path.pop(0)


def build_core():
    source = NATIVE / "main.cpp"
    if CORE.exists() and CORE.stat().st_mtime_ns >= source.stat().st_mtime_ns:
        return
    with tempfile.TemporaryDirectory(dir=NATIVE) as work:
        binary = Path(work) / CORE.name
        subprocess.run(["g++", "-std=c++17", "-O2", str(source), "-lz", "-o", str(binary)],
                       check=True)
        os.replace(binary, CORE)


def endpoint(value):
    host, port = value.rsplit(":", 1)
    addr = ipaddress.ip_address(host.strip("[]"))
    return struct.pack("<B16sH", addr.version, addr.packed, int(port))


def rpc(path, payload):
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
        client.settimeout(2)
        client.connect(str(path))
        client.sendall(payload)
        reply = client.recv(131072)
        if not reply or reply[0]:
            raise RuntimeError(reply[1:].decode(errors="replace") or "core disconnected")
        return reply


@contextmanager
def core_process(work, args):
    control, replay = work / "control", work / "replay"
    command = [str(CORE), "--ipc", str(control), "--replay-ipc", str(replay),
               "--public-ip", args.public_ip, "--bind", args.bind,
               "--first-port", str(args.first_port), "--last-port", str(args.last_port)]
    if args.allow_private_targets:
        command.append("--allow-private-targets")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as events:
        events.bind(str(replay))
        events.setblocking(False)
        with subprocess.Popen(command, stdout=subprocess.DEVNULL) as process:
            try:
                deadline = time.monotonic() + 5
                while True:
                    try:
                        rpc(control, b"\x02")
                        break
                    except (FileNotFoundError, ConnectionRefusedError):
                        if process.poll() is not None or time.monotonic() > deadline:
                            raise RuntimeError("spectator core failed to start")
                        time.sleep(.02)
                trusted = b"".join(endpoint(ip + ":1") for ip in args.trusted_ip)
                relay = endpoint(args.map_relay) if args.map_relay else b""
                rpc(control, bytes([3, len(args.trusted_ip)]) + trusted + bytes([bool(relay)]) + relay)
                yield control, events
            finally:
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(3)
                    except subprocess.TimeoutExpired:
                        process.kill()


class RecorderArchive(ReplayArchive):
    """Use the lobby parser, settlement and serializer, with loose .rep storage."""

    def __init__(self, work, game, output):
        super().__init__(work, 0)
        self.game, self.output = game, output
        self.host = self.client = None
        self.saved = 0

    def add_member(self, identity, write):
        header = self.captures[identity].header
        replay = ReplayData(match_data=MatchData(
            host=PlayerData(character_id=header[14]), client=PlayerData(character_id=header[63])))
        folder = Path(build_session_dir(self.game, self.output, self.host, self.client))
        folder.mkdir(parents=True, exist_ok=True)
        name = build_replay_filename(replay, self.game, self.host, self.client)
        with tempfile.TemporaryDirectory(dir=folder) as tmp:
            pending = Path(tmp) / "capture.tmp"
            with pending.open("wb") as out:
                write(out)
                size = out.tell()
            target = folder / name
            # Two sessions can finish in the same second with identical names.
            with stats.lock:
                if target.exists():
                    target = target.with_name(f"{target.stem}_{identity.hex()}.rep")
                os.replace(pending, target)
        self.saved += 1
        with stats.lock:
            stats.recorded += 1
        stats.update_game_saved_count(self.game["ip"], self.saved)
        logger.info("Saved %s", target)
        return size

    def drain(self, events):
        for _ in range(256):
            try:
                message = events.recv(4096)
            except BlockingIOError:
                break
            try:
                self.ingest(message, time.monotonic())
            except ValueError as exc:
                logger.warning("Rejected archive packet for %s: %s", self.game["ip"], exc)
        self.settle(time.monotonic())


# status header for exactly one session, before the variable-length INIT_SUCCESS
STATUS = struct.Struct("<BHQHBBBHHIBQH")


def run_session(game, args, stopped):
    # Each worker owns its control snapshot and UDP sockets. The kernel reserves
    # three available listener ports in the shared range for each session.
    targets = list(dict.fromkeys([game["ip"], *game.get("candidates", [])]))[:6]
    addresses = b"".join(endpoint(target) for target in targets)
    try:
        hint = bytes.fromhex(str(game.get("game_id") or ""))
    except ValueError:
        hint = b""
    guids = [hint] if len(hint) == 16 else list(SPECTATE_GAME_ID_CANDIDATES)
    with tempfile.TemporaryDirectory(prefix="th123-") as tmp:
        work = Path(tmp)
        archive = RecorderArchive(work, game, args.output)
        with closing(archive.db), core_process(work, args) as (control, events):
            start = time.monotonic()
            connected = verified = False
            while guids and not stopped.is_set():
                guid = guids.pop(0)
                snapshot = struct.pack("<BHQB16sB", 1, 1, 1, 1, guid, len(targets)) + addresses
                next_sync = 0
                while not stopped.is_set():
                    now = time.monotonic()
                    if args.duration > 0 and now - start >= args.duration:
                        guids.clear()
                        break
                    if now >= next_sync:
                        status = rpc(control, snapshot)
                        (_, count, _, port, flags, host, client, _, _, position,
                         match_id, _, length) = STATUS.unpack_from(status)
                        if count != 1:
                            raise RuntimeError("missing native session")
                        if flags & 4 and not connected:
                            success = status[STATUS.size:STATUS.size + length]
                            info = TouhouProtocol.parse_init_success(
                                success, game.get("host_name"), game.get("client_name"))
                            archive.host, archive.client = info["host_name"], info["client_name"]
                            connected = True
                            guids.clear()
                        if flags & 1:
                            if not verified:
                                print(f'{game["ip"]} -> {args.public_ip}:{port} GUID {guid.hex()}', flush=True)
                                verified = True
                            children = status[STATUS.size + length + 19]
                            stats.set_game_status(game["ip"], f"UDP {port} ({children} viewers)")
                            stats.update_game_capture(game["ip"], match_id, (position + 1) // 2,
                                                      CHARACTERS.get(host, ""), CHARACTERS.get(client, ""))
                        if flags & 2:
                            break
                        next_sync = now + .5
                    select.select([events], [], [], .05)
                    archive.drain(events)
                archive.drain(events)
                if archive.saved or archive.captures:
                    guids.clear()
            rpc(control, b"\x01\0\0")
            archive.drain(events)
            # Allow the same one-second settlement even after a final QUIT.
            while any(c.ready_since is not None for c in archive.captures.values()):
                time.sleep(.05)
                archive.settle(time.monotonic())
            return archive.saved

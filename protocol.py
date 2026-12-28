import struct
import zlib
from typing import Optional, Dict, Any

from constants import (
    PACKET_HELLO, PACKET_CHAIN,
    PACKET_INIT_REQUEST, PACKET_INIT_SUCCESS, PACKET_CLIENT_GAME,
    DEFAULT_GAME_ID, MAX_FRAMES,
    GAME_LOADED, GAME_MATCH, GAME_REPLAY, GAME_REPLAY_REQUEST,
)
from models import PlayerData, MatchData
from logging_config import log_init_success_name_debug


class TouhouProtocol:
    """Touhou 12.3 Protocol implementation"""

    @staticmethod
    def pack_sockaddr(addr: str, port: int) -> bytes:
        """Pack sockaddr_in structure"""
        ip_parts = list(map(int, addr.split(".")))
        # struct sockaddr_in: family (2) + port (2) + addr (4) + padding (8)
        return bytes([0x02, 0x00]) + struct.pack(">H", port) + bytes(ip_parts) + bytes(8)

    @staticmethod
    def create_hello(target_addr: str, target_port: int) -> bytes:
        """Create HELLO packet for initial handshake"""
        addr_bin = TouhouProtocol.pack_sockaddr(target_addr, target_port)
        return bytes([PACKET_HELLO]) + addr_bin + addr_bin + bytes(4)

    @staticmethod
    def create_chain(capacity: int = 4) -> bytes:
        return struct.pack("<BI", PACKET_CHAIN, capacity)

    @staticmethod
    def create_init_request_spectate(game_id: bytes = DEFAULT_GAME_ID) -> bytes:
        if len(game_id) != 16:
            raise ValueError("Expected a 16-byte game ID")
        return struct.pack("<B16s4xH42x", PACKET_INIT_REQUEST, game_id, 40)

    @staticmethod
    def parse_init_success(data: bytes, host_hint="", client_hint="") -> Optional[Dict[str, Any]]:
        if len(data) != 81 or data[0] != PACKET_INIT_SUCCESS:
            return None

        def profile(raw, hint):
            raw = raw.split(bytes(1), 1)[0]
            candidates = []
            for encoding in ("utf-8", "gbk", "cp932"):
                try:
                    candidates.append(raw.decode(encoding))
                except UnicodeDecodeError:
                    continue
            if hint in candidates:
                return hint
            return candidates[0] if candidates else raw.decode("utf-8", "replace")

        result = {
            "spectate_info": struct.unpack_from("<I", data, 5)[0],
            "data_size": struct.unpack_from("<H", data, 9)[0],
            "host_name": profile(data[13:45], host_hint),
            "client_name": profile(data[45:77], client_hint),
            "swr_disabled": struct.unpack_from("<I", data, 77)[0],
        }
        log_init_success_name_debug(result)
        return result

    @staticmethod
    def create_spectate_replay_request(match_id: int, frame_id: int) -> bytes:
        """Create spectate replay request"""
        game_data = struct.pack("<I", frame_id) + bytes([match_id])
        return bytes([PACKET_CLIENT_GAME, GAME_REPLAY_REQUEST]) + game_data

    @staticmethod
    def parse_host_game(data: bytes) -> Optional[Dict[str, Any]]:
        if len(data) < 2:
            return None
        game_type = data[0]
        game_data = data[1:]

        if game_type == GAME_MATCH:
            return {"type": "GAME_MATCH", "data": TouhouProtocol.parse_game_match(game_data)}
        elif game_type == GAME_REPLAY:
            return {"type": "GAME_REPLAY", "data": TouhouProtocol.parse_game_replay(game_data)}
        elif game_type == GAME_LOADED:
            return {"type": "GAME_LOADED", "scene_id": game_data[0] if game_data else 0}
        else:
            return {"type": f"UNKNOWN_{game_type:02X}", "raw": game_data.hex()}

    @staticmethod
    def parse_game_match(data: bytes) -> Optional[MatchData]:
        # Archive only two full decks, with at most one trailing extension byte.
        if len(data) not in (97, 98):
            return None

        players = []
        for offset in (0, 45):
            character, skin, deck_id, count = data[offset:offset + 4]
            if character >= 20 or count != 20:
                return None
            players.append(PlayerData(
                character_id=character, skin_id=skin, deck_id=deck_id,
                deck=list(struct.unpack_from("<20H", data, offset + 4)),
                disabled_simultaneous=bool(data[offset + 44]),
            ))
        stage, music, seed, match_id = struct.unpack_from("<BBIB", data, 90)
        return MatchData(host=players[0], client=players[1], stage_id=stage,
                         music_id=music, random_seed=seed, match_id=match_id)

    @staticmethod
    def parse_game_replay(data: bytes) -> Optional[Dict[str, Any]]:
        if len(data) < 2 or data[0] != len(data) - 1:
            return None
        stream = zlib.decompressobj()
        try:
            raw = stream.decompress(data[1:], 257)
        except zlib.error:
            return None
        if not stream.eof or stream.unused_data or not 10 <= len(raw) <= 256:
            return None
        position, end, match_id, words = struct.unpack_from("<IIBB", raw)
        if (words > 100 or words % 2 or len(raw) != 10 + 2 * words
                or position < words or max(position, end) > 2 * MAX_FRAMES):
            return None

        newest = (position + 1) // 2
        return {
            "frame_id": position, "end_frame_id": end, "match_id": match_id,
            "game_inputs_count": words, "replay_inputs_count": words // 2,
            "inputs": [
                {"frame": newest - i, "client": client, "host": host}
                for i, (client, host) in enumerate(struct.iter_unpack("<HH", raw[10:]))
            ],
        }

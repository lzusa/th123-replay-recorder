import glob
import json
import os
import struct
from datetime import datetime
from typing import Any, Dict, List

from constants import CHARACTERS, GAMES_URL, MAX_FRAMES
from logging_config import log_error, logger
from models import ReplayData, normalize_frame_inputs


def save_replay_simple(replay: ReplayData, filepath: str) -> bool:
    """Write only a continuous, confirmed match in the lobby archive layout."""
    match = replay.match_data
    if not match or not replay.ended or not 0 < replay.end_frame <= MAX_FRAMES:
        return False
    try:
        frames = normalize_frame_inputs(replay.frames)
        if len(frames) < replay.end_frame or frames[replay.end_frame - 1].frame_id != replay.end_frame:
            return False
        output = bytearray.fromhex("d2 00 00 00 00 00 03 09 06 00 00 01 03 00")
        for side, player in enumerate((match.host, match.client)):
            if not 0 <= player.character_id < 20 or len(player.deck) != 20:
                return False
            output.extend(struct.pack(
                "<BBI20HBx?", player.character_id, player.skin_id, 20,
                *player.deck, side, player.disabled_simultaneous,
            ))
        output.extend(struct.pack("<BBBII", 3, match.stage_id, match.music_id,
                                  match.random_seed, replay.end_frame * 2))
        for frame in frames[:replay.end_frame]:
            output.extend(struct.pack("<HH", frame.host_input, frame.client_input))

        os.makedirs(os.path.dirname(filepath) or ".", exist_ok=True)
        with open(filepath, "wb") as handle:
            handle.write(output)
        return True
    except Exception as e:
        log_error(
            f"Failed to save replay to {filepath}",
            e,
            {
                "filepath": filepath,
                "frames_count": len(replay.frames) if replay.frames else 0,
                "match_data": replay.match_data is not None,
            },
        )
        return False


def fetch_games() -> List[Dict[str, Any]]:
    """Fetch available games from server"""
    try:
        import urllib.request

        logger.info(f"Fetching games from {GAMES_URL}...")
        req = urllib.request.Request(GAMES_URL)
        req.add_header("User-Agent", "Mozilla/5.0")
        req.add_header("Cache-Control", "no-cache, no-store, must-revalidate")
        req.add_header("Pragma", "no-cache")
        req.add_header("Expires", "0")
        with urllib.request.urlopen(req, timeout=10) as response:
            data = response.read()
            games = json.loads(data)
            logger.info(f"Fetched {len(games)} total games from server")
            return games
    except Exception as e:
        log_error("Failed to fetch games from server", e, {"url": GAMES_URL})
        return []


def sanitize_name(name: str, fallback: str) -> str:
    safe = (name or fallback).replace("/", "_").replace("\\", "_").replace(":", "_")
    return safe[:20]


def build_session_dir(
    game_info: Dict[str, Any],
    output_dir: str,
    real_host_name: str = None,
    real_client_name: str = None,
) -> str:
    host_name = sanitize_name(real_host_name or game_info.get("host_name", "host"), "host")
    client_name = sanitize_name(real_client_name or game_info.get("client_name", "client"), "client")
    host_country = sanitize_name(game_info.get("host_country"), "")
    client_country = sanitize_name(game_info.get("client_country"), "")
    date_str = datetime.now().strftime("%y%m%d")
    dir_name = f"{date_str}_{host_name}({host_country})-{client_name}({client_country})"
    return os.path.join(output_dir, dir_name)


def build_replay_filename(
    replay: ReplayData,
    game_info: Dict[str, Any],
    real_host_name: str = None,
    real_client_name: str = None,
) -> str:
    host_name = sanitize_name(real_host_name or game_info.get("host_name", "host"), "host")
    client_name = sanitize_name(real_client_name or game_info.get("client_name", "client"), "client")
    timestamp = datetime.now().strftime("%y%m%d_%H%M%S")

    if replay.match_data:
        host_char = CHARACTERS.get(replay.match_data.host.character_id, "unk")
        client_char = CHARACTERS.get(replay.match_data.client.character_id, "unk")
    else:
        host_char = game_info.get("host_character", "unk") or "unk"
        client_char = game_info.get("client_character", "unk") or "unk"

    return f"{timestamp}_{host_name}({host_char})-{client_name}({client_char}).rep"


def count_today_replays(session_dir: str) -> int:
    if not os.path.exists(session_dir):
        return 0
    today_str = datetime.now().strftime("%y%m%d")
    existing_replays = glob.glob(os.path.join(session_dir, f"{today_str}_*.rep"))
    return len(existing_replays)
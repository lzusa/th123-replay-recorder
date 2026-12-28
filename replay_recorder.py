#!/usr/bin/env python3
"""
Touhou 12.3 Replay Recording Service - Entry Point
Windows delegates the Linux network core and controller to WSL.
"""

import argparse
import io
import logging
import os
import sys
import subprocess
from pathlib import Path

from constants import DEFAULT_OUTPUT_DIR


def configure_console_encoding():
    if sys.platform == "win32":
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")


def configure_debug_logging():
    if os.environ.get("REPLAY_DEBUG"):
        logging.getLogger().setLevel(logging.DEBUG)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Touhou 12.3 Replay Recording Service (Parallel)")
    parser.add_argument("--output", "-o", default=DEFAULT_OUTPUT_DIR, help="Output directory for replays")
    parser.add_argument("--poll", "-p", type=float, default=30.0, help="Poll interval in seconds")
    parser.add_argument(
        "--duration",
        "-d",
        type=float,
        default=0.0,
        help="Session duration in seconds. 0 keeps the relay alive until disconnect",
    )
    parser.add_argument(
        "--workers",
        "-w",
        type=int,
        default=30,
        help="Max concurrent connections (default: 30 = 2 cores x 15 workers)",
    )
    parser.add_argument("--once", "-1", action="store_true", help="Run once instead of continuously")
    parser.add_argument(
        "--only-cn",
        action="store_true",
        help="Only spectate games where both players' country is 'cn'",
    )
    parser.add_argument("--target", help="Direct upstream IP:port instead of Konni discovery")
    parser.add_argument("--candidate", action="append", default=[], help="Additional upstream IP:port")
    parser.add_argument("--game-id", help="16-byte game ID in hexadecimal for --target")
    parser.add_argument("--bind", default="0.0.0.0", help="Local IPv4 bind address")
    parser.add_argument("--public-ip", default="127.0.0.1", help="IPv4 advertised in viewer redirects")
    parser.add_argument("--first-port", type=int, default=5000)
    parser.add_argument("--last-port", type=int, default=5999)
    parser.add_argument("--trusted-ip", action="append", default=[], help="Trusted Konni probe IP")
    parser.add_argument("--map-relay", help="IPv6 map relay [IPv6]:port")
    parser.add_argument("--allow-private-targets", action="store_true", help="For local lab targets")
    return parser


def main():
    configure_console_encoding()
    configure_debug_logging()
    parser = build_parser()
    args = parser.parse_args()
    if sys.platform == "win32":
        root = Path(__file__).resolve().parent
        argv = sys.argv[1:]
        output = Path(args.output).resolve().as_posix()
        translated = subprocess.check_output(["wsl.exe", "-e", "wslpath", "-a", output],
                                             encoding="utf8").strip()
        command = ["wsl.exe", "--cd", str(root), "-e", "python3", "replay_recorder.py"]
        env = os.environ.copy()
        if env.get("REPLAY_DEBUG"):
            env["WSLENV"] = "REPLAY_DEBUG:" + env.get("WSLENV", "")
        sys.exit(subprocess.call(command + argv + ["--output", translated], env=env))
    if not sys.platform.startswith("linux"):
        parser.error("SokuSpectatorCore requires Linux or WSL")
    if args.allow_private_targets and not args.target:
        parser.error("--allow-private-targets requires a trusted --target")
    if not args.target and (args.candidate or args.game_id):
        parser.error("--candidate and --game-id require --target")
    if args.game_id:
        try:
            if len(bytes.fromhex(args.game_id)) != 16:
                raise ValueError
        except ValueError:
            parser.error("--game-id requires 16 hexadecimal bytes")
    if len(args.candidate) > 5 or len(args.trusted_ip) > 16:
        parser.error("at most five extra candidates and sixteen trusted IPs")
    if not 1 <= args.first_port <= args.last_port - 2 <= 65533:
        parser.error("provide at least three UDP ports in 1..65535")
    from service import run_main
    run_main(args)


if __name__ == "__main__":
    main()

import os
import signal
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from display import print_status_display
from logging_config import log_error, logger
from models import ActiveGameInfo, stats
from replay_io import fetch_games
from spectator import build_core, run_session


def process_single_game(game, args, stopped):
    address = game["ip"]
    stats.set_game_info(address, ActiveGameInfo(
        ip=address, host_name=game.get("host_name") or "?",
        client_name=game.get("client_name") or "?", status="connecting..."))
    try:
        return run_session(game, args, stopped)
    finally:
        stats.remove_game(address)


class ReplayService:
    def __init__(self, args):
        self.args = args
        self.stopped = threading.Event()
        self.output_dir = args.output
        self.poll_interval = args.poll
        self.capture_duration = args.duration
        self.max_workers = args.workers
        self.only_cn = args.only_cn
        self.running = False
        self.active_futures = {}
        self.executor = None
        self.lock = threading.Lock()

    def get_spectatable_games(self):
        if self.args.target:
            return [dict(ip=self.args.target, game_id=self.args.game_id, candidates=self.args.candidate)]
        games = fetch_games()
        spectatable = [game for game in games if game.get("spectatable") and game.get("started")]
        if self.only_cn:
            filtered = []
            for game in spectatable:
                host_country = (game.get("host_country") or "").lower()
                client_country = (game.get("client_country") or "").lower()
                if host_country == "cn" and client_country == "cn":
                    filtered.append(game)
            logger.debug(f"Filtering spectatable games to only-cn: {len(filtered)} remain from {len(spectatable)}")
            spectatable = filtered
        logger.debug(f"Found {len(spectatable)} spectatable games out of {len(games)} total")
        return spectatable

    def _game_capture_callback(self, game_id: str, future):
        try:
            result = future.result()
            logger.info(f"Game completed: {game_id} -> {result}")
        except Exception as e:
            with stats.lock:
                stats.errors += 1
            log_error(f"Error processing game {game_id}", e, {"game_id": game_id})
            stats.update(errors=stats.errors + 1)
        finally:
            with self.lock:
                if game_id in self.active_futures:
                    del self.active_futures[game_id]

    def poll_and_submit_new_games(self):
        logger.info("Fetching games from server...")
        games = self.get_spectatable_games()
        if not games:
            logger.debug("No spectatable games found")
            return 0

        stats.update(total=stats.total + len(games))
        submitted_count = 0
        for game in games:
            game_id = f"{game.get('host_name', '')}_{game.get('client_name', '')}_{game.get('ip', '')}"
            with self.lock:
                if game_id in self.active_futures:
                    logger.debug(f"Game already being processed: {game_id}")
                    continue
                if len(self.active_futures) >= self.max_workers:
                    logger.debug(f"Max workers reached ({self.max_workers}), skipping: {game_id}")
                    continue
                logger.info(f"Submitting game for capture: {game_id}")
                future = self.executor.submit(process_single_game, game, self.args, self.stopped)
                self.active_futures[game_id] = future
                submitted_count += 1
            # A finished future can invoke its callback synchronously.
            future.add_done_callback(lambda future_obj, gid=game_id: self._game_capture_callback(gid, future_obj))

        logger.info(f"Submitted {submitted_count} new games, currently processing {len(self.active_futures)} total")
        return submitted_count

    def run_once(self):
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            self.executor = executor
            self.poll_and_submit_new_games()

    def run(self):
        self.running = True
        os.makedirs(self.output_dir, exist_ok=True)

        print("=== Replay Service Started ===")
        print(
            f"Output: {self.output_dir} | Poll: {self.poll_interval}s | Duration: {self.capture_duration}s | "
            f"Workers: {self.max_workers} (2 cores x 15)"
        )
        print("Press Ctrl+C to stop")
        print("")

        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            self.executor = executor
            display_running = threading.Event()
            display_running.set()

            def _update_display():
                while display_running.is_set() and self.running:
                    print_status_display()
                    time.sleep(1.0)

            display_thread = threading.Thread(target=_update_display, daemon=True)
            display_thread.start()

            cycle_count = 0
            last_poll_time = 0.0
            while self.running:
                try:
                    current_time = time.time()
                    if current_time - last_poll_time >= self.poll_interval:
                        cycle_count += 1
                        logger.info(f"=== Starting poll cycle #{cycle_count} ===")
                        self.poll_and_submit_new_games()
                        last_poll_time = current_time
                    time.sleep(0.5)
                except KeyboardInterrupt:
                    logger.info("KeyboardInterrupt received, stopping...")
                    break
                except Exception as e:
                    log_error("Error in main service loop", e, {"cycle_count": cycle_count})
                    time.sleep(1)

            display_running.clear()
            display_thread.join(timeout=2.0)
            self.running = False

        print("\n=== Service Stopped ===")
        print_status_display()
        print("")

    def stop(self):
        self.stopped.set()
        self.running = False


def run_main(args):
    build_core()
    service = ReplayService(args)

    def signal_handler(_sig, _frame):
        service.stop()

    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    if args.once:
        service.run_once()
        print_status_display()
        print("")
        if stats.errors:
            raise SystemExit(1)
    else:
        service.run()
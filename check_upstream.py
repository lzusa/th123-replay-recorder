"""Compare bundled source to Git objects in a local SokuLobbies checkout."""
import argparse
from pathlib import Path
import subprocess

REVISION = "b390454662ba9b7e3811929b9fb97e8d7c863458"
ROOT = Path(__file__).resolve().parent
FILES = ("src/SpectatorCore/main.cpp", "src/Server/spectator_archive.py",
         "src/Server/spectator_replay_archive.py", "LICENSE")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository", nargs="?", default=ROOT.parent / "SokuLobbies")
    parser.add_argument("--revision", default=REVISION)
    args = parser.parse_args()
    different = False
    for path in FILES:
        upstream = subprocess.check_output(
            ["git", "-C", args.repository, "show", f"{args.revision}:{path}"])
        local = ROOT / "native" / Path(path).name
        equal = local.read_bytes().replace(b"\r\n", b"\n") == upstream.replace(b"\r\n", b"\n")
        print("OK" if equal else "DIFF", path)
        different |= not equal
    return int(different)


if __name__ == "__main__":
    raise SystemExit(main())

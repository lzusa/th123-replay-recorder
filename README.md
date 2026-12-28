# TH123 Replay Recorder

A Python service that automatically records replays from spectatable Touhou 12.3 (Hisoutensoku) games.

## Overview

This tool connects to the Touhou 12.3 online server, discovers spectatable games, and automatically records match replays to `.rep` files. It supports parallel recording of multiple games simultaneously.

The recorder follows the SokuLobbies spectator core and replay archive at revision
`b390454`. It connects directly to IPv4 hosts listed by Konni and writes standalone
files. It does not serve other spectators, follow relay redirects or manage the
lobby's private ZIP archives.

**Only complete matches are saved.** A capture needs both decks, an announced
end and every input pair from frame 1 through that end. A timeout before completion,
a missing frame or conflicting input leaves no replay. Older versions filled gaps
with zero inputs, which could change the outcome during playback.

## Installation

```bash
# Clone or download the script
git clone git@github.com:lzusa/th123-replay-recorder.git
cd th123-replay-recorder

# No additional dependencies required (uses only Python standard library)
```

## Usage

### Basic Usage

```bash
# Run continuously, recording all spectatable games
python replay_recorder.py

# Run once and exit
python replay_recorder.py --once

# Specify output directory
python replay_recorder.py --output /path/to/replays

# Adjust poll interval (seconds between server checks)
python replay_recorder.py --poll 60

# Limit concurrent connections
python replay_recorder.py --workers 5
```

### Command Line Options

| Option | Short | Default | Description |
|--------|-------|---------|-------------|
| `--output` | `-o` | `replays/` | Output directory for replay files |
| `--poll` | `-p` | `30.0` | Poll interval in seconds |
| `--duration` | `-d` | `0` | Capture duration (0 = until match end) |
| `--workers` | `-w` | `30` | Max concurrent connections |
| `--once` | `-1` | - | Run once and exit |
| `--only-cn` | | - | Only spectate games where both players' country is 'cn' |

### Environment Variables

| Variable | Description |
|----------|-------------|
| `REPLAY_DEBUG` | Enable debug logging to `../logs/replay_service.log` |

## Output and verification

A typical output path is
`replays/260310_Host(cn)-Client(jp)/260310_104522_Host(remilia)-Client(yuyuko).rep`.
The service writes logs to the `logs` directory next to the project directory.
Set `REPLAY_DEBUG=1` for debug messages.

Run `python -m unittest -v` from the repository root. Tests use synthetic UDP
packets and temporary files. They require no game installation or live server.

## Spectator protocol

Numbers are little-endian unless stated otherwise. Packet tags and file offsets
below are hexadecimal. Network addresses use IPv4 with a big-endian port.

1. Send `01` (HELLO), two identical 16-byte target addresses and four zero
   bytes. Wait for the single byte `03` (OLLEH).
2. Send a 65-byte INIT_REQUEST with tag `05`, a 16-byte game ID, four zero
   bytes, a 16-bit length of 40 and 42 zero bytes. Try the listing's game ID
   first when available. INIT_SUCCESS (`06`) is 81 bytes. The two 32-byte
   profile fields begin at decimal offsets 13 and 45. The final four bytes
   hold the SWR flag. Names are NUL-terminated and decoded using UTF-8, GBK
   or CP932, preferring a match with the listing.
3. Every 500 ms send CHAIN (`04` and a 32-bit leaf count of 4) and
   GAME_REPLAY_REQUEST (`0E 0B`, 32-bit word position, 8-bit match ID).
   Both position and ID start at zero. The live position tracks the largest
   accepted position carrying inputs. For gaps, request twice the number of
   contiguous frames from the beginning, at most once per 100 ms.
4. GAME_MATCH (`0D 04`) supplies host then client. Each block contains
   character, skin, deck ID and card count (one byte each), 20 unsigned
   16-bit cards and a simultaneous-input restriction flag. Stage and music
   are one byte each, followed by a 32-bit seed and one-byte match ID.
   One optional trailing byte is accepted. Only characters 0 through 19
   and full decks are supported. Changes to deck IDs alone can reflect score
   updates. Other configuration changes start a new capture even if the ID repeats.

### GAME_REPLAY

`0D 09` is followed by a one-byte compressed length and exactly one complete
zlib stream. The decoder limits output to 256 bytes and rejects trailing data.
The decoded layout is

```text
position:u32  announced_end:u32  match_id:u8  word_count:u8  inputs:u16[word_count]
```

The count must be even, at most 100 and no larger than the position. There is
no second count byte. Positions and ends are measured in 16-bit words, capped
at 892800 words (two hours at 62 fps). Each pair arrives **client then host**,
newest first. Pair index `i`, starting at zero, belongs to one-based frame
`(position + 1) // 2 - i`. Packets for other matches are ignored.

A nonzero announced end starts finalization. The target includes the packet
position and can grow as later packets arrive. Empty end markers are valid.
After coverage becomes complete, the recorder normally waits one second for
extensions. A switch, quit or duration limit can finish an already complete
capture earlier. Duplicate inputs must agree. The recorder stops after 20 s
without a match or 10 s without new frames or a larger end.

## Replay file layout

| Offset | Bytes | Contents |
|---|---:|---|
| 0x00 | 14 | `D2 00 00 00 00 00 03 09 06 00 00 01 03 00` |
| 0x0E | 49 | Host player block |
| 0x3F | 49 | Client player block |
| 0x70 | 1 | Constant `03` |
| 0x71 | 2 | Stage, music |
| 0x73 | 4 | Random seed |
| 0x77 | 4 | Input word count, twice the number of frames |
| 0x7B | 4 per frame | **Host then client**, oldest first, unsigned 16-bit each |

Each player block contains character and skin (one byte each), a 32-bit card
count of 20, 40 bytes of cards, side (0 host, 1 client), a zero byte and
the simultaneous-input restriction flag normalized to 0 or 1. The network
deck ID is omitted.

For example, receiving position 4 with inputs `22, 21` followed by position 2
with inputs `12, 11` produces four words in file order `11, 12, 21, 22`.

### Character IDs

| ID | Character | Special Colors |
|----|-----------|----------------|
| 0x00 | Reimu | 1 |
| 0x01 | Marisa | 1 |
| 0x02 | Sakuya | 1 |
| 0x03 | Alice | 1 |
| 0x04 | Patchouli | 1 |
| 0x05 | Youmu | 1 |
| 0x06 | Remilia | 2 |
| 0x07 | Yuyuko | 1 |
| 0x08 | Yukari | 1 (null/black) |
| 0x09 | Suika | 1 |
| 0x0A | Reisen | 1 (null/black) |
| 0x0B | Aya | 1 |
| 0x0C | Komachi | 1 |
| 0x0D | Iku | 2 |
| 0x0E | Tenshi | 2 |
| 0x0F | Sanae | 1 |
| 0x10 | Cirno | 2 (null/black) |
| 0x11 | Meiling | 3 |
| 0x12 | Utsuho | 1 |
| 0x13 | Suwako | 1 |

### Stage IDs

| ID | Stage |
|----|-------|
| 0x00 | Collapsed Hakurei Shrine |
| 0x01 | Forest of Magic |
| 0x02 | Genbu Ravine |
| 0x03 | Youkai Mountain |
| 0x04 | Unidentified Fantastic Object |
| 0x05 | Bhava-agra |
| 0x0A | Hakurei Shrine |
| 0x0B | Kirisame Magic Shop |
| 0x0C | Scarlet Devil Mansion Clock Tower |
| 0x0D | Forest of Dolls |
| 0x0E | Scarlet Devil Mansion Library |
| 0x0F | Netherworld |
| 0x10 | Scarlet Devil Mansion Lobby |
| 0x11 | Hakugyokurou Snow Garden |
| 0x12 | Bamboo Forest of the Lost |
| 0x1E | Misty Lake |
| 0x1F | Moriya Shrine |
| 0x20 | Underground Geyser Center Entrance |
| 0x21 | Underground Geyser Center Passage |
| 0x22 | Fusion Reactor Core |

## References

- [Touhou 12.3 Protocol Documentation](https://github.com/delthas/touhou-protocol-docs) - Official protocol docs by delthas
- [非想天则REP文件结构解析](https://rinkastone.com/2022/01/10/archives/109) - Detailed .rep file format analysis by Rinkastone
- [Deck Extracting Wiki](https://hisouten.koumakan.jp/wiki/Deck_Extracting) - Card, character, stage, and BGM value tables

## License

This project is provided as-is for educational and personal use. Please respect the Touhou 12.3 community guidelines when using this tool.

## Acknowledgments

- Protocol documentation by [delthas](https://github.com/delthas/touhou-protocol-docs)
- REP file format analysis by [Rinkastone](https://rinkastone.com/)
- Touhou 12.3 (Hisoutensoku) by Twilight Frontier and Team Shanghai Alice

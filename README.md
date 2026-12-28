# TH123 Replay Recorder

Record Touhou 12.3 matches and relay them to spectators. The default network
implementation is the Linux C++ core from SokuLobbies revision
`b390454662ba9b7e3811929b9fb97e8d7c863458`. Python discovers matches via Konni
or accepts a direct target. Each worker starts one native process, sends its
configuration over private Unix sockets and consumes the lobby replay events.

The files in `native/` include the original UDP core, archive reader, replay
assembler and MIT license. The controller keeps the core alive across rematches.
The storage adapter writes the lobby serializer's bytes to standalone files.
The standalone service does not publish listings, run lobby moderation or
apply the lobby server's ZIP retention policy. The Python packet helpers are
for offline inspection and tests. The native core handles all live UDP traffic.

**Only complete matches are saved.** A capture needs both decks, an announced
end and every input pair from frame 1 through that end. A timeout before completion,
a missing frame or conflicting input leaves no replay. Older versions filled gaps
with zero inputs, which could change the outcome during playback.

## Installation

Use Linux with IPv6 sockets, Python 3.9+, a C++17 compiler and zlib headers.
On Windows, install these dependencies in the default WSL2 distribution.
The Windows Python entry point delegates to WSL and converts the output path.
The first run builds `native/SokuSpectatorCore` automatically. The checkout must
be writable and allow execution of the resulting binary.

```bash
# Ubuntu or Debian, including WSL
sudo apt-get update
sudo apt-get install python3 g++ zlib1g-dev
git clone https://github.com/lzusa/th123-replay-recorder.git
cd th123-replay-recorder
python3 replay_recorder.py --help
```

## Usage

```bash
# Discover public games continuously
python3 replay_recorder.py

# One discovery pass with a 5-minute session limit
python3 replay_recorder.py --once --duration 300 --workers 5

# Local lab example. Replace the upstream port and game ID as appropriate.
python3 replay_recorder.py --once --target 127.0.0.1:10800 \
  --game-id 6c7365d9ffc46e488d7ca19231347295 \
  --allow-private-targets --bind 127.0.0.1 --public-ip 127.0.0.1
```

For remote viewers, set **`--public-ip` to an IPv4 address they can reach**.
The default redirect address is loopback. Each session binds three available
UDP ports from the configured range (root, virtual player and leaf), plus
ephemeral upstream sockets. Preserve port numbers through NAT and allow UDP
through the host and WSL firewalls. The verified root address and GUID appear
on stdout. Point the viewer at that root. The core also accepts redirected
children on its upstream sockets. Only enable private targets for trusted labs.

### Command Line Options

| Option | Short | Default | Description |
|--------|-------|---------|-------------|
| `--output` | `-o` | `replays/` | Output directory for replay files |
| `--poll` | `-p` | `30.0` | Poll interval in seconds |
| `--duration` | `-d` | `0` | Seconds per session, including handshake. Zero waits for disconnect |
| `--workers` | `-w` | `30` | Max concurrent connections |
| `--once` | `-1` | - | Discover once, then wait for selected sessions to end |
| `--only-cn` | | - | Only spectate games where both players' country is 'cn' |
| `--target` | | Konni | Direct upstream IPv4:port or [IPv6]:port |
| `--candidate` | | none | Repeat for up to five alternate endpoints with a direct target |
| `--game-id` | | known IDs | Direct target's 16-byte GUID in hexadecimal |
| `--bind` | | 0.0.0.0 | Local IPv4 bind address |
| `--public-ip` | | 127.0.0.1 | IPv4 address used in viewer redirects |
| `--first-port`, `--last-port` | | 5000, 5999 | Inclusive UDP listener range |
| `--trusted-ip` | | none | Repeat for trusted Konni probe addresses only |
| `--map-relay` | | none | IPv6 mapping relay [IPv6]:port |
| `--allow-private-targets` | | off | Permit local targets and redirects with explicit `--target` |

### Environment Variables

| Variable | Description |
|----------|-------------|
| `REPLAY_DEBUG` | Enable debug logging to `../logs/replay_service.log` |

## Output and verification

A typical output path is
`replays/260310_Host(cn)-Client(jp)/260310_104522_Host(remilia)-Client(yuyuko).rep`.
The service writes logs to the `logs` directory next to the project directory.
Set `REPLAY_DEBUG=1` for debug messages.

Run `python3 -m unittest -v` under Linux or WSL. The integration test starts
a real core and local UDP peers, checks upstream redirection, backfill, viewer
requests, capacity and rematches, and verifies the resulting files. No public
game is contacted. Run `python3 check_upstream.py ../SokuLobbies` to compare
the vendored files to the pinned commit, or append `--revision HEAD` to check
for drift against a newer checkout.

## Spectator protocol

Numbers are little-endian unless stated otherwise. Packet tags and file offsets
below are hexadecimal. Native sockaddr fields use IPv4 with a big-endian port.

### Upstream

1. Send `01` (HELLO), two identical 16-byte target addresses and four zero
   bytes. Wait for the single byte `03` (OLLEH). Follow `08` redirects
   with assisted HELLO and PUNCH, or `36 05` IPv6 handoff. The core enforces
   an eight-redirect limit and a 25-second handshake budget per GUID.
2. Send a 65-byte INIT_REQUEST with tag `05`, a 16-byte game ID, four zero
   bytes, a 16-bit length of 40 and 42 zero bytes. Use the supplied game ID
   when available, otherwise try the known IDs in order. INIT_SUCCESS (`06`) is 81 bytes. The two 32-byte
   profile fields begin at decimal offsets 13 and 45. The final four bytes
   hold the SWR flag. Names are NUL-terminated and decoded using UTF-8, GBK
   or CP932, preferring a match with the listing.
3. Every 500 ms send CHAIN (`04` and a 32-bit subtree count) and
   GAME_REPLAY_REQUEST (`0E 0B`, 32-bit word position, 8-bit match ID).
   Both position and ID start at zero. The live position tracks the largest
   accepted position carrying inputs. While archive delivery is active
   (last delivery under two seconds ago), request gaps from the contiguous
   word frontier at most once per 100 ms. A silent parent expires after 6 s.
4. GAME_MATCH (`0D 04`) supplies host then client. Each block contains
   character, skin, deck ID and card count (one byte each), 20 unsigned
   16-bit cards and a simultaneous-input restriction flag. Stage and music
   are one byte each, followed by a 32-bit seed and one-byte match ID.
   One optional trailing byte is accepted. Only characters 0 through 19
   and full decks are supported. Changes to deck IDs alone can reflect score
   updates. Other configuration changes start a new capture even if the ID repeats.

### Downstream

After verification, ordinary root connections redirect to the leaf. Trusted
Konni probes can use the virtual player hop. The core validates the spectator
role and GUID and returns the original 81-byte INIT_SUCCESS. It tracks up to
four children, redirecting overflow to an available child or returning INIT_ERROR.
CHAIN starts at 4 and adds `max(4, child_count) - 1` for each child's advertised
subtree count. It is sent upstream and to children. Inactive children expire
after six seconds. Closing the parent session sends QUIT to the children.

A viewer's seven-byte request is forwarded upstream unchanged. The core keeps
one pending request per child. GAME_MATCH normally answers a changed match ID.
GAME_REPLAY must match the requested ID and cover the requested position in
`[position - word_count, position]`. The wildcard position `0xffffffff` also
accepts a match packet without consuming the pending replay request. Eligible
packets are forwarded byte-for-byte. Score and extension packets follow the
core's own forwarding rules. Archive-only constraints such as full decks and
even word counts do not restrict the relay.

### GAME_REPLAY

`0D 09` is followed by a one-byte compressed length and exactly one complete
zlib stream. The decoder limits output to 256 bytes and rejects trailing data.
The decoded layout is

```text
position:u32  announced_end:u32  match_id:u8  word_count:u8  inputs:u16[word_count]
```

For recording, the count must be even, at most 100 and no larger than the position. There is
no second count byte. Positions and ends are measured in 16-bit words, capped
at 892800 words (two hours at 62 fps). Each pair arrives **client then host**,
newest first. Pair index `i`, starting at zero, belongs to one-based frame
`(position + 1) // 2 - i`. Only the current match is archived.

A nonzero announced end starts finalization. The target includes the packet
position and can grow as later packets arrive. Empty end markers are valid.
Once coverage is complete the archive waits one second for extensions,
including on shutdown. Duplicate inputs must agree during assembly. An incomplete
capture expires after ten seconds without an archive update. The relay continues
through rematches while the parent remains active.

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

The bundled SokuLobbies sources are covered by [their MIT license](native/LICENSE).

This project is provided as-is for educational and personal use. Please respect the Touhou 12.3 community guidelines when using this tool.

## Acknowledgments

- Protocol documentation by [delthas](https://github.com/delthas/touhou-protocol-docs)
- REP file format analysis by [Rinkastone](https://rinkastone.com/)
- Touhou 12.3 (Hisoutensoku) by Twilight Frontier and Team Shanghai Alice

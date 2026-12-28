# TH123 Replay Recorder

[简体中文](#中文使用指南) · [English](#english-guide) · [协议图解 / Illustrated reference](#protocol-atlas) · [Releases](https://github.com/lzusa/th123-replay-recorder/releases/latest)

## 中文使用指南

[安装与启动](#安装与启动) · [命令行参数](#命令行参数) · [观战流程](#观战数据怎样变成录像) · [录像格式](#protocol-atlas)

录制《东方非想天则》网络对战，并把观战数据转发给下游玩家。可自动发现 Konni 上已开战且允许观战的房间，也可以指定上游地址。每个录制任务启动一个大厅原生核心，连接可跨局保留，每局单独生成一个 `.rep`。

**回放保存的是对局配置、随机种子和按键输入。** 把文件复制到游戏的 `replay/` 目录，从 Replay 菜单播放。游戏会重新演算比赛，因此需要兼容的游戏版本、模组和初始状态。录制器只保存双方卡组齐全、已收到结束位置、输入连续且无冲突的对局。缺帧不会补零。

技术部分参考 lzusa 的[《TH123 回放结构与观战协议》](https://lzusaaa.com/4871.html)。文中的原版客户端行为和本项目的实现有些区别。下文用 [原生核心](native/main.cpp) 和 [归档模块](native/spectator_replay_archive.py) 说明录制器的实际行为，配图和字段表见[双语图解](#protocol-atlas)。

### 安装与启动

- **Windows** 从 [Release](https://github.com/lzusa/th123-replay-recorder/releases/latest) 下载 EXE。先在默认 WSL2 发行版中安装下列依赖。EXE 每次启动都会在临时目录中编译核心，输出路径自动转换为 WSL 路径。
- **Linux / WSL** 使用支持 IPv6 套接字的 Linux、Python 3.9+、支持 C++17 的 g++ 和 zlib 开发包。解压源码包或克隆仓库，在项目根目录执行命令。首次运行自动编译，目录需允许写入和执行。

```bash
# Ubuntu / Debian
sudo apt-get update
sudo apt-get install python3 g++ zlib1g-dev

# 持续发现并录制，或只扫描一次，每个连接最多录制 5 分钟
python3 replay_recorder.py
python3 replay_recorder.py --once --duration 300 --workers 5

# 本机测试，替换为实际房间的端口和 game ID
python3 replay_recorder.py --once --target 127.0.0.1:10800 --allow-private-targets --bind 127.0.0.1 --game-id 6c7365d9ffc46e488d7ca19231347295
```

Windows 使用 EXE 时，将命令中的 `python3 replay_recorder.py` 换成对应的可执行文件名，例如 `.\replay_recorder_v0.5.0.exe`。

**开放远程观战**时，把 `--public-ip` 设成观众能访问的 IPv4 地址。默认回环地址仅供本机使用。每个连接需要端口范围内的三个 UDP 监听端口（入口、虚拟玩家、叶节点）和临时上游端口。检查 Windows、WSL 防火墙和 NAT 映射，保持内外端口号一致。验证对局后，控制台显示入口地址和 GUID，观众连接该入口即可。

### 命令行参数

| 参数 | 默认值 | 用途 |
|---|---|---|
| `-o, --output` | `replays/` | 保存目录，按日期和双方名称分组 |
| `-p, --poll` | 30 | 发现房间的间隔，单位秒 |
| `-d, --duration` | 0 | 单个连接的时限，含握手。0 表示等到断开 |
| `-w, --workers` | 30 | 最大并发连接数 |
| `-1, --once` | 关闭 | 只扫描一次，等待已选连接结束 |
| `--only-cn` | 关闭 | 仅发现双方国家代码均为 cn 的房间 |
| `--target` | Konni | 直接连接 `IPv4:端口` 或 `[IPv6]:端口` |
| `--candidate` | 无 | 指定直连的备用地址，可重复，最多五个 |
| `--game-id` | 已知 ID 列表 | 直连使用的 16 字节十六进制 GUID |
| `--bind` | 0.0.0.0 | 本地 IPv4 绑定地址 |
| `--public-ip` | 127.0.0.1 | 下游重定向使用的 IPv4 地址 |
| `--first-port / --last-port` | 5000 / 5999 | UDP 监听范围，含两端 |
| `--trusted-ip` | 无 | 可信 Konni 探测地址，可重复 |
| `--map-relay` | 无 | IPv6 映射中继 `[IPv6]:端口` |
| `--allow-private-targets` | 关闭 | 仅在可信测试环境配合 `--target` 允许私网目标及重定向 |

源码版日志在项目同级的 `logs/` 下，设置 `REPLAY_DEBUG=1` 启用调试日志。在 Linux 或 WSL 中运行 `python3 -m unittest -v` 测试本地上下游和录像输出。运行 `python3 check_upstream.py ../SokuLobbies` 核对固定版本，追加 `--revision HEAD` 可与大厅当前提交比较。

### 观战数据怎样变成录像

1. **发现上游。** 直连时发送 37 字节 HELLO，两个目标地址相同。收到 OLLEH 后初始化。收到 REDIRECT 则联系候选节点，可借原上游发送 PUNCH 协助打洞。支持 IPv6 切换，每个 GUID 最多重定向八次，握手总时限 25 秒。
2. **确认身份。** 65 字节 INIT_REQUEST 的偏移 `0x19` 为 `00`，表示观战。核心接收 81 字节 INIT_SUCCESS。两个 32 字节名称槽从十进制偏移 13、45 开始，按 UTF-8、GBK、CP932 解码，优先匹配房间列表名称。末四字节为 SWR 禁用标志。
3. **取流与转发。** 每 500 毫秒发送 CHAIN 和回放请求，初始位置与局号均为零。验证后，普通入口把观众转到叶节点，可信探测可经过虚拟玩家。每个节点最多四个直接下游，满员时重定向或返回 INIT_ERROR。容量从 4 起算，每个子节点贡献 `max(4, 子节点通告值) - 1`。上下游沉默六秒会超时。
4. **按请求分发。** 每个下游保留一个待处理请求，七字节原包直接转发。局号变化时返回 GAME_MATCH。普通录像响应必须局号匹配且请求位置落在 `[position - word_count, position]` 内。通配位置 `0xffffffff` 收到配置后仍可等待输入。转发保留原始包，归档另行检查完整卡组和成对输入。
5. **归档与换局。** GAME_MATCH 先给出 1P、2P 的角色、颜色、卡组编号、卡数、卡片和同时按键限制，再给出场地、音乐、种子和局号。归档要求角色编号 0–19、每方 20 张卡，允许一个尾随扩展字节。仅卡组编号变化可能是比分更新。其他配置变化会另开录像，即使局号复用也会分开。
6. **解压与收尾。** GAME_REPLAY 的一字节长度必须与后续单个 zlib 流严格相符，解压上限 256 字节。输入字数不超过 100 且不能超过当前位置。归档还要求偶数字数，位置上限 892800 字。结束位置可先于输入到达，补齐后再等一秒接收扩展。十秒无归档更新的残缺录像会丢弃，观战连接仍可继续。

## English guide

[Installation](#installation) · [Usage](#usage) · [Spectator protocol](#spectator-protocol) · [Replay format](#protocol-atlas)

Based on lzusa’s [TH123 replay format and spectator protocol](https://lzusaaa.com/4871.html) (Chinese). The [illustrated reference](#protocol-atlas) below distinguishes observations about the original game from the recorder’s behavior.

To watch a saved match, copy its `.rep` into the game’s `replay/` directory and open the Replay menu. The engine reconstructs the match from its configuration, random seed and recorded inputs. Use a compatible game build and mods.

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
For example, run `.\replay_recorder_v0.5.0.exe --help` in PowerShell. The Windows launcher delegates to WSL and converts the output path. The single-file EXE extracts and compiles its bundled sources on each launch.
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

## Protocol atlas

图解与字段速查 · [原文 / Original article](https://lzusaaa.com/4871.html) · [文件写出 / Serializer](native/spectator_replay_archive.py) · [网络收发 / UDP core](native/main.cpp)

### 文件布局 / Replay file layout

以下为本项目输出的 1.10 系列网络对战录像。偏移从零开始，多字节整数默认小端。头部常量只描述本录制器的输出。

This layout applies to the recorder’s 1.10-style network matches. Offsets are zero-based and multibyte values are little-endian unless noted. Other replay modes can have different headers.

![录像文件布局 / Replay file offsets](docs/th123-replay-diagrams/rep-file-layout.png)

| 偏移 / Offset | 字节 / Bytes | 字段 / Field |
|---|---:|---|
| `0x00` | 14 | `D2 00 00 00 00 00 03 09 06 00 00 01 03 00` |
| `0x0E` | 49 | 1P 玩家块 / Host |
| `0x3F` | 49 | 2P 玩家块 / Client |
| `0x70` | 1 | 固定值 / Constant `03` |
| `0x71` | 1 | 场地 / Stage |
| `0x72` | 1 | 音乐 / Music |
| `0x73` | 4 | 随机种子 / Random seed |
| `0x77` | 4 | 输入字数 N / Number of 16-bit input words |
| `0x7B` | 2 × N | 从旧到新，每帧 1P、2P / Oldest first, host then client |

**长度检查 / Length check** · `file_bytes = 123 + 2 × N`

录制器输出的帧数为 `N / 2`。分析其他来源的 KO 结尾录像时，可能遇到单独的 1P 尾字。保留它的位置，只用完整输入对分析双人帧。VS COM 可能每帧仅有一个输入字。

The recorder writes two words per frame. An external replay ending in a KO may have an unpaired host word. Preserve its position and count only complete pairs for two-player analysis. VS COM may store one word per frame.

![玩家块内部字段 / Player block offsets](docs/th123-replay-diagrams/rep-player-block.png)

| 块内偏移 / Relative offset | 字节 / Bytes | 录制器写入值 / Recorder output |
|---|---:|---|
| `+0x00`, `+0x01` | 1 + 1 | 角色、颜色 / Character, skin |
| `+0x02` | 4 | 卡数 / Card count `20` |
| `+0x06` | 40 | 20 张卡 / 20 × `u16` card IDs |
| `+0x2E` | 1 | 侧别 / Side (`0` = 1P, `1` = 2P) |
| `+0x2F` | 1 | 固定值 / Constant `00` |
| `+0x30` | 1 | 同时按键限制标志 / Simultaneous-input restriction (`0` or `1`) |

网络卡组编号不写入文件。末两字节的写法取自本项目，其他写出器的含义可能不同。
The network deck ID is omitted. The last two bytes describe what this serializer writes, without assuming that all writers interpret them identically.

### 输入字 / Input words

| 位 / Bits | 掩码 / Masks | 动作 / Actions |
|---|---|---|
| 0–3 | `0001 0002 0004 0008` | 上、下、左、右 / Up, down, left, right |
| 4–7 | `0010 0020 0040 0080` | A、B、C、D（擦弹 / graze） |
| 8–9 | `0100 0200` | 切卡、用卡 / Switch card, use card |
| 10–15 | `0400 … 8000` | VS COM 中观察到的功能键 / Observed in VS COM: F7, F6, F5, F3, F2, F1 |

右 + A / Right + A → `0x0008 | 0x0010 = 0x0018` → `18 00`

![两帧在网络和文件中的顺序 / Wire order versus file order](docs/th123-replay-diagrams/replay-input-order.png)

### 两帧解码示例 / Decoding two frames

`position` 与 `announced_end` 以 16 位输入字计数。包内第 `i` 对从 0 开始，对应的帧号从 1 开始。
Positions count 16-bit words. Pair index `i` starts at zero. The corresponding one-based frame is `(position + 1) // 2 - i`.

```text
GAME_REPLAY  UDP
0D 09 14 78 9C 63 61 80 00 26 16 06 06 01 06 0E 20 0B 00 01 12 00 23

zlib → position    end           match  words   frame 2       frame 1
       04 00 00 00 00 00 00 00   02     04      00 00 10 00   08 00 00 00

.rep @ 0x7B  →  00 00 08 00   10 00 00 00
```

第 2 局的这个包有四个输入字，结束位置尚未公布。网络先给较新的帧，每帧先 2P 后 1P。写入时要同时调整帧序和席位顺序。第 1 帧是 2P 按右，第 2 帧是 1P 按 A。

This packet carries four words for match 2, with no end announced. It sends newer frames first and 2P before 1P. Reverse both orders when writing the file. In frame 1 the client presses right. In frame 2 the host presses A.

### 观战时序 / Spectator sequence

![连接、打洞、初始化与回放请求 / Discovery, punching, initialization and playback](docs/th123-replay-diagrams/spectator-udp-sequence.png)

1P 和 2P 表示对战席位；上下游表示观战树中的相邻节点。首位观众也可以成为其他观众的上游。下表长度均为 UDP 载荷字节数。
1P and 2P identify players. Parent and child identify neighboring nodes in the spectator tree. A viewer can become another viewer’s parent. Sizes below count UDP payload bytes.

| 包 / Packet | 字节 / Bytes | 用途 / Purpose |
|---|---:|---|
| `01` HELLO | 37 | 发现或协助打洞 / Discovery or assisted punching |
| `02` PUNCH | 21 | 请求向指定观众回包 / Request a reply to the viewer |
| `03` OLLEH | 1 | 确认可达 / Reachability reply |
| `04` CHAIN | 5 | 通告子树容量 / Advertise subtree capacity |
| `05` INIT_REQUEST | 65 | 本核心发出的观战请求 / Spectator request sent by this core |
| `06` INIT_SUCCESS | 81 | 完整初始化资料 / Full initialization data |
| `07` INIT_ERROR | 5 | 错误码 1 延迟重试 / Retry later on code 1 |
| `08` REDIRECT | 69 | 最多四个 IPv4 候选 / Up to four IPv4 candidates |
| `0B` QUIT | 1 | 断开 / Disconnect |
| `0D 04` GAME_MATCH | 99–100 | 归档接受的完整配置 / Full configuration accepted for archival |
| `0E 0B` GAME_REPLAY_REQUEST | 7 | `position:u32` + `match_id:u8` |
| `0D 09` GAME_REPLAY | 3 + L | `L:u8` + zlib |

**补帧边界 / Backfill boundary**

已收到第 1、2、5、6 帧时，连续输入截止位置为 4，第一个缺字是 5。原文示例 D 用 5 演示缺口。本核心发送连续边界 4，第 2 局的请求是 `0E 0B 04 00 00 00 02`。排查抓包时，区分最新位置、连续边界和第一个缺字。

With frames 1, 2, 5 and 6 available, contiguous coverage ends at word 4. Example D in the article uses the first missing word, 5. The core requests the contiguous boundary, 4, using `0E 0B 04 00 00 00 02` for match 2. The live position can already be 12.

### 模组与排查 / Mods and troubleshooting

| 现象 / Symptom | 检查项 / Checks |
|---|---|
| HELLO 后无回复 / No reply to HELLO | 检查重定向后的目标、NAT 端口和 OLLEH 来源。 / Check the redirected endpoint, mapped port and OLLEH source. |
| 初始化失败 / INIT fails | 对比完整 16 字节 game ID、SWR 联动状态和观战标志。 / Compare all 16 game ID bytes, SWR linkage and spectator role. |
| 收到配置但画面不动 / Match loaded, no progress | 核对局号和请求位置。部分 Giuroll 版本需开战且积累足够输入才开始供流。 / Check match ID and position. Some Giuroll builds wait for battle start and buffered input. |
| 有画面却没有文件 / Playback works, no file | 检查结束位置、双方 20 张卡、缺帧与冲突。 / Check for an announced end, two full decks, gaps and conflicting retransmissions. |

SokuRoll 的对战输入包 `0D 03` 可带延迟字段，不能套用到观战包 `0D 09`。Giuroll 0.6.18 联动 SWR 的样本中，`05 6B` 和 `05 6C` 分别对应 60 和 62 FPS 的初始化请求。单独以 `6B` 开头的 UDP 包不能证明帧率。

SokuRoll delay fields in battle input `0D 03` do not belong in spectator replay `0D 09`. In SWR-linked Giuroll 0.6.18 samples, INIT prefixes `05 6B` and `05 6C` correspond to 60 and 62 FPS. A UDP payload starting with `6B` alone does not establish the frame rate.

### 角色编码 / Character IDs

| ID | 角色 / Character | 特殊颜色 / Special colors |
|---|---|---|
| 0x00 | 博丽灵梦 / Reimu | 1 |
| 0x01 | 雾雨魔理沙 / Marisa | 1 |
| 0x02 | 十六夜咲夜 / Sakuya | 1 |
| 0x03 | 爱丽丝·玛格特洛依德 / Alice | 1 |
| 0x04 | 帕秋莉·诺蕾姬 / Patchouli | 1 |
| 0x05 | 魂魄妖梦 / Youmu | 1 |
| 0x06 | 蕾米莉亚·斯卡蕾特 / Remilia | 2 |
| 0x07 | 西行寺幽幽子 / Yuyuko | 1 |
| 0x08 | 八云紫 / Yukari | 1 (null/black) |
| 0x09 | 伊吹萃香 / Suika | 1 |
| 0x0A | 铃仙·优昙华院·因幡 / Reisen | 1 (null/black) |
| 0x0B | 射命丸文 / Aya | 1 |
| 0x0C | 小野塚小町 / Komachi | 1 |
| 0x0D | 永江衣玖 / Iku | 2 |
| 0x0E | 比那名居天子 / Tenshi | 2 |
| 0x0F | 东风谷早苗 / Sanae | 1 |
| 0x10 | 琪露诺 / Cirno | 2 (null/black) |
| 0x11 | 红美铃 / Meiling | 3 |
| 0x12 | 灵乌路空 / Utsuho | 1 |
| 0x13 | 洩矢诹访子 / Suwako | 1 |

### 场地编码 / Stage IDs

| ID | 场地 / Stage |
|---|---|
| 0x00 | 倒塌的博丽神社 / Collapsed Hakurei Shrine |
| 0x01 | 魔法森林 / Forest of Magic |
| 0x02 | 玄武之泽 / Genbu Ravine |
| 0x03 | 妖怪之山 / Youkai Mountain |
| 0x04 | 玄云海 / Sea of Clouds |
| 0x05 | 有顶天 / Bhava-agra |
| 0x0A | 博丽神社 / Hakurei Shrine |
| 0x0B | 雾雨魔法店 / Kirisame Magic Shop |
| 0x0C | 红魔馆钟楼 / Scarlet Devil Mansion Clock Tower |
| 0x0D | 人偶森林 / Forest of Dolls |
| 0x0E | 红魔馆地下图书馆 / Scarlet Devil Mansion Library |
| 0x0F | 冥界 / Netherworld |
| 0x10 | 红魔馆大堂 / Scarlet Devil Mansion Lobby |
| 0x11 | 白玉楼雪庭 / Hakugyokurou Snow Garden |
| 0x12 | 迷途竹林 / Bamboo Forest of the Lost |
| 0x1E | 雾之湖湖畔 / Misty Lake |
| 0x1F | 守矢神社 / Moriya Shrine |
| 0x20 | 间歇泉入口 / Underground Geyser Center Entrance |
| 0x21 | 间歇泉地下通道 / Underground Geyser Center Passage |
| 0x22 | 聚变反应炉核心 / Fusion Reactor Core |

## 参考资料 / References

- [lzusa《TH123 回放结构与观战协议》](https://lzusaaa.com/4871.html) · 录像分析、协议示例 / Replay analysis and packet examples
- [SokuLobbies b390454](https://github.com/lzusa/SokuLobbies/blob/b390454662ba9b7e3811929b9fb97e8d7c863458/src/Server/TH123_REPLAY_AND_SPECTATING.md) · 图解来源 / Source of the four diagrams
- [Touhou 12.3 Protocol Documentation](https://github.com/delthas/touhou-protocol-docs) - 社区协议文档 / Community protocol notes
- [非想天则REP文件结构解析](https://rinkastone.com/2022/01/10/archives/109) - 文件结构分析 / File format analysis
- [Deck Extracting Wiki](https://hisouten.koumakan.jp/wiki/Deck_Extracting) - 卡片、角色、场地与音乐 / Card, character, stage and music IDs

## 许可 / License

大厅源码与配图沿用 [MIT 许可](native/LICENSE)。请遵守游戏社区规范，仅用于学习和个人用途。

The bundled SokuLobbies sources are covered by [their MIT license](native/LICENSE).

This project is provided as-is for educational and personal use. Please respect the Touhou 12.3 community guidelines when using this tool.

## 致谢 / Acknowledgments

- 协议文档 / Protocol documentation by [delthas](https://github.com/delthas/touhou-protocol-docs)
- 回放格式分析 / REP file format analysis by [Rinkastone](https://rinkastone.com/)
- 东方非想天则 / Touhou 12.3 (Hisoutensoku) by Twilight Frontier and Team Shanghai Alice

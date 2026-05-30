<div align="center">

```
██████╗ ██╗   ██╗███████╗██╗  ██╗ ██████╗ ██████╗ 
██╔══██╗██║   ██║██╔════╝██║  ██║██╔═══██╗██╔══██╗
██████╔╝██║   ██║███████╗███████║██║   ██║██████╔╝
██╔══██╗██║   ██║╚════██║██╔══██║██║▄▄ ██║██╔═══╝ 
██║  ██║╚██████╔╝███████║██║  ██║╚██████╔╝██║     
╚═╝  ╚═╝ ╚═════╝ ╚══════╝╚═╝  ╚═╝ ╚══▀▀═╝ ╚═╝     
```

# ScreenShare Server

**Local network screen streaming — browser-based, zero latency, multi-client**

![Python](https://img.shields.io/badge/Python-3.10%2B-blue?style=flat-square&logo=python)
![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20Linux%20%7C%20macOS-lightgrey?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)
![Author](https://img.shields.io/badge/Author-Rushqp-cyan?style=flat-square)

</div>

---

## Overview

ScreenShare Server streams your screen over a local network. Clients connect using any browser — no software installation required. Built on WebSocket broadcast architecture for low latency with up to 15+ simultaneous clients.

- Live screen sharing over WebSocket
- Up to 15+ clients simultaneously
- Multi-monitor support — share one, several, or all
- Full TUI menu with live dashboard
- Auto-reconnect on client disconnect

---

## Architecture

```
┌─────────────────────────────────────────────────┐
│                  server.py                      │
│                                                 │
│  ┌──────────────────────────────────────────┐   │
│  │  AsyncIO Event Loop (single thread)      │   │
│  │                                          │   │
│  │  ┌──────────────┐  ┌──────────────────┐  │   │
│  │  │ Capture Loop │  │  WebSocket Server │  │   │
│  │  │ (executor)   │→→│  ws_handler ×N   │  │   │
│  │  └──────────────┘  └──────────────────┘  │   │
│  └──────────────────────────────────────────┘   │
│                                                 │
│  ┌──────────────────────────────────────────┐   │
│  │  HTTP Thread (separate)                  │   │
│  │  ThreadedHTTPServer → serves HTML page   │   │
│  └──────────────────────────────────────────┘   │
└─────────────────────────────────────────────────┘
         ↓ WebSocket (port 8081)
┌────────────────────┐
│  Browser Clients   │
│  (port 8080)       │
└────────────────────┘
```

- Screen capture runs in `run_in_executor` — never blocks the event loop
- Each client gets a dedicated `asyncio.Queue` — broadcast without race conditions
- `WindowsSelectorEventLoopPolicy` applied on Windows to prevent ProactorEventLoop issues
- HTTP server runs in a completely separate thread — no asyncio interference

---

## Requirements

- Python **3.10** or higher
- pip

---

## Installation

```bash
pip install -r requirements.txt
```

Dependencies install automatically on first run if missing.

---

## Usage

```bash
python server.py
```

### Menu

| Key | Action |
|-----|--------|
| `S` | Start server |
| `X` | Stop server |
| `M` | Monitor selection |
| `Q` | JPEG quality (10–95%) |
| `F` | Target FPS (1–60) |
| `P` | Port settings |
| `D` | Live dashboard |
| `C` | Quit |

### Connecting a Client

After starting the server, open a browser on any device in the network:

```
http://<server-ip>:8080
```

Example:
```
http://192.168.1.10:8080
```

- Image appears immediately on connect
- Clients can join or leave at any time
- Browser reconnects automatically if disconnected

---

## Live Dashboard

Press `D` from the menu to open the real-time dashboard:

```
┌──────────────────────────────────────────────────────────────┐
│  ScreenShare  ● RUNNING  http://192.168.1.10:8080  ⏱ 00:05:23 │
├─────────────────────────┬────────────────────────────────────┤
│  📊 Stats               │  📋 Log                            │
│  FPS (actual)   14.8/15 │  10:23:01  CONN  192.168.1.101     │
│  Quality        60%     │  10:23:05  CONN  192.168.1.102     │
│  Frames sent    4,432   │  10:24:11  DISC  192.168.1.101     │
│  Data sent      128 MB  │                                    │
│  WS clients     3       ├────────────────────────────────────┤
├─────────────────────────┤  🖥  Monitors                      │
│  👥 Clients (3)         │  ALL  2560×1440   0,0     ●        │
│  192.168.1.101  ...     │  #1   1920×1080   0,0     ●        │
│  192.168.1.102  ...     │  #2    640×480  1920,0    ○        │
└─────────────────────────┴────────────────────────────────────┘
```

---

## Monitor Selection

```
#0  = All monitors combined (virtual screen)
#1  = First monitor
#2  = Second monitor
```

- Enter `0` or leave blank → all monitors
- Enter `1` → first monitor only
- Enter `1,2` → first and second side by side

---

## Recommended Settings

| Scenario | Quality | FPS |
|----------|---------|-----|
| Weak network / WiFi | 40–50% | 10 |
| Standard LAN | 60% | 15 |
| Gigabit LAN | 80% | 30 |
| Slides / static content | 85% | 5 |

---

## Dependencies

| Package | Purpose |
|---------|---------|
| `mss` | Screen capture — fastest method in Python |
| `Pillow` | Image conversion and JPEG encoding |
| `websockets` | Async-native WebSocket server |
| `rich` | TUI interface and live dashboard |

---

## Project Structure

```
screenshare-server/
├── server.py          # Main server — single file, all logic here
├── requirements.txt   # Python dependencies
├── .gitignore
└── README.md
```

---

## License

MIT License — free for personal and commercial use.

---

<div align="center">
Made with ❤️ by <b>Rushqp</b>
</div>

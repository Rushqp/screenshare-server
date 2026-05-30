#!/usr/bin/env python3
"""
ScreenShare Server — Local Network Screen Streaming
Architecture: single asyncio event loop owns WS + capture
              ThreadingHTTPServer runs in its own thread (no asyncio)
"""

import asyncio
import io
import os
import socket
import sys
import time
import threading
from collections import deque
from datetime import datetime
from http.server import BaseHTTPRequestHandler, HTTPServer
from socketserver import ThreadingMixIn
from typing import Dict, List, Optional, Set
import concurrent.futures

def _ensure(pkg, imp=None):
    try: __import__(imp or pkg)
    except ImportError:
        os.system(f"pip install {pkg} --break-system-packages -q")

_ensure("mss"); _ensure("Pillow","PIL"); _ensure("websockets"); _ensure("rich")

import mss
from PIL import Image
import websockets
from websockets.server import serve as ws_serve
from rich import box
from rich.align import Align
from rich.console import Console
from rich.layout import Layout
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

console = Console()

# ════════════════════════════════════════════════
#  State
# ════════════════════════════════════════════════

class ServerState:
    def __init__(self):
        self.running          = False
        self.port             = 8080
        self.ws_port          = 8081
        self.quality          = 60
        self.fps_target       = 15
        self.selected_monitors: list = []

        self.clients: Dict[str, dict] = {}
        self.logs: deque = deque(maxlen=200)

        self.frame_count  = 0
        self.bytes_sent   = 0
        self.start_time: Optional[float] = None
        self.actual_fps   = 0.0

        self.lock = threading.Lock()
        self.current_frame: Optional[bytes] = None

        # asyncio-side: set of queues, one per WS client
        self.client_queues: Set[asyncio.Queue] = set()

        self.http_server: Optional[HTTPServer] = None
        # the running asyncio event loop (set when loop starts)
        self.loop: Optional[asyncio.AbstractEventLoop] = None

state = ServerState()

# ════════════════════════════════════════════════
#  Helpers
# ════════════════════════════════════════════════

def get_local_ip() -> str:
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80)); ip = s.getsockname()[0]; s.close(); return ip
    except Exception: return "127.0.0.1"

def get_monitors() -> list:
    with mss.MSS() as sct: return list(sct.monitors)

def log(msg: str, level: str = "INFO"):
    ts = datetime.now().strftime("%H:%M:%S")
    colors = {"INFO":"cyan","WARN":"yellow","ERROR":"red",
              "CONN":"green","DISC":"red","OK":"bright_green"}
    with state.lock:
        state.logs.append({"time":ts,"level":level,"msg":msg,
                           "color":colors.get(level,"white")})

def fmt_bytes(n: int) -> str:
    for u in ("B","KB","MB","GB"):
        if n < 1024: return f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.1f} TB"

# ════════════════════════════════════════════════
#  Screen capture  (blocking — runs in executor)
# ════════════════════════════════════════════════

def capture_frame_sync() -> Optional[bytes]:
    """Blocking capture — must be called via run_in_executor."""
    try:
        monitors = get_monitors()
        sel = state.selected_monitors
        with mss.MSS() as sct:
            if not sel:
                img = sct.grab(monitors[0])
                pil = Image.frombytes("RGB", img.size, img.bgra, "raw", "BGRX")
            elif len(sel) == 1:
                img = sct.grab(monitors[sel[0]])
                pil = Image.frombytes("RGB", img.size, img.bgra, "raw", "BGRX")
            else:
                parts = []
                for i in sel:
                    if i < len(monitors):
                        g = sct.grab(monitors[i])
                        parts.append(Image.frombytes("RGB", g.size, g.bgra, "raw", "BGRX"))
                if not parts: return None
                w = sum(p.width for p in parts)
                pil = Image.new("RGB", (w, max(p.height for p in parts)))
                x = 0
                for p in parts: pil.paste(p,(x,0)); x += p.width
        buf = io.BytesIO()
        pil.save(buf, format="JPEG", quality=state.quality, optimize=False)
        return buf.getvalue()
    except Exception as e:
        log(f"Capture error: {e}", "ERROR")
        return None

# ════════════════════════════════════════════════
#  Async capture loop  (runs inside event loop)
# ════════════════════════════════════════════════

async def capture_loop():
    """Captures frames in executor, broadcasts to all client queues."""
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="capture")
    loop = asyncio.get_running_loop()

    fps_frames = 0
    fps_start  = time.monotonic()
    interval   = 1.0 / state.fps_target

    while state.running:
        t0 = loop.time()

        # run blocking capture in thread pool — never blocks event loop
        frame = await loop.run_in_executor(executor, capture_frame_sync)

        if frame:
            with state.lock:
                state.current_frame = frame
                state.frame_count  += 1
                state.bytes_sent   += len(frame)
            # broadcast to all connected clients
            for q in list(state.client_queues):
                if not q.full():
                    try: q.put_nowait(frame)
                    except asyncio.QueueFull: pass

            fps_frames += 1
            now = time.monotonic()
            if now - fps_start >= 1.0:
                state.actual_fps = fps_frames / (now - fps_start)
                fps_frames = 0
                fps_start  = now

        elapsed = loop.time() - t0
        sleep   = max(0.0, interval - elapsed)
        if sleep > 0:
            await asyncio.sleep(sleep)

    executor.shutdown(wait=False)

# ════════════════════════════════════════════════
#  WebSocket handler
# ════════════════════════════════════════════════

async def ws_handler(websocket):
    client_ip = websocket.remote_address[0]
    queue: asyncio.Queue = asyncio.Queue(maxsize=3)

    with state.lock:
        state.client_queues.add(queue)
        state.clients[client_ip] = {
            "ip": client_ip,
            "connected_at": datetime.now().strftime("%H:%M:%S"),
            "frames": 0,
            "last_seen": time.time(),
        }
    log(f"WS connected: {client_ip}", "CONN")

    # send snapshot immediately so browser doesn't show black
    snap = state.current_frame
    if snap:
        try: await websocket.send(snap)
        except Exception: pass

    try:
        while state.running:
            try:
                frame = await asyncio.wait_for(queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                # send a ping-like check so we detect dead connections
                try: await asyncio.wait_for(websocket.ping(), timeout=2.0)
                except Exception: break
                continue
            try:
                await websocket.send(frame)
                with state.lock:
                    if client_ip in state.clients:
                        state.clients[client_ip]["frames"]   += 1
                        state.clients[client_ip]["last_seen"] = time.time()
            except Exception:
                break
    except Exception:
        pass
    finally:
        with state.lock:
            state.client_queues.discard(queue)
            state.clients.pop(client_ip, None)
        log(f"WS disconnected: {client_ip}", "DISC")

# ════════════════════════════════════════════════
#  HTML page
# ════════════════════════════════════════════════

HTML_PAGE = """<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<title>ScreenShare Live</title>
<style>
  *{margin:0;padding:0;box-sizing:border-box}
  html,body{width:100%;height:100%;overflow:hidden;background:#0a0a0a;
            font-family:'Segoe UI',sans-serif;color:#e0e0e0}
  body{display:flex;flex-direction:column;align-items:center}
  #bar{flex-shrink:0;display:flex;align-items:center;gap:14px;
       padding:5px 14px;width:100%;border-bottom:1px solid #1a1a1a}
  #bar h1{font-size:.9rem;color:#4ade80;letter-spacing:.12em;text-transform:uppercase}
  #info{font-size:.72rem;color:#666;margin-left:auto}
  #dot{display:inline-block;width:7px;height:7px;border-radius:50%;
       background:#4ade80;margin-right:6px;animation:pulse 1.5s infinite}
  @keyframes pulse{0%,100%{opacity:1}50%{opacity:.3}}
  #wrap{flex:1;display:flex;align-items:center;justify-content:center;
        width:100%;overflow:hidden}
  #screen{display:block;max-width:100%;max-height:100%;object-fit:contain}
</style>
</head>
<body>
<div id="bar">
  <span id="dot"></span>
  <h1>ScreenShare</h1>
  <div id="info">Connecting...</div>
</div>
<div id="wrap"><img id="screen" alt=""></div>
<script>
const img=document.getElementById('screen'),
      info=document.getElementById('info'),
      dot=document.getElementById('dot');
const WS_PORT=__WS_PORT__;
let ws,retries=0,frames=0,t0=Date.now();

function connect(){
  ws=new WebSocket('ws://'+location.hostname+':'+WS_PORT);
  ws.binaryType='blob';
  ws.onopen=()=>{retries=0;dot.style.background='#4ade80';info.textContent='Connected';};
  ws.onmessage=e=>{
    const url=URL.createObjectURL(e.data);
    img.onload=()=>URL.revokeObjectURL(url);
    img.src=url;
    if(++frames%30===0){
      const fps=(frames/(Date.now()-t0)*1000).toFixed(1);
      info.textContent=fps+' fps · '+img.naturalWidth+'×'+img.naturalHeight;
    }
  };
  ws.onclose=()=>{
    dot.style.background='#f87171';
    info.textContent='Reconnecting ('+(++retries)+')...';
    setTimeout(connect,Math.min(retries*400,3000));
  };
  ws.onerror=()=>ws.close();
}
connect();
</script>
</body>
</html>"""

# ════════════════════════════════════════════════
#  HTTP server  (pure threading, NO asyncio)
# ════════════════════════════════════════════════

class StreamHandler(BaseHTTPRequestHandler):
    def log_message(self,*a): pass
    def handle(self):
        try: super().handle()
        except (ConnectionAbortedError,ConnectionResetError,BrokenPipeError): pass

    def do_GET(self):
        if self.path=="/":
            html=HTML_PAGE.replace("__WS_PORT__",str(state.ws_port)).encode()
            self.send_response(200)
            self.send_header("Content-Type","text/html;charset=utf-8")
            self.send_header("Cache-Control","no-cache")
            self.end_headers()
            self.wfile.write(html)
        else:
            self.send_error(404)

class ThreadedHTTPServer(ThreadingMixIn,HTTPServer):
    daemon_threads=True
    allow_reuse_address=True

def http_thread_func():
    srv=ThreadedHTTPServer(("0.0.0.0",state.port),StreamHandler)
    srv.timeout=1.0
    state.http_server=srv
    log(f"HTTP ready on port {state.port}","OK")
    while state.running:
        srv.handle_request()
    srv.server_close()
    state.http_server=None

# ════════════════════════════════════════════════
#  Main async entrypoint
# ════════════════════════════════════════════════

async def async_main():
    """Runs WS server + capture loop together in one event loop."""
    state.loop = asyncio.get_running_loop()
    log(f"WS  ready on port {state.ws_port}","OK")

    async with ws_serve(
        ws_handler,
        "0.0.0.0",
        state.ws_port,
        ping_interval=20,
        ping_timeout=10,
    ):
        await capture_loop()  # exits when state.running = False

def server_thread_func():
    """Dedicated thread that owns the asyncio event loop."""
    # Windows needs this policy for proper socket handling
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())
    asyncio.run(async_main())

# ════════════════════════════════════════════════
#  Start / Stop
# ════════════════════════════════════════════════

def start_server():
    if state.running:
        return False
    state.running    = True
    state.start_time = time.time()
    state.frame_count = 0
    state.bytes_sent  = 0

    # HTTP in its own thread
    threading.Thread(target=http_thread_func,  daemon=True, name="HTTP").start()
    # asyncio event loop (WS + capture) in its own thread
    threading.Thread(target=server_thread_func, daemon=True, name="AsyncLoop").start()

    ip = get_local_ip()
    log(f"Server → http://{ip}:{state.port}","OK")
    return True

def stop_server():
    if not state.running: return
    state.running = False
    log("Server stopped","WARN")

# ════════════════════════════════════════════════
#  TUI Dashboard
# ════════════════════════════════════════════════

def build_dashboard() -> Layout:
    ip = get_local_ip()
    up = int(time.time()-state.start_time) if state.start_time else 0
    uptime = f"{up//3600:02d}:{(up%3600)//60:02d}:{up%60:02d}"

    layout = Layout()
    layout.split_column(
        Layout(name="header",size=3),
        Layout(name="body"),
        Layout(name="footer",size=3),
    )
    layout["body"].split_row(Layout(name="left"),Layout(name="right"))
    layout["body"]["left"].split_column(Layout(name="stats"),Layout(name="clients"))
    layout["body"]["right"].split_column(Layout(name="logs"),Layout(name="monitors"))

    status = "[bold green]● RUNNING[/]" if state.running else "[bold red]● STOPPED[/]"
    hdr = Text.assemble(("  ScreenShare  ","bold white on #1a1a2e"),
                        (f"  {status}  ",""),
                        (f"http://{ip}:{state.port}","bold cyan"),
                        (f"   ⏱ {uptime}","yellow"))
    layout["header"].update(Panel(Align.center(hdr),style="#1a1a2e",border_style="bright_blue"))

    # stats
    st=Table.grid(padding=(0,2))
    st.add_column(style="dim",width=16); st.add_column(style="bold")
    with state.lock: cc=len(state.client_queues)
    interval = 1.0/max(state.fps_target,1)
    st.add_row("FPS (actual)", f"[green]{state.actual_fps:.1f}[/] / [dim]{state.fps_target}[/]")
    st.add_row("Quality",      f"{state.quality}%")
    st.add_row("Frames sent",  f"{state.frame_count:,}")
    st.add_row("Data sent",    fmt_bytes(state.bytes_sent))
    st.add_row("WS clients",   str(cc))
    st.add_row("HTTP port",    str(state.port))
    st.add_row("WS port",      str(state.ws_port))
    mon_s="All" if not state.selected_monitors else ",".join(f"#{m}" for m in state.selected_monitors)
    st.add_row("Monitors",     mon_s)
    layout["stats"].update(Panel(st,title="[bold]📊 Stats[/]",border_style="blue"))

    # clients
    ct=Table(box=box.SIMPLE_HEAVY,show_header=True,header_style="bold magenta",expand=True)
    ct.add_column("IP"); ct.add_column("Since"); ct.add_column("Frames",justify="right"); ct.add_column("Idle")
    with state.lock: cli=dict(state.clients)
    if cli:
        for info in cli.values():
            idle=int(time.time()-info.get("last_seen",time.time()))
            ct.add_row(info["ip"],info["connected_at"],str(info.get("frames",0)),f"{idle}s")
    else:
        ct.add_row("[dim]No clients[/]","","","")
    layout["clients"].update(Panel(ct,title=f"[bold]👥 Clients ({len(cli)})[/]",border_style="magenta"))

    # logs
    lt=Table(box=box.SIMPLE,show_header=False,expand=True,padding=(0,1))
    lt.add_column(style="dim",width=8); lt.add_column(width=5); lt.add_column()
    with state.lock: recent=list(state.logs)[-18:]
    for e in recent:
        lt.add_row(e["time"],f"[{e['color']}]{e['level']}[/]",e["msg"])
    layout["logs"].update(Panel(lt,title="[bold]📋 Log[/]",border_style="green"))

    # monitors
    mt=Table(box=box.SIMPLE,show_header=True,header_style="bold yellow",expand=True)
    mt.add_column("#"); mt.add_column("Resolution"); mt.add_column("Pos"); mt.add_column("✓")
    for i,m in enumerate(get_monitors()):
        active=(not state.selected_monitors) or (i in state.selected_monitors)
        mt.add_row("[dim]ALL[/]" if i==0 else str(i),
                   f"{m['width']}×{m['height']}",f"{m['left']},{m['top']}",
                   "[green]●[/]" if active else "[dim]○[/]")
    layout["monitors"].update(Panel(mt,title="[bold]🖥 Monitors[/]",border_style="yellow"))

    ft=Text.assemble(
        (" [S]tart ","on green black"),("  ",""),
        (" [X]Stop ","on red white"),("  ",""),
        (" [M]onitor ","on blue white"),("  ",""),
        (" [Q]uality ","on yellow black"),("  ",""),
        (" [F]PS ","on magenta white"),("  ",""),
        (" [P]ort ","on cyan black"),("  ",""),
        (" [D]ashboard ","on #444 white"),("  ",""),
        (" Ctrl+C = menu ","dim"),
    )
    layout["footer"].update(Panel(Align.center(ft),border_style="bright_blue"))
    return layout

def run_dashboard():
    os.system("cls" if os.name=="nt" else "clear")
    try:
        with Live(build_dashboard(),refresh_per_second=2,screen=False) as live:
            while True:
                live.update(build_dashboard())
                time.sleep(0.5)
    except KeyboardInterrupt:
        pass
    os.system("cls" if os.name=="nt" else "clear")

# ════════════════════════════════════════════════
#  Menus
# ════════════════════════════════════════════════

def clear(): os.system("cls" if os.name=="nt" else "clear")

def monitor_menu():
    clear()
    mons=get_monitors()
    console.print(Panel("[bold yellow]Monitor Selection[/]",border_style="yellow"))
    console.print("\n  [dim]#0 = All monitors combined[/]")
    for i,m in enumerate(mons[1:],1):
        console.print(f"  [cyan]#{i}[/]  {m['width']}×{m['height']} @ ({m['left']},{m['top']})")
    console.print("\n  Comma-separated numbers, or [bold]0[/]/blank = all\n")
    raw=console.input("  [bold cyan]Choice → [/]").strip()
    if not raw or raw=="0":
        state.selected_monitors=[]
        log("Monitor: All","INFO")
    else:
        nums=[]
        for p in raw.split(","):
            try:
                n=int(p.strip())
                if 1<=n<len(mons): nums.append(n)
            except ValueError: pass
        state.selected_monitors=nums
        log(f"Monitors: {nums}","INFO")

def quality_menu():
    clear()
    console.print(Panel(f"[bold]JPEG Quality[/]  current: [yellow]{state.quality}%[/]",border_style="blue"))
    raw=console.input("\n  New value 10–95 → ").strip()
    try:
        v=int(raw)
        if 10<=v<=95: state.quality=v; log(f"Quality → {v}%","INFO")
        else: log("Out of range","WARN")
    except ValueError: log("Invalid","WARN")

def fps_menu():
    clear()
    console.print(Panel(f"[bold]Target FPS[/]  current: [yellow]{state.fps_target}[/]",border_style="magenta"))
    raw=console.input("\n  New value 1–60 → ").strip()
    try:
        v=int(raw)
        if 1<=v<=60: state.fps_target=v; log(f"FPS → {v}","INFO")
        else: log("Out of range","WARN")
    except ValueError: log("Invalid","WARN")

def port_menu():
    clear()
    console.print(Panel(f"[bold]Ports[/]  HTTP:[yellow]{state.port}[/]  WS:[yellow]{state.ws_port}[/]",border_style="cyan"))
    if state.running:
        console.print("  [yellow]⚠ Stop server first.[/]"); time.sleep(1.5); return
    h=console.input(f"\n  HTTP [{state.port}] → ").strip()
    w=console.input(f"  WS   [{state.ws_port}] → ").strip()
    if h:
        try: state.port=int(h); log(f"HTTP port → {state.port}","INFO")
        except ValueError: pass
    if w:
        try: state.ws_port=int(w); log(f"WS port → {state.ws_port}","INFO")
        except ValueError: pass

def main_menu() -> str:
    clear()
    status="[green]RUNNING[/]" if state.running else "[red]STOPPED[/]"
    console.print()
    console.print(Align.center(Text.assemble(
        ("██████╗ ██╗   ██╗███████╗██╗  ██╗ ██████╗ ██████╗ \n", "bold cyan"),
        ("██╔══██╗██║   ██║██╔════╝██║  ██║██╔═══██╗██╔══██╗\n", "bold cyan"),
        ("██████╔╝██║   ██║███████╗███████║██║   ██║██████╔╝\n", "bold cyan"),
        ("██╔══██╗██║   ██║╚════██║██╔══██║██║▄▄ ██║██╔═══╝ \n", "bold cyan"),
        ("██║  ██║╚██████╔╝███████║██║  ██║╚██████╔╝██║     \n", "bold bright_cyan"),
        ("╚═╝  ╚═╝ ╚═════╝ ╚══════╝╚═╝  ╚═╝ ╚══▀▀═╝ ╚═╝     \n", "bold bright_cyan"),
    )))
    console.print(Panel(Align.center(Text.assemble(
        ("🖥  ScreenShare Server\n","bold white"),
        ("Local Network Screen Streaming\n","dim"),
        (f"Status: {status}",""),
    )),border_style="bright_blue",width=52))
    console.print()
    for k,v in [("S","Start Server"),("X","Stop Server"),("M","Monitor Selection"),
                ("Q","JPEG Quality"),("F","Target FPS"),("P","Port Settings"),
                ("D","Live Dashboard"),("C","Quit")]:
        console.print(f"  [bold cyan][{k}][/]  {v}")
    console.print()
    return console.input("  [bold]Choice → [/]").strip().lower()

# ════════════════════════════════════════════════
#  Entry point
# ════════════════════════════════════════════════

def main():
    log("Initialized","INFO")
    log(f"IP: {get_local_ip()}","INFO")
    while True:
        choice=main_menu()

        if choice=="s":
            if state.running:
                console.print("\n  [yellow]⚠ Already running.[/]"); time.sleep(1)
            else:
                console.print("\n  [dim]Starting...[/]")
                start_server()
                time.sleep(0.5)  # let threads spin up
                console.print(f"  [green]✓ http://{get_local_ip()}:{state.port}[/]")
                console.print("  [dim]Press Enter...[/]"); input()

        elif choice=="x":
            stop_server(); console.print("\n  [red]Stopped.[/]"); time.sleep(1)

        elif choice=="m":
            monitor_menu(); console.print("\n  [dim]Press Enter...[/]"); input()

        elif choice=="q":
            quality_menu(); console.print("\n  [dim]Press Enter...[/]"); input()

        elif choice=="f":
            fps_menu(); console.print("\n  [dim]Press Enter...[/]"); input()

        elif choice=="p":
            port_menu(); console.print("\n  [dim]Press Enter...[/]"); input()

        elif choice=="d":
            if not state.running:
                console.print("\n  [yellow]Start server first.[/]"); time.sleep(1.2)
            else:
                run_dashboard()

        elif choice=="c":
            stop_server(); console.print("\n  [dim]Bye.[/]\n"); sys.exit(0)

if __name__=="__main__":
    try: main()
    except KeyboardInterrupt:
        stop_server(); console.print("\n\n  [dim]Exited.[/]\n"); sys.exit(0)

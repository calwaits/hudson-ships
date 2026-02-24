#!/usr/bin/env python3
"""
Hudson River Ship Tracker — WebSocket Proxy
Bridges AISStream.io (Python, no Origin restriction) → browser (localhost WebSocket).

Usage:
    python3 server.py <your-aisstream-api-key>

Then open:
    http://localhost:8080
"""

import asyncio
import json
import os
import sys
import threading
from http.server import HTTPServer, SimpleHTTPRequestHandler

import websockets

AISSTREAM_URL = "wss://stream.aisstream.io/v0/stream"
WS_PORT       = 8765
HTTP_PORT     = 8080

# Default bounding box — replaced immediately when the browser connects
# and sends its home location + radius.
DEFAULT_BBOX = [[[42.25, -73.90], [42.52, -73.63]]]


def main():
    if len(sys.argv) < 2:
        print("Usage: python3 server.py <your-aisstream-api-key>")
        print("Get a free key at https://aisstream.io")
        sys.exit(1)
    api_key = sys.argv[1].strip()
    print(f"Starting Hudson Ship Tracker…")
    asyncio.run(run(api_key))


async def run(api_key):
    browser_clients = set()
    state      = {'bbox': DEFAULT_BBOX}   # updated by browser messages
    bbox_event = asyncio.Event()          # set when bbox changes

    # ── AISStream client: connect and forward to all browsers ────────────────
    async def aisstream_loop():
        while True:
            bbox_event.clear()
            reconnect_delay = 10
            try:
                print("Connecting to AISStream.io…")
                async with websockets.connect(AISSTREAM_URL) as ais_ws:
                    await ais_ws.send(json.dumps({
                        "APIKey":             api_key,
                        "BoundingBoxes":      state['bbox'],
                        "FilterMessageTypes": ["PositionReport", "ShipStaticData"],
                    }))
                    print("✓ Connected to AISStream.io — receiving vessel data")

                    # When the browser sends a new bbox, close this connection
                    # so the outer loop immediately reconnects with the new one.
                    async def close_on_bbox_change():
                        await bbox_event.wait()
                        await ais_ws.close()

                    close_task = asyncio.create_task(close_on_bbox_change())
                    try:
                        async for msg in ais_ws:
                            if browser_clients:
                                if isinstance(msg, bytes):
                                    msg = msg.decode('utf-8')
                                websockets.broadcast(browser_clients, msg)
                    finally:
                        close_task.cancel()

                    if bbox_event.is_set():
                        reconnect_delay = 0
                        print("BBox updated — reconnecting to AISStream immediately")

            except Exception as e:
                if not bbox_event.is_set():
                    print(f"AISStream error: {e!r} — reconnecting in {reconnect_delay} s")
                await asyncio.sleep(reconnect_delay)

    # ── Local WebSocket handler for browsers ─────────────────────────────────
    async def browser_handler(ws):
        browser_clients.add(ws)
        print(f"Browser connected ({len(browser_clients)} open)")
        try:
            async for raw in ws:
                try:
                    data = json.loads(raw)
                    if data.get('type') == 'setBBox':
                        state['bbox'] = data['bbox']
                        bbox_event.set()
                        print(f"BBox updated by browser: {data['bbox']}")
                except Exception as e:
                    print(f"Browser message error: {e}")
        finally:
            browser_clients.discard(ws)
            print(f"Browser disconnected ({len(browser_clients)} open)")

    # ── HTTP server for index.html (runs in a background thread) ─────────────
    base_dir = os.path.dirname(os.path.abspath(__file__))

    class QuietHandler(SimpleHTTPRequestHandler):
        def log_message(self, *_):   # suppress per-request noise
            pass
        def log_error(self, *args):
            pass

    def run_http():
        os.chdir(base_dir)
        httpd = HTTPServer(("localhost", HTTP_PORT), QuietHandler)
        print(f"✓ Serving  http://localhost:{HTTP_PORT}")
        httpd.serve_forever()

    threading.Thread(target=run_http, daemon=True).start()

    # ── Start local WebSocket server, then run AISStream loop ─────────────────
    async with websockets.serve(browser_handler, "localhost", WS_PORT):
        print(f"✓ WebSocket proxy on ws://localhost:{WS_PORT}")
        print("─" * 50)
        print(f"Open your browser at  http://localhost:{HTTP_PORT}")
        print("Press Ctrl-C to stop.")
        print("─" * 50)
        await aisstream_loop()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")

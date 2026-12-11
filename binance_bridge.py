#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Binance Futures USDⓈ-M Bridge - Versión Render (solo WS)
Solo usa WebSocket para obtener precios, evita REST 451.
"""

import os
import json
import time
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import websocket  # websocket-client

# ============================================================
# CONFIG
# ============================================================
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", 8080))
SYMBOLS = ["BTCUSDT", "BNBUSDT"]
# Usar el nuevo endpoint /market (el antiguo /stream dejará de funcionar en abril de 2026)
BINANCE_WS = "wss://fstream.binance.com/market/stream?streams="
RECONNECT_DELAY_SEC = 3.0

lock = threading.Lock()
state = {
    "prices": {},
    "ws_connected": False,
    "last_ws_msg_ts": 0.0,
    "started_at": time.time(),
    "errors": []
}

def log(msg):
    print("[BRIDGE] " + msg, flush=True)

def record_error(msg):
    with lock:
        state["errors"].append({"t": time.time(), "msg": msg})
        state["errors"] = state["errors"][-20:]

# ============================================================
# WEBSOCKET (única fuente de precios)
# ============================================================
def build_ws_streams():
    streams = []
    for sym in SYMBOLS:
        s = sym.lower()
        streams.append(s + "@ticker")
        streams.append(s + "@markPrice@1s")
    return BINANCE_WS + "/".join(streams)

def ws_on_message(ws, message):
    try:
        msg = json.loads(message)
        stream = msg.get("stream", "")
        data = msg.get("data", msg)
        if not stream:
            return
        sym_upper = stream.split("@")[0].upper()
        if sym_upper not in SYMBOLS:
            return
        with lock:
            state["last_ws_msg_ts"] = time.time()
            p = state["prices"].setdefault(sym_upper, {})
            if "@ticker" in stream:
                p["lastPrice"] = float(data.get("c", 0))
                p["priceChangePercent"] = float(data.get("P", 0))
                p["high24h"] = float(data.get("h", 0))
                p["low24h"] = float(data.get("l", 0))
                p["volume24h"] = float(data.get("v", 0))
                p["quoteVolume24h"] = float(data.get("q", 0))
                if "markPrice" not in p:
                    p["markPrice"] = p["lastPrice"]
            elif "@markPrice" in stream:
                p["markPrice"] = float(data.get("p", 0))
                p["fundingRate"] = float(data.get("r", 0))
                p["nextFundingTime"] = int(data.get("T", 0))
                p["indexPrice"] = float(data.get("i", 0))
    except Exception as e:
        record_error("ws_on_message: " + str(e))

def ws_on_open(ws):
    with lock:
        state["ws_connected"] = True
        state["last_ws_msg_ts"] = time.time()
    log("WebSocket conectado")

def ws_on_close(ws, code, reason):
    with lock:
        state["ws_connected"] = False
    log("WebSocket cerrado (code=" + str(code) + ")")

def ws_on_error(ws, err):
    record_error("ws_on_error: " + str(err))

def websocket_thread():
    while True:
        try:
            url = build_ws_streams()
            log("Conectando WS...")
            ws = websocket.WebSocketApp(
                url,
                on_open=ws_on_open,
                on_message=ws_on_message,
                on_close=ws_on_close,
                on_error=ws_on_error,
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            record_error("websocket_thread: " + str(e))
        log("Reconectando en " + str(RECONNECT_DELAY_SEC) + "s...")
        time.sleep(RECONNECT_DELAY_SEC)

# ============================================================
# SERVIDOR HTTP
# ============================================================
class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def _send_json(self, obj, status=200):
        body = json.dumps(obj, separators=(",", ":")).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        try:
            parsed = urlparse(self.path)
            path = parsed.path
            qs = parse_qs(parsed.query)

            if path == "/" or path == "/health":
                with lock:
                    self._send_json({
                        "status": "ok",
                        "uptime": time.time() - state["started_at"],
                        "ws_connected": state["ws_connected"],
                        "last_ws_msg_age": time.time() - state["last_ws_msg_ts"] if state["last_ws_msg_ts"] else None,
                        "symbols": SYMBOLS,
                        "errors": state["errors"][-5:],
                    })
                return

            if path == "/market":
                sym = (qs.get("symbol", [""])[0]).upper()
                if sym not in SYMBOLS:
                    self._send_json({"error": "symbol inválido"}, 400)
                    return
                with lock:
                    self._send_json(state["prices"].get(sym, {}))
                return

            if path == "/all":
                with lock:
                    self._send_json({
                        "prices": state["prices"],
                        "ws_connected": state["ws_connected"],
                    })
                return

            self._send_json({"error": "ruta no encontrada"}, 404)
        except Exception as e:
            record_error("do_GET: " + str(e))
            try:
                self._send_json({"error": str(e)}, 500)
            except Exception:
                pass

# ============================================================
# MAIN
# ============================================================
def main():
    log("=" * 50)
    log("Binance Futures Bridge - Render (solo WS)")
    log("Puerto: " + str(PORT))
    log("Símbolos: " + ", ".join(SYMBOLS))
    log("=" * 50)

    t_ws = threading.Thread(target=websocket_thread, daemon=True)
    t_ws.start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)
    log("Servidor HTTP listo en puerto " + str(PORT))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("Deteniendo...")
        server.shutdown()

if __name__ == "__main__":
    main()

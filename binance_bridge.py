#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Binance Futures USDⓈ-M Bridge - Versión Render
Escucha en 0.0.0.0:$PORT (Render asigna el puerto dinámicamente).
"""

import os
import json
import time
import threading
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import requests
import websocket  # websocket-client

# ============================================================
# CONFIG (Render inyecta PORT)
# ============================================================
HOST = "0.0.0.0"
PORT = int(os.environ.get("PORT", 8080))
SYMBOLS = ["BTCUSDT", "BNBUSDT"]
BINANCE_REST = "https://fapi.binance.com"
BINANCE_WS = "wss://fstream.binance.com/stream?streams="
DEPTH_REFRESH_SEC = 1.0
RECONNECT_DELAY_SEC = 3.0

lock = threading.Lock()
state = {
    "symbols_info": {},
    "prices": {},
    "depth": {},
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
# CARGA DE CONFIG DE SÍMBOLOS
# ============================================================
def fetch_symbols_info():
    try:
        url = BINANCE_REST + "/fapi/v1/exchangeInfo"
        log("Descargando exchangeInfo...")
        r = requests.get(url, timeout=15)
        r.raise_for_status()
        data = r.json()
        wanted = set(SYMBOLS)
        info = {}
        for s in data.get("symbols", []):
            sym = s.get("symbol")
            if sym not in wanted:
                continue
            tick = step = None
            min_notional = 5.0
            for f in s.get("filters", []):
                ftype = f.get("filterType")
                if ftype == "PRICE_FILTER":
                    tick = float(f.get("tickSize", 0))
                elif ftype == "LOT_SIZE":
                    step = float(f.get("stepSize", 0))
                elif ftype == "MIN_NOTIONAL":
                    min_notional = float(f.get("notional", 5.0))
            info[sym] = {
                "symbol": sym,
                "tickSize": tick,
                "stepSize": step,
                "minNotional": min_notional,
                "pricePrecision": s.get("pricePrecision"),
                "quantityPrecision": s.get("quantityPrecision"),
                "baseAsset": s.get("baseAsset"),
                "quoteAsset": s.get("quoteAsset"),
                "contractType": s.get("contractType"),
            }
        defaults = {
            "BTCUSDT": {"maxLeverage": 125, "maintenanceMarginRate": 0.004,
                        "makerFee": 0.0002, "takerFee": 0.0004},
            "BNBUSDT": {"maxLeverage": 75, "maintenanceMarginRate": 0.005,
                        "makerFee": 0.0002, "takerFee": 0.0004},
        }
        for sym, d in defaults.items():
            if sym in info:
                info[sym].update(d)
        with lock:
            state["symbols_info"] = info
        log("exchangeInfo listo: " + ", ".join(info.keys()))
    except Exception as e:
        record_error("fetch_symbols_info: " + str(e))
        traceback.print_exc()

# ============================================================
# WEBSOCKET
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
# REST DEPTH
# ============================================================
def fetch_depth(sym):
    try:
        url = BINANCE_REST + "/fapi/v1/depth"
        r = requests.get(url, params={"symbol": sym, "limit": 20}, timeout=8)
        r.raise_for_status()
        data = r.json()
        bids = [[float(p), float(q)] for p, q in data.get("bids", [])]
        asks = [[float(p), float(q)] for p, q in data.get("asks", [])]
        with lock:
            state["depth"][sym] = {"bids": bids, "asks": asks, "ts": time.time()}
    except Exception as e:
        record_error("fetch_depth(" + sym + "): " + str(e))

def depth_thread():
    while True:
        for sym in SYMBOLS:
            fetch_depth(sym)
        time.sleep(DEPTH_REFRESH_SEC)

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

            if path == "/symbols":
                with lock:
                    self._send_json(state["symbols_info"])
                return

            if path == "/market":
                sym = (qs.get("symbol", [""])[0]).upper()
                if sym not in SYMBOLS:
                    self._send_json({"error": "symbol inválido"}, 400)
                    return
                with lock:
                    self._send_json(state["prices"].get(sym, {}))
                return

            if path == "/depth":
                sym = (qs.get("symbol", [""])[0]).upper()
                if sym not in SYMBOLS:
                    self._send_json({"error": "symbol inválido"}, 400)
                    return
                with lock:
                    self._send_json(state["depth"].get(sym, {"bids": [], "asks": []}))
                return

            if path == "/all":
                with lock:
                    self._send_json({
                        "symbols_info": state["symbols_info"],
                        "prices": state["prices"],
                        "depth": state["depth"],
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
    log("Binance Futures Bridge - Render")
    log("Puerto: " + str(PORT))
    log("Símbolos: " + ", ".join(SYMBOLS))
    log("=" * 50)

    fetch_symbols_info()

    t_ws = threading.Thread(target=websocket_thread, daemon=True)
    t_ws.start()
    t_depth = threading.Thread(target=depth_thread, daemon=True)
    t_depth.start()

    server = ThreadingHTTPServer((HOST, PORT), Handler)
    log("Servidor HTTP listo en puerto " + str(PORT))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        log("Deteniendo...")
        server.shutdown()

if __name__ == "__main__":
    main()

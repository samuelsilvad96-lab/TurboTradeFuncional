import asyncio, json, os, threading, time
from aiohttp import web, WSMsgType
from iqoptionapi.stable_api import IQ_Option

ASSETS = ["EURUSD","GBPUSD","USDJPY","AUDUSD","EURJPY","GBPJPY","USDCAD","EURGBP","USDCHF","NZDUSD","EURAUD","AUDJPY"]

async def ws_handler(req):
    ws = web.WebSocketResponse(heartbeat=20); await ws.prepare(req)
    loop = asyncio.get_running_loop()
    st = {"api": None, "run": False, "open": {}, "cred": {}}

    def send(d):
        try: asyncio.run_coroutine_threadsafe(ws.send_str(json.dumps(d)), loop)
        except Exception: pass

    def streams(api):
        for a in ASSETS:
            try: api.start_candles_stream(a, 60, 1)
            except Exception as e: print("stream", a, repr(e), flush=True)

    def feed():
        while st["run"]:
            api = st["api"]
            try:
                if not api.check_connect():
                    send({"type": "info", "msg": "Reconectando à IQ Option…"})
                    ok, _ = api.connect()
                    if not ok: time.sleep(3); continue
                    api.change_balance(st["cred"].get("account", "PRACTICE")); streams(api)
                    send({"type": "info", "msg": "Reconectado"})
                for a in ASSETS:
                    c = api.get_realtime_candles(a, 60)
                    if c: send({"type": "tick", "asset": a, "price": c[max(c)]["close"], "t": int(time.time()*1000)})
            except Exception as e: print("feed erro:", repr(e), flush=True)
            time.sleep(0.4)

    def opens():
        while st["run"]:
            try:
                api = st["api"]; t = api.get_all_open_time(); pr = api.get_all_profit(); out = {}; det = {}
                for a in ASSETS:
                    d = {k: bool(t.get(k, {}).get(a, {}).get("open")) for k in ("turbo", "binary", "digital")}
                    det[a] = d
                    if d["turbo"] or d["digital"]:
                        p = pr.get(a, {}); out[a] = round(100*(p.get("turbo") or p.get("binary") or 0.8))
                st["open"] = det
                print("ABERTOS:", out, flush=True)
                send({"type": "open", "assets": out})
            except Exception as e: print("opens erro:", repr(e), flush=True)
            time.sleep(45)

    def login(d):
        try:
            api = IQ_Option(d["email"], d["password"]); ok, why = api.connect()
            if not ok: return send({"type": "error", "msg": str(why)})
            api.change_balance(d.get("account", "PRACTICE")); st["api"] = api; st["cred"] = d
            streams(api)
            for a in ASSETS:
                for _ in range(3):
                    try:
                        c = api.get_candles(a, 60, 60, time.time())
                        if c: send({"type": "hist", "asset": a, "candles": c}); break
                    except Exception: pass
                    time.sleep(0.5)
            send({"type": "logged", "balance": api.get_balance()}); st["run"] = True
            threading.Thread(target=opens, daemon=True).start()
            threading.Thread(target=feed, daemon=True).start()
        except Exception as e: send({"type": "error", "msg": f"Login falhou: {e!r}"})

    def buy(d):
        a, dr, amt, api = d["asset"], d["dir"], float(d["amount"]), st["api"]
        def fail(msg):
            send({"type": "error", "msg": msg}); send({"type": "result", "id": d["id"], "win": False, "failed": True})
        try:
            o = st["open"].get(a)
            if o is not None and not (o["turbo"] or o["digital"]): return fail(f"{a} fechado agora")
            tries = [k for k in ("turbo", "digital") if o is None or o[k]]
            last = None
            for k in tries:
                ok, r = api.buy(amt, a, dr, 1) if k == "turbo" else api.buy_digital_spot(a, amt, dr, 1)
                print("BUY", k, a, dr, amt, "->", ok, r, flush=True)
                if not ok or r is None or isinstance(r, str): last = r; continue
                send({"type": "order", "id": d["id"], "oid": r, "kind": k})
                if k == "turbo":
                    _, profit = api.check_win_v4(r); win = bool(profit and profit > 0)
                else:
                    win, t0 = False, time.time()
                    while time.time() - t0 < 200:
                        chk, w = api.check_win_digital_v2(r)
                        if chk: win = bool(w and w > 0); break
                        time.sleep(1)
                send({"type": "result", "id": d["id"], "win": win}); send({"type": "balance", "balance": api.get_balance()})
                return
            fail(f"IQ recusou {a}: {last}")
        except Exception as e:
            print("BUY erro:", repr(e), flush=True); fail(f"Falha ao enviar ordem: {e!r}")

    async for m in ws:
        if m.type != WSMsgType.TEXT: continue
        d = json.loads(m.data)
        if d["type"] == "login": threading.Thread(target=login, args=(d,), daemon=True).start()
        elif d["type"] == "buy" and st["api"]: threading.Thread(target=buy, args=(d,), daemon=True).start()
    st["run"] = False
    return ws

app = web.Application()
app.router.add_get("/ws", ws_handler)
app.router.add_get("/", lambda r: web.FileResponse("index.html"))
web.run_app(app, port=int(os.environ.get("PORT", 8080)))

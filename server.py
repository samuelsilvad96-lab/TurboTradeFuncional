import asyncio, json, os, threading, time
from aiohttp import web, WSMsgType
from iqoptionapi.stable_api import IQ_Option

ASSETS = ["EURUSD","GBPUSD","USDJPY","AUDUSD","EURJPY","GBPJPY","USDCAD","EURGBP","USDCHF","NZDUSD","EURAUD","AUDJPY"]

async def ws_handler(req):
    ws = web.WebSocketResponse(heartbeat=20); await ws.prepare(req)
    loop = asyncio.get_running_loop()
    st = {"api": None, "run": False, "open": {}, "cred": {}, "busy": 0}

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

    def run(fn, timeout):
        box = {}
        def go():
            try: box["v"] = fn()
            except Exception as e: box["e"] = e
        t = threading.Thread(target=go, daemon=True); t.start(); t.join(timeout)
        return (not t.is_alive()), box.get("v"), box.get("e")

    def opens():
        time.sleep(8)
        while st["run"]:
            if st["busy"]: time.sleep(5); continue
            try:
                api = st["api"]
                done, t, err = run(api.get_all_open_time, 40)
                if not done or err or not t: print("opens sem dados:", done, repr(err), flush=True); time.sleep(60); continue
                pr = api.get_all_profit(); out = {}; det = {}
                for a in ASSETS:
                    d = {k: bool(t.get(k, {}).get(a, {}).get("open")) for k in ("turbo", "binary")}
                    det[a] = d
                    if d["turbo"]:
                        p = pr.get(a, {}); out[a] = round(100*(p.get("turbo") or p.get("binary") or 0.8))
                st["open"] = det
                print("ABERTOS:", out, flush=True)
                send({"type": "open", "assets": out})
            except Exception as e: print("opens erro:", repr(e), flush=True)
            time.sleep(120)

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
        send({"type": "info", "msg": f"Servidor recebeu a ordem {dr.upper()} {a}, enviando à IQ…"})
        st["busy"] += 1
        try:
            o = st["open"].get(a)
            if o is not None and not o["turbo"]: return fail(f"{a} fechado agora para 1 minuto")
            done, v, err = run(lambda: api.buy(amt, a, dr, 1), 15)
            print("BUY", a, dr, amt, "->", done, v, repr(err), flush=True)
            if not done: return fail(f"Sem resposta da IQ ao comprar {a} (15s)")
            if err: return fail(f"Falha ao comprar {a}: {err!r}")
            ok, r = v
            if not ok or r is None or isinstance(r, str): return fail(f"IQ recusou {a}: {r}")
        finally: st["busy"] -= 1
        send({"type": "order", "id": d["id"], "oid": r})
        done, v, err = run(lambda: api.check_win_v4(r), 240)
        if not done or err or not v: return fail(f"Sem resultado da ordem #{r}")
        send({"type": "result", "id": d["id"], "win": bool(v[1] and v[1] > 0)})
        send({"type": "balance", "balance": api.get_balance()})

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

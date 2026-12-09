import asyncio, json, os, threading, time
from aiohttp import web, WSMsgType
from iqoptionapi.stable_api import IQ_Option

ASSETS = ["EURUSD","GBPUSD","USDJPY","AUDUSD","EURJPY","GBPJPY","USDCAD","EURGBP","USDCHF","NZDUSD","EURAUD","AUDJPY"]

async def ws_handler(req):
    ws = web.WebSocketResponse(heartbeat=20); await ws.prepare(req)
    loop = asyncio.get_running_loop(); st = {"api": None, "run": False}
    send = lambda d: asyncio.run_coroutine_threadsafe(ws.send_str(json.dumps(d)), loop)

    def feed():
        api = st["api"]
        while st["run"]:
            for a in ASSETS:
                try:
                    c = api.get_realtime_candles(a, 60)
                    if c: send({"type":"tick","asset":a,"price":c[max(c)]["close"],"t":int(time.time()*1000)})
                except Exception: pass
            time.sleep(0.4)

    def opens():
        while st["run"]:
            try:
                api = st["api"]; t = api.get_all_open_time(); pr = api.get_all_profit(); out = {}
                for a in ASSETS:
                    o = t.get("turbo",{}).get(a,{}).get("open") or t.get("binary",{}).get(a,{}).get("open")
                    if o:
                        p = pr.get(a,{}); out[a] = round(100*(p.get("turbo") or p.get("binary") or 0))
                send({"type":"open","assets":out})
            except Exception as e: print("opens erro:", repr(e), flush=True)
            time.sleep(60)

    def login(d):
        api = IQ_Option(d["email"], d["password"]); ok, why = api.connect()
        if not ok: return send({"type":"error","msg":str(why)})
        api.change_balance(d.get("account","PRACTICE")); st["api"] = api
        for a in ASSETS:
            api.start_candles_stream(a, 60, 1)
            for _ in range(3):
                try:
                    c = api.get_candles(a, 60, 60, time.time())
                    if c: send({"type":"hist","asset":a,"candles":c}); break
                except Exception: pass
                time.sleep(0.5)
        send({"type":"logged","balance":api.get_balance()}); st["run"] = True
        threading.Thread(target=feed, daemon=True).start()
        threading.Thread(target=opens, daemon=True).start()

    def buy(d):
        try:
            api = st["api"]
            print("BUY", d, flush=True)
            ok, oid = api.buy(float(d["amount"]), d["asset"], d["dir"], 1)
            print("BUY resultado:", ok, oid, flush=True)
            if not ok:
                send({"type":"error","msg":f"IQ recusou a ordem em {d['asset']}: {oid}"})
                return send({"type":"result","id":d["id"],"win":False,"failed":True})
            send({"type":"order","id":d["id"],"oid":oid})
            win, profit = api.check_win_v4(oid)
            send({"type":"result","id":d["id"],"win":bool(profit and profit > 0)})
            send({"type":"balance","balance":api.get_balance()})
        except Exception as e:
            print("BUY erro:", repr(e), flush=True)
            send({"type":"error","msg":f"Falha ao enviar ordem: {e!r}"})
            send({"type":"result","id":d["id"],"win":False,"failed":True})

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

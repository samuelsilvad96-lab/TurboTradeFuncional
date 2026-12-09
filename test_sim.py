"""Simulação com corretora falsa (relógio real). Verifica: entrada rápida, gale, paralelo, stop, status."""
import random, threading, time
import motor
from motor import Corretora, Resp, Robo

class Fake(Corretora):
    def __init__(self): super().__init__(); self.n = 0; self.resultados = [-1, 1]  # 1ª perde, 2ª ganha
    def conectar(self, e, s, c): self.email, self.conta, self.cli = e, c, object(); return True, ""
    def conectado(self): return True
    def saldo(self): return 1000.0
    def candles_hist(self, a, q):
        t = int(time.time()) // 60 * 60; p = 1.1
        out = []
        for i in range(q, 0, -1):
            o = p; p += random.uniform(-.0005, .0005)
            out.append({"from": t - 60 * i, "open": o, "close": p, "max": max(o, p), "min": min(o, p)})
        return out
    def assinar_velas(self, a):
        def gen():
            p, cur, op = 1.1, 0, 1.1
            while True:
                time.sleep(0.25)
                t = int(time.time()) // 60 * 60
                if t != cur: cur, op = t, p
                p += random.uniform(-.0003, .0003)
                yield {"from": t, "open": op, "close": p, "max": max(op, p), "min": min(op, p)}
        return gen()
    def comprar(self, a, d, v, timeout=6.0):
        time.sleep(0.15); self.n += 1
        return Resp(True, ("fake", (a, v, self.n)), "", 150)
    def resultado(self, ref, valor, timeout=110):
        a, v, n = ref[1]
        fim = (int(time.time()) // 60 + 1) * 60 + 0.5
        time.sleep(max(0, fim - time.time()))
        return (valor * 0.85) if self.resultados[min(n - 1, len(self.resultados) - 1)] > 0 else -valor

r = Robo(Fake())
r.login("x", "y", "PRACTICE")
cfg = dict(estrategia="r_fluxo", entrada=2.0, martingale=2, fator=2.0, stop_win=50, stop_loss=50,
           payout_min=0, loss_virtual=0, simultaneas=2, atraso_max=6)
r.iniciar(cfg, [{"estrategia": "r_fluxo", "ativo": "EURUSD"}, {"estrategia": "r_fluxo", "ativo": "GBPUSD"}])
t0 = time.time()
while time.time() - t0 < 190:
    time.sleep(10)
    s = r.status(); print(f"{int(time.time()-t0):3d}s lucro={s['lucro']} W{s['wins']} L{s['losses']} ops={s['ops_abertas']} lat={s['lat_med']}ms feed={s['feed_ok']}/{s['feed_total']}")
r.parar(); time.sleep(3)
print("\n".join(list(motor.LOGS)[-25:]))
print("radar:", r.status()["radar"][:2])

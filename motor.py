"""Núcleo do robô IQ Option (sem FastAPI). Uma única biblioteca (iqair), um único processo.
Velas por STREAM em tempo real, agendador de precisão, ordens em paralelo, resultado por Trade.wait()."""
import math
import os
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FTimeout
from datetime import datetime, timedelta, timezone

from estrategias import ESTRATEGIAS, avaliar, backtest, cor, periodo

FUSO = timezone(timedelta(hours=-3))
FOREX_PADRAO = ["EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD", "EURJPY", "GBPJPY", "EURGBP",
                "AUDJPY", "USDCHF", "EURAUD", "NZDUSD"]
MAX_ATIVOS_ANALISE = 12
ESPERA_VELA = 0.8          # s máx. esperando a vela anterior fechar (virada do minuto)
POOL_IO = ThreadPoolExecutor(max_workers=32, thread_name_prefix="io")
LOGS = deque(maxlen=300)


def log(msg):
    linha = f"[{datetime.now(FUSO).strftime('%H:%M:%S')}] {msg}"
    LOGS.append(linha)
    print(linha, flush=True)


def dtxt(d):
    return "COMPRA (preço sobe)" if d == "call" else "VENDA (preço desce)"


# ------------------------------------------------------------------ velas
def _get(x, *nomes):
    for n in nomes:
        v = x.get(n) if isinstance(x, dict) else getattr(x, n, None)
        if v is not None:
            return v
    return None


def norm_vela(x):
    """Aceita dict ou objeto da iqair; devolve {from,open,close,max,min} ou None."""
    try:
        t = _get(x, "from", "from_", "start", "t", "time", "at")
        o, c = _get(x, "open", "o"), _get(x, "close", "c")
        if t is None or o is None or c is None:
            return None
        t = float(t)
        if t > 1e17:
            t /= 1e9
        elif t > 1e11:
            t /= 1e3
        o, c = float(o), float(c)
        h, l = _get(x, "max", "high", "h"), _get(x, "min", "low", "l")
        return {"from": int(t) // 60 * 60, "open": o, "close": c,
                "max": float(h) if h is not None else max(o, c),
                "min": float(l) if l is not None else min(o, c)}
    except Exception:
        return None


def _lista(raw):
    if isinstance(raw, tuple) and len(raw) == 2 and isinstance(raw[1], (list, tuple)):
        raw = raw[1]
    if isinstance(raw, dict):
        raw = raw.get("candles") or list(raw.values())
    return list(raw or [])


class Velas:
    """Armazém de velas M1 por ativo, atualizado pelo stream. Leitura instantânea."""
    def __init__(self):
        self.d, self.mx, self.t = {}, {}, {}
        self.cond = threading.Condition()

    def put(self, ativo, v, sobrescrever=True):
        with self.cond:
            m = self.d.setdefault(ativo, {})
            if not sobrescrever and v["from"] in m:
                return
            m[v["from"]] = v
            if len(m) > 220:
                for k in sorted(m)[:-160]:
                    del m[k]
            self.mx[ativo] = max(self.mx.get(ativo, 0), v["from"])
            self.t[ativo] = time.time()
            self.cond.notify_all()

    def fechadas(self, ativo, T, n=160):
        m = self.d.get(ativo) or {}
        ks = sorted(k for k in list(m) if k < T)[-n:]
        return [m[k] for k in ks]

    def lista(self, ativo, n=60):
        m = self.d.get(ativo) or {}
        return [m[k] for k in sorted(m)[-n:]]

    def get(self, ativo, t):
        return (self.d.get(ativo) or {}).get(t)

    def ultimo_close(self, ativo):
        l = self.lista(ativo, 1)
        return l[-1]["close"] if l else None

    def esperar(self, ativo, T, prazo, relogio):
        """Espera chegar qualquer vela com from >= T (= virada do minuto). True se chegou."""
        with self.cond:
            while True:
                if self.mx.get(ativo, 0) >= T:
                    return True
                resta = prazo - relogio()
                if resta <= 0:
                    return False
                self.cond.wait(min(resta, 0.05))


# ------------------------------------------------------------------ corretora (iqair)
class Resp:
    def __init__(self, ok, ref=None, msg="", ms=0, incerta=False):
        self.ok, self.ref, self.msg, self.ms, self.incerta = ok, ref, msg, ms, incerta


class Corretora:
    """Única porta para a iqair. Descobre em tempo de conexão quais métodos existem."""
    def __init__(self):
        self.cli = None
        self.email = self.senha = ""
        self.conta = "PRACTICE"
        self.fn = {}
        self.offset = 0.0
        self.req = threading.Semaphore(3)
        self.lock = threading.RLock()

    # -- conexão
    def conectar(self, email, senha, conta):
        try:
            from iqair.client import IQOptionClient
        except ImportError:
            raise RuntimeError("biblioteca iqair não instalada (pip install iqair)")
        cli = IQOptionClient(email, senha)
        ok, motivo = cli.connect()
        if not ok:
            return False, motivo
        try:
            cli.change_balance(conta)
        except Exception as e:
            return False, f"não consegui usar a conta {conta}: {e}"
        with self.lock:
            velho = self.cli
            self.cli, self.email, self.senha, self.conta = cli, email, senha, conta
        if velho is not None and velho is not cli:
            for n in ("close", "disconnect"):
                f = getattr(velho, n, None)
                if callable(f):
                    try:
                        f()
                    except Exception:
                        pass
                    break
        self._descobrir()
        self.sincronizar_relogio()
        return True, ""

    def desconectar(self):
        with self.lock:
            self.cli, self.email, self.senha, self.fn = None, "", "", {}

    def _descobrir(self):
        cli = self.cli
        alvos = {"candles": (cli, ("get_candles",)), "saldo": (cli, ("get_balance", "balance")),
                 "abertos": (cli, ("get_all_open_time",)), "payout": (cli, ("get_all_profit",)),
                 "hora": (cli, ("get_server_timestamp", "server_timestamp")),
                 "conectado": (cli, ("check_connect", "is_connected"))}
        self.fn = {}
        for k, (obj, nomes) in alvos.items():
            for n in nomes:
                f = getattr(obj, n, None)
                if callable(f):
                    self.fn[k] = f
                    break
        st = getattr(cli, "stream", None)
        self.fn["stream"] = getattr(st, "candles", None) if st else None
        faltam = [k for k in ("candles", "saldo", "abertos", "payout", "hora", "conectado", "stream")
                  if not self.fn.get(k)]
        log("iqair pronta. Recursos ausentes: " + (", ".join(faltam) if faltam else "nenhum"))

    def conectado(self):
        if self.cli is None:
            return False
        f = self.fn.get("conectado")
        if not f:
            return True
        try:
            return bool(f())
        except Exception:
            return False

    # -- relógio
    def sincronizar_relogio(self):
        f = self.fn.get("hora")
        if not f:
            return
        try:
            t0 = time.time()
            st = float(f())
            t1 = time.time()
            if st > 1e11:
                st /= 1000
            off = st - (t0 + t1) / 2
            self.offset = off if abs(off) < 30 else 0.0
            log(f"Relógio: diferença para o servidor {self.offset*1000:+.0f} ms")
        except Exception:
            pass

    def agora(self):
        return time.time() + self.offset

    # -- dados
    def saldo(self):
        f = self.fn.get("saldo")
        try:
            return float(f()) if f else None
        except Exception:
            return None

    def candles_hist(self, ativo, qtd):
        f = self.fn.get("candles")
        if not f:
            raise RuntimeError("a iqair não oferece get_candles")
        with self.req:
            try:
                raw = f(ativo, 60, qtd, time.time())
            except TypeError:
                raw = f(ativo, 60, qtd)
        out = {}
        for x in _lista(raw):
            v = norm_vela(x)
            if v:
                out[v["from"]] = v
        return [out[k] for k in sorted(out)]

    def assinar_velas(self, ativo):
        f = self.fn.get("stream")
        return f(ativo, timeframe=60) if f else None

    def abertos(self):
        f = self.fn.get("abertos")
        if not f:
            return None
        try:
            d = POOL_IO.submit(f).result(timeout=25)
            s = set()
            for tipo in ("turbo", "binary"):
                for n, i in (d.get(tipo) or {}).items():
                    if isinstance(i, dict) and i.get("open"):
                        s.add(n)
            return s or None
        except Exception:
            return None

    def payouts(self):
        f = self.fn.get("payout")
        if not f:
            return {}
        try:
            d = POOL_IO.submit(f).result(timeout=25) or {}
            out = {}
            for a, i in d.items():
                p = max((i.get("turbo") or 0), (i.get("binary") or 0)) if isinstance(i, dict) else 0
                if p:
                    out[a] = round(p * 100 if p <= 1.5 else p, 1)
            return out
        except Exception:
            return {}

    # -- ordens
    def _comprar_sync(self, ativo, direcao, valor):
        cli = self.cli
        if cli is None:
            return False, None, "sem conexão"
        trade_fn = None
        try:
            from iqair.broker import TradeMode, TradeSide
            modo, lado = TradeMode.TURBO, getattr(TradeSide, direcao.upper())
            trade_fn = cli.broker.trade
        except (ImportError, AttributeError):
            trade_fn = None
        if trade_fn is not None:
            try:
                tr = trade_fn(mode=modo, asset=ativo, side=lado, amount=valor, expiration=1)
            except Exception as e:
                return False, None, f"{type(e).__name__}: {e}"
            est = str(getattr(tr, "state", "") or "").lower()
            if any(x in est for x in ("reject", "fail", "error", "cancel", "refus")):
                return False, None, f"recusada (estado {est})"
            return True, ("trade", tr), ""
        r = cli.buy(valor, ativo, direcao, 1)   # plano B (API de baixo nível)
        if r and r[0]:
            return True, ("id", r[1] if len(r) > 1 else None), ""
        return False, None, str(r[1] if r and len(r) > 1 else r)

    def comprar(self, ativo, direcao, valor, timeout=6.0):
        t0 = time.time()
        try:
            ok, ref, msg = POOL_IO.submit(self._comprar_sync, ativo, direcao, round(valor, 2)).result(timeout=timeout)
            return Resp(ok, ref, msg, int((time.time() - t0) * 1000))
        except FTimeout:
            return Resp(False, None, f"sem resposta em {timeout:.0f}s (a ordem PODE ter sido aberta: confira na IQ)",
                        int(timeout * 1000), incerta=True)
        except Exception as e:
            return Resp(False, None, f"{type(e).__name__}: {e}", int((time.time() - t0) * 1000))

    def resultado(self, ref, valor, timeout=110):
        """Lucro (+/-) ou None. Usa Trade.wait()/pnl da iqair."""
        if not ref or ref[0] != "trade":
            return None
        tr = ref[1]

        def esperar():
            w = getattr(tr, "wait", None)
            if callable(w):
                w()
            p = None
            for _ in range(12):
                p = getattr(tr, "pnl", None)
                p = p() if callable(p) else p
                if p is not None:
                    break
                r = getattr(tr, "refresh", None)
                if callable(r):
                    try:
                        r()
                    except Exception:
                        pass
                time.sleep(0.5)
            st = str(getattr(tr, "state", "") or "").lower()
            if (p is None or p >= 0) and any(x in st for x in ("loss", "lost", "lose")):
                return -float(valor)
            return None if p is None else float(p)
        try:
            return POOL_IO.submit(esperar).result(timeout=timeout)
        except Exception as e:
            log(f"resultado: {type(e).__name__}: {e}")
            return None


# ------------------------------------------------------------------ feed de velas
class Feed:
    def __init__(self, corr, velas):
        self.corr, self.velas = corr, velas
        self.gen, self.ativos = 0, set()
        self.th, self.subs, self.ult, self.modo, self.erro = {}, {}, {}, {}, {}
        self.amostras, self.descartadas = deque(maxlen=5), 0
        self.lock = threading.Lock()

    def garantir(self, ativos):
        with self.lock:
            self.ativos |= set(ativos)
            for a in ativos:
                t = self.th.get(a)
                if t is None or not t.is_alive():
                    t = threading.Thread(target=self._loop, args=(a, self.gen), daemon=True)
                    self.th[a] = t
                    t.start()

    def _fechar_subs(self):
        for s in list(self.subs.values()):
            c = getattr(s, "close", None)
            if callable(c):
                try:
                    c()
                except Exception:
                    pass
        self.subs.clear()

    def reiniciar(self):
        with self.lock:
            self.gen += 1
            self._fechar_subs()
            self.th = {}
        self.garantir(list(self.ativos))

    def parar(self):
        with self.lock:
            self.gen += 1
            self._fechar_subs()
            self.th, self.ativos = {}, set()

    def _loop(self, ativo, gen):
        espera = 1.0
        while gen == self.gen:
            sub = None
            try:
                if len(self.velas.lista(ativo)) < 60:
                    try:
                        for v in self.corr.candles_hist(ativo, 120):
                            self.velas.put(ativo, v, sobrescrever=False)
                    except Exception as e:
                        self.erro[ativo] = f"histórico: {e}"[:120]
                sub = self.corr.assinar_velas(ativo)
                if sub is None:
                    self.modo[ativo] = "poll"
                    while gen == self.gen:
                        for v in self.corr.candles_hist(ativo, 3):
                            self.velas.put(ativo, v)
                        self.ult[ativo] = time.time()
                        time.sleep(0.5)
                    return
                self.subs[ativo] = sub
                self.modo[ativo] = "stream"
                recebeu = False
                for raw in sub:
                    if gen != self.gen:
                        break
                    v = norm_vela(raw)
                    if v is None:
                        self.descartadas += 1
                        self.amostras.append(repr(raw)[:200])
                        continue
                    if len(self.amostras) < 2:
                        self.amostras.append("ok: " + repr(raw)[:160])
                    self.velas.put(ativo, v)
                    self.ult[ativo] = time.time()
                    recebeu = True
                if recebeu:
                    espera = 1.0
            except Exception as e:
                if self.erro.get(ativo) != str(e)[:120]:
                    log(f"feed {ativo}: {type(e).__name__}: {e}")
                self.erro[ativo] = str(e)[:120]
            finally:
                c = getattr(sub, "close", None)
                if callable(c):
                    try:
                        c()
                    except Exception:
                        pass
            if gen == self.gen:
                time.sleep(espera)
                espera = min(espera * 2, 15)


# ------------------------------------------------------------------ robô
class Robo:
    def __init__(self, corretora=None):
        self.corr = corretora or Corretora()
        self.velas = Velas()
        self.feed = Feed(self.corr, self.velas)
        self.lock = threading.RLock()
        self.pool = ThreadPoolExecutor(max_workers=40, thread_name_prefix="op")
        self.parar_ev = threading.Event()
        self.thread = None
        self.cfg, self.pares = {}, []
        self.rodando, self.situacao, self.detalhe = False, "parado", "parado"
        self.online, self.manual_off, self.saldo = False, False, None
        self.abertos, self.payout = None, {}
        self.cat = {"status": "vazio", "itens": [], "msg": "", "quando": ""}
        self.eventos, self.hist = deque(maxlen=80), deque(maxlen=60)
        self.curva, self.lat = deque(maxlen=200), deque(maxlen=50)
        self.radar, self.bloq, self.falhas = {}, {}, {}
        self.ops, self.ordens = {}, {}
        self.stop_motivo = None
        self.auto = False
        self.auto_info = {}
        self._zera()
        self._t = {"saldo": 0, "pesado": 0, "feed": 0, "reco": 0}
        self._reco_n = 0

    def _zera(self):
        self.lucro, self.wins, self.losses = 0.0, 0, 0
        self.virtual_seq = self.virt_wins = self.virt_losses = 0
        self.incertas = 0

    def agora(self):
        return self.corr.agora()

    def evento(self, tipo, titulo, detalhe=""):
        self.eventos.appendleft({"hora": datetime.now(FUSO).strftime("%H:%M:%S"),
                                 "tipo": tipo, "titulo": titulo, "detalhe": detalhe})

    # ---------------- login / vigia
    def login(self, email, senha, conta):
        ok, motivo = self.corr.conectar(email, senha, conta)
        if ok:
            self.manual_off, self.online = False, True
            self.saldo = self.corr.saldo()
            if self.feed.ativos:
                self.feed.reiniciar()
            log(f"Conectado na conta {conta}. Saldo: {self.saldo}")
        return ok, motivo

    def logout(self):
        self.parar()
        self.manual_off, self.online, self.saldo = True, False, None
        self.feed.parar()
        self.corr.desconectar()
        log("Desconectado. Credenciais apagadas da memória.")

    def vigia(self, iq_email="", iq_senha="", iq_conta="PRACTICE"):
        while True:
            try:
                self._ciclo_vigia(iq_email, iq_senha, iq_conta)
            except Exception as e:
                log(f"vigia: {type(e).__name__}: {e}")
            time.sleep(2)

    def _ciclo_vigia(self, em, sn, ct):
        if self.manual_off:
            return
        c, agora = self.corr, time.time()
        if not c.email:
            if em and sn and agora - self._t["reco"] > 15:
                self._t["reco"] = agora
                log("Conectando automaticamente com as credenciais do servidor...")
                ok, m = self.login(em, sn, ct if ct in ("PRACTICE", "REAL") else "PRACTICE")
                if not ok:
                    log(f"Conexão automática falhou: {m}")
            return
        if not c.conectado():
            self.online = False
            if agora >= self._t["reco"]:
                self._reco_n += 1
                self._t["reco"] = agora + min(3 * self._reco_n, 30)
                log("Conexão caiu. Reconectando...")
                self.evento("aviso", "A conexão caiu", "Reconectando sozinho.")
                ok, m = self.login(c.email, c.senha, c.conta)
                if ok:
                    self._reco_n = 0
                    self.evento("info", "Reconectado", "A conexão com a IQ Option voltou.")
                else:
                    log(f"Reconexão falhou: {m}")
            return
        self.online = True
        if agora - self._t["saldo"] > 5:
            self._t["saldo"] = agora
            s = c.saldo()
            if s is not None:
                self.saldo = s
        pos = self.agora() % 60
        if 8 < pos < 50 and agora - self._t["pesado"] > (20 if self.rodando else 60):
            self._t["pesado"] = agora
            a = c.abertos()
            if a is not None:
                self.abertos = a
            p = c.payouts()
            if p:
                self.payout = p
        if self.rodando and self.feed.ult and agora - max(self.feed.ult.values()) > 60 \
                and agora - self._t["feed"] > 60:
            self._t["feed"] = agora
            log("Sem dados de velas há 60 s: reiniciando o feed.")
            self.feed.reiniciar()

    # ---------------- controle
    def iniciar(self, cfg, pares):
        self.cfg = dict(cfg)
        self.cfg["atraso_max"] = max(1.0, min(float(cfg.get("atraso_max", 6)), 25.0))
        self.cfg["simultaneas"] = 1 if cfg.get("loss_virtual", 0) > 0 else max(1, int(cfg.get("simultaneas", 2)))
        self.pares = [{"ativo": p["ativo"], "est": p["estrategia"], "fired": 0.0} for p in pares]
        self.auto = bool(cfg.get("auto"))
        self.auto_info = {"fase": "iniciando", "msg": "Preparando a análise...", "escolhidos": [], "quando": "", "proxima": None} if self.auto else {}
        self._zera()
        for d in (self.hist, self.curva, self.eventos, self.lat):
            d.clear()
        self.radar.clear()
        self.stop_motivo = None
        self.parar_ev.clear()
        self.rodando, self.situacao = True, "aguardando sinal"
        self.feed.garantir(sorted({p["ativo"] for p in self.pares}))
        self.thread = threading.Thread(target=self._relogio, daemon=True)
        self.thread.start()
        if self.auto:
            threading.Thread(target=self._auto_loop, daemon=True).start()
        nomes = ", ".join(f"{p['ativo']}·{ESTRATEGIAS[p['est']]['nome']}" for p in self.pares[:5])
        self.evento("info", f"Robô ligado · {len(self.pares)} pares", nomes)
        log(f"Robô iniciado: {len(self.pares)} pares | entrada {cfg['entrada']} | gale {cfg['martingale']}x{cfg['fator']} "
            f"| simultâneas {self.cfg['simultaneas']} | atraso máx {self.cfg['atraso_max']}s")

    def parar(self):
        self.parar_ev.set()

    # ---------------- agendador
    def _relogio(self):
        try:
            while not self.parar_ev.is_set():
                agora = self.agora()
                prox = None
                for p in self.pares:
                    per, off = periodo(p["est"]), ESTRATEGIAS[p["est"]]["off"]
                    base = math.floor((agora - off) / per) * per + off
                    if base > p["fired"] and agora - base <= self.cfg["atraso_max"]:
                        p["fired"] = base
                        self.pool.submit(self._processar, p, int(base))
                    nxt = base + per
                    prox = nxt if prox is None else min(prox, nxt)
                falta = (prox - self.agora()) if prox else 1.0
                if falta > 0.3:
                    self.parar_ev.wait(min(falta - 0.25, 0.5))
                else:
                    while self.agora() < prox and not self.parar_ev.is_set():
                        time.sleep(0.001)
        except Exception as e:
            log(f"ERRO no agendador: {type(e).__name__}: {e}")
        self.situacao = "finalizando"
        limite = time.time() + 240
        while self.ops and time.time() < limite:
            time.sleep(0.5)
        self.rodando, self.situacao = False, "parado"
        self.detalhe = self.stop_motivo or "parado"
        log("Robô parado.")
        self.evento("info", "Robô desligado", self.stop_motivo or "")

    def _radar(self, p, txt, tipo="idle"):
        self.radar[(p["ativo"], p["est"])] = {
            "ativo": p["ativo"], "nome": ESTRATEGIAS[p["est"]]["nome"],
            "hora": datetime.now(FUSO).strftime("%H:%M:%S"), "txt": txt, "tipo": tipo}

    def _barreira(self, ativo):
        if not self.online:
            return "sem conexão com a IQ"
        if time.time() < self.bloq.get(ativo, 0):
            return "ativo bloqueado (a corretora recusou há pouco)"
        if self.abertos is not None and ativo not in self.abertos:
            return "ativo fechado para 1 min"
        pay = self.payout.get(ativo)
        if pay is not None and pay < self.cfg["payout_min"]:
            return f"payout {pay:.0f}% < mínimo {self.cfg['payout_min']:.0f}%"
        return None

    def _reservar(self, ativo):
        fim = self.agora() + 1.8
        while True:
            with self.lock:
                if ativo not in self.ops and len(self.ops) < self.cfg["simultaneas"]:
                    self.ops[ativo] = {"valor_aberto": 0.0, "nivel": 0}
                    return True, ""
                ocupado = ativo in self.ops
            if self.agora() > fim or self.parar_ev.is_set():
                return False, "ativo em operação" if ocupado else "limite de operações simultâneas"
            time.sleep(0.01)

    def _processar(self, p, T):
        ativo, est = p["ativo"], p["est"]
        try:
            self.velas.esperar(ativo, T, T + ESPERA_VELA, self.agora)
            dec_ms = (self.agora() - T) * 1000
            s, motivo = avaliar(est, self.velas.fechadas(ativo, T), T)
            if not s:
                self._radar(p, motivo, "idle" if motivo == "sem sinal" else "warn")
                return
            if self.parar_ev.is_set():
                return
            b = self._barreira(ativo)
            if b:
                self._radar(p, f"sinal {s.upper()} ignorado: {b}", "bad")
                log(f"{ativo}: sinal {s.upper()} ignorado: {b}")
                return
            lv = self.cfg.get("loss_virtual", 0)
            if lv > 0 and self.virtual_seq < lv:
                self._radar(p, f"sinal {s.upper()} · teste virtual", "ok")
                self._operar_virtual(p, s, T)
                return
            ok, m = self._reservar(ativo)
            if not ok:
                self._radar(p, f"sinal {s.upper()} ignorado: {m}", "bad")
                log(f"{ativo}: sinal {s.upper()} ignorado: {m}")
                return
            try:
                self._operar_real(p, s, T, dec_ms)
            finally:
                with self.lock:
                    self.ops.pop(ativo, None)
                self.ordens.pop(ativo, None)
        except Exception as e:
            log(f"ERRO em {ativo}: {type(e).__name__}: {e}")
            self.evento("erro", f"Algo deu errado em {ativo}", str(e))

    # ---------------- operação real (entrada + gale)
    def _risco_excede(self, ativo, valor):
        exposto = sum(o["valor_aberto"] for k, o in self.ops.items() if k != ativo)
        return self.lucro - exposto - valor < -self.cfg["stop_loss"] - 1e-9

    def _stop(self):
        c = self.cfg
        if self.lucro >= c["stop_win"]:
            self.stop_motivo = f"Meta de lucro atingida (+${self.lucro:.2f})"
            self.evento("win", "Meta de lucro atingida", f"Lucro de ${self.lucro:.2f}. O robô parou para proteger o ganho.")
        elif self.lucro <= -c["stop_loss"]:
            self.stop_motivo = f"Limite de perda atingido (${self.lucro:.2f})"
            self.evento("loss", "Limite de perda atingido", f"Prejuízo de ${abs(self.lucro):.2f}. O robô parou para proteger sua banca.")
        else:
            return
        log(self.stop_motivo)
        self.parar_ev.set()

    def _loss_cadeia(self):
        with self.lock:
            self.losses += 1

    def _operar_real(self, p, direcao, T, dec_ms):
        ativo, est, c = p["ativo"], p["est"], self.cfg
        valor = float(c["entrada"])
        self.evento("sinal", f"Sinal em {ativo}", f"{dtxt(direcao)} · {ESTRATEGIAS[est]['nome']} · vela pronta {dec_ms:.0f} ms após virar o minuto")
        for nivel in range(c["martingale"] + 1):
            Tn = T + 60 * nivel
            rot = "Entrada" if nivel == 0 else f"Gale {nivel}"
            if self.parar_ev.is_set() and (nivel > 0 or self.stop_motivo):
                if nivel > 0:
                    self.evento("aviso", f"Gale cancelado em {ativo}", "O robô foi parado.")
                    self._loss_cadeia()
                return
            atraso = self.agora() - Tn
            if atraso > (c["atraso_max"] if nivel == 0 else max(c["atraso_max"], 8)):
                log(f"{ativo}: {rot} cancelado ({atraso:.1f}s depois da abertura da vela).")
                self.evento("aviso", f"{rot} cancelado em {ativo}", f"Já se passaram {atraso:.1f}s do início da vela.")
                self._radar(p, f"{rot} cancelado: atraso {atraso:.1f}s", "bad")
                if nivel > 0:
                    self._loss_cadeia()
                return
            if self._risco_excede(ativo, valor):
                self.evento("aviso", f"{rot} não feito em {ativo}", f"${valor:.2f} ultrapassaria o Stop Loss. Protegendo a banca.")
                self._radar(p, f"{rot} bloqueado: passaria do Stop Loss", "bad")
                if nivel > 0:
                    self._loss_cadeia()
                return
            self.detalhe = f"Enviando {rot} {direcao.upper()} em {ativo}..."
            r = self.corr.comprar(ativo, direcao, valor)
            if not r.ok:
                log(f"{rot} RECUSADA em {ativo} ({r.ms} ms): {r.msg}")
                self._radar(p, f"{rot} recusada: {r.msg[:60]}", "bad")
                if r.incerta:
                    self.incertas += 1
                    self.evento("erro", f"Ordem sem resposta em {ativo}", r.msg)
                else:
                    self._falha_ativo(ativo, r.msg)
                    self.evento("aviso", f"{rot} recusada em {ativo}", r.msg[:120])
                if nivel > 0:
                    self._loss_cadeia()
                return
            atraso_ms = (self.agora() - Tn) * 1000
            self.lat.append({"ativo": ativo, "envio": r.ms, "atraso": int(atraso_ms)})
            self.falhas.pop(ativo, None)
            preco = self.velas.ultimo_close(ativo)
            with self.lock:
                self.ops[ativo].update(valor_aberto=valor, nivel=nivel)
            self.ordens[ativo] = {"ativo": ativo, "dir": direcao, "preco": preco, "virtual": False,
                                  "expira": Tn + 60, "valor": valor}
            self.detalhe = f"Ordem REAL aberta: {direcao.upper()} em {ativo}. Aguardando o resultado."
            log(f"{rot}: {direcao.upper()} {valor:.2f} em {ativo} | envio {r.ms} ms | {atraso_ms:.0f} ms após abrir a vela")
            self._radar(p, f"{rot} {direcao.upper()} aberta em {atraso_ms:.0f} ms", "ok")
            self.evento("entrada", f"Entrada feita: {dtxt(direcao)} em {ativo}",
                        f"{rot} · ${valor:.2f} · confirmada {atraso_ms/1000:.2f}s após abrir a vela")
            lucro = self.corr.resultado(r.ref, valor)
            estimado = False
            if lucro is None:
                lucro, estimado = self._estimar(ativo, direcao, valor, Tn, preco), True
            with self.lock:
                self.ops[ativo]["valor_aberto"] = 0.0
            self.ordens.pop(ativo, None)
            if lucro is None:
                self.evento("aviso", f"Sem resultado em {ativo}", "Confira na IQ Option. Sequência encerrada.")
                return
            with self.lock:
                self.lucro = round(self.lucro + lucro, 2)
            self._registrar(ativo, est, direcao, valor, nivel, lucro, Tn, preco)
            nota = " (estimado pelo preço)" if estimado else ""
            if lucro > 0:
                with self.lock:
                    self.wins += 1
                log(f"WIN +{lucro:.2f} em {ativo} | sessão {self.lucro:.2f}")
                self.evento("win", f"Ganhou +${lucro:.2f} em {ativo}",
                            f"Lucro da sessão: ${self.lucro:.2f}" + (f" (recuperou no Gale {nivel})" if nivel else "") + nota)
                self._stop()
                return
            if lucro == 0:
                self.evento("info", f"Empate em {ativo}", "Valor devolvido.")
                return
            log(f"LOSS {lucro:.2f} em {ativo} | sessão {self.lucro:.2f}")
            mais = nivel < c["martingale"]
            self.evento("loss", f"Perdeu -${abs(lucro):.2f} em {ativo}",
                        (f"Próxima: Gale {nivel+1} com ${valor*c['fator']:.2f}." if mais else "Acabaram as tentativas deste sinal.") + nota)
            self._stop()
            if self.stop_motivo:
                self._loss_cadeia()
                return
            valor = round(valor * c["fator"], 2)
        self._loss_cadeia()

    def _falha_ativo(self, ativo, msg):
        m = msg.lower()
        n = self.falhas[ativo] = self.falhas.get(ativo, 0) + 1
        if any(x in m for x in ("closed", "not available", "suspend", "unavailable", "not open", "disabled", "invalid")):
            self.bloq[ativo] = time.time() + 300
            log(f"{ativo}: bloqueado 5 min (indisponível).")
        elif n >= 3:
            self.bloq[ativo] = time.time() + 120
            self.falhas[ativo] = 0
            log(f"{ativo}: bloqueado 2 min (3 recusas seguidas).")

    def _estimar(self, ativo, direcao, valor, Tn, preco):
        """Plano B quando a corretora não informa o resultado: compara o fechamento da vela com o preço da entrada."""
        self.velas.esperar(ativo, Tn + 60, self.agora() + 12, self.agora)
        v = self.velas.get(ativo, Tn)
        if v is None or preco is None:
            return None
        if v["close"] == preco:
            return 0.0
        if (v["close"] > preco) == (direcao == "call"):
            return round(valor * (self.payout.get(ativo) or 85) / 100, 2)
        return round(-valor, 2)

    def _registrar(self, ativo, est, direcao, valor, nivel, lucro, t, preco):
        self.hist.appendleft({"hora": datetime.now(FUSO).strftime("%H:%M:%S"), "ativo": ativo, "estrategia": est,
                              "direcao": direcao, "valor": valor, "nivel": nivel,
                              "resultado": "WIN" if lucro > 0 else ("EMPATE" if lucro == 0 else "LOSS"),
                              "lucro": round(lucro, 2), "t": t, "preco": preco})
        self.curva.append({"y": self.lucro, "k": "rw" if lucro > 0 else ("re" if lucro == 0 else "rl")})

    # ---------------- operação virtual
    def _operar_virtual(self, p, direcao, T):
        ativo, est, lv = p["ativo"], p["est"], self.cfg["loss_virtual"]
        preco = self.velas.ultimo_close(ativo)
        self.evento("virtual", f"Teste virtual: {dtxt(direcao)} em {ativo}", "Simulação: não gasta saldo.")
        self.ordens[ativo + "#v"] = {"ativo": ativo, "dir": direcao, "preco": preco, "virtual": True, "expira": T + 60, "valor": 0}
        self.velas.esperar(ativo, T + 60, T + 60 + 10, self.agora)
        self.ordens.pop(ativo + "#v", None)
        v = self.velas.get(ativo, T)
        if v is None or self.velas.mx.get(ativo, 0) < T + 60:
            log(f"[VIRTUAL] vela de {ativo} indisponível; ignorada.")
            return
        r = cor(v)
        with self.lock:
            if r is None:
                res = "EMPATE"
            elif r == direcao:
                res, self.virtual_seq, self.virt_wins = "WIN", 0, self.virt_wins + 1
            else:
                res, self.virtual_seq, self.virt_losses = "LOSS", self.virtual_seq + 1, self.virt_losses + 1
        self.hist.appendleft({"hora": datetime.now(FUSO).strftime("%H:%M:%S"), "ativo": ativo, "estrategia": est,
                              "direcao": direcao, "valor": 0, "nivel": 0, "resultado": res, "lucro": 0,
                              "virtual": True, "t": T, "preco": preco})
        self.curva.append({"y": self.lucro, "k": {"WIN": "vw", "LOSS": "vl"}.get(res, "ve")})
        log(f"[VIRTUAL] {res} (losses seguidos {self.virtual_seq}/{lv})")
        if res == "WIN":
            self.evento("vwin", "Teste virtual: acertou", "Nenhum dinheiro foi usado.")
        elif res == "LOSS":
            self.evento("vloss", "Teste virtual: errou", f"{self.virtual_seq} de {lv} erros seguidos.")

    # ---------------- modo automático
    def _universo(self):
        """Ativos candidatos: abertos agora, SEM OTC, payout suficiente, ordenados por payout."""
        ab, pay = self.corr.abertos(), self.corr.payouts()
        if ab:
            self.abertos = ab
        if pay:
            self.payout = pay
        if self.abertos is None:
            cand = list(FOREX_PADRAO)  # sem lista de abertos: tenta os principais
        else:
            cand = sorted(a for a in self.abertos if "OTC" not in a.upper())
        pm = self.cfg["payout_min"]
        cand = [a for a in cand if self.payout.get(a) is None or self.payout[a] >= pm]
        cand.sort(key=lambda a: -(self.payout.get(a) or 0))
        return cand[:MAX_ATIVOS_ANALISE]

    def _fora_da_virada(self):
        """Não baixa dados perto da virada do minuto (a janela de entrada)."""
        while not self.parar_ev.is_set() and (self.agora() % 60 > 54 or self.agora() % 60 < 4):
            time.sleep(0.5)

    def _analisar(self):
        c, info = self.cfg, self.auto_info
        info["fase"], self.situacao = "analisando", "analisando ativos"
        ativos = self._universo()
        if not ativos:
            info.update(msg="Nenhum ativo aberto com payout suficiente agora (OTC excluído).", escolhidos=[])
            self.pares = []
            return 300
        melhores, total = [], 0
        for i, a in enumerate(ativos, 1):
            if self.parar_ev.is_set():
                return 0
            self._fora_da_virada()
            info["msg"] = f"Analisando {a} ({i}/{len(ativos)})..."
            self.detalhe = info["msg"]
            try:
                vs = self.corr.candles_hist(a, 1000)
            except Exception as e:
                log(f"auto: sem velas de {a}: {e}")
                continue
            if len(vs) < 300:
                continue
            best = None
            cut = int(len(vs) * 0.7)
            treino, teste = vs[:cut], vs[cut:]   # escolhe no treino, confirma no que o robô "não viu"
            for est in ESTRATEGIAS:
                r1 = backtest(treino, est, c["martingale"])
                total += 1
                if r1["sinais"] < 25:
                    continue
                r2 = backtest(teste, est, c["martingale"])
                if r2["sinais"] < 15:
                    continue
                score = min(r1["taxa0"], r2["taxa0"])
                if best is None or score > best["taxa0"]:
                    best = {"taxa0": score, "treino": r1["taxa0"], "teste": r2["taxa0"],
                            "taxaG": r2["taxaG"], "sinais": r1["sinais"] + r2["sinais"], "ativo": a,
                            "estrategia": est, "nome": ESTRATEGIAS[est]["nome"], "payout": self.payout.get(a)}
            if best:
                melhores.append(best)
        ok = sorted((m for m in melhores if m["taxa0"] >= c["taxa_min"]), key=lambda m: -m["taxa0"])[:c["max_pares"]]
        antigo = {(p["ativo"], p["est"]): p["fired"] for p in self.pares}
        self.pares = [{"ativo": m["ativo"], "est": m["estrategia"], "fired": antigo.get((m["ativo"], m["estrategia"]), 0.0)}
                      for m in ok]
        self.feed.garantir([m["ativo"] for m in ok])
        agora = datetime.now(FUSO).strftime("%H:%M:%S")
        info.update(fase="operando" if ok else "sem_vantagem", quando=agora, analisados=len(ativos),
                    escolhidos=[{"ativo": m["ativo"], "nome": m["nome"], "taxa0": m["taxa0"], "treino": m["treino"], "teste": m["teste"], "taxaG": m["taxaG"],
                                 "sinais": m["sinais"], "payout": m["payout"]} for m in ok],
                    msg=(f"{len(ok)} par(es) com taxa ≥ {c['taxa_min']:.0f}% de {len(ativos)} ativos analisados."
                         if ok else f"Nenhum par chegou a {c['taxa_min']:.0f}% de acerto. O robô NÃO entra sem vantagem; reanalisa em 5 min."))
        self.situacao = "aguardando sinal" if ok else "sem vantagem no momento"
        self.detalhe = info["msg"]
        log(f"auto: {info['msg']} " + " | ".join(f"{m['ativo']}·{m['nome']} {m['taxa0']}%" for m in ok))
        self.evento("info", "Análise automática concluída", info["msg"])
        return 900 if ok else 300

    def _auto_loop(self):
        while not self.parar_ev.is_set():
            try:
                espera = self._analisar()
            except Exception as e:
                log(f"auto: ERRO {type(e).__name__}: {e}")
                espera = 120
            fim = time.time() + espera
            self.auto_info["proxima"] = datetime.fromtimestamp(fim, FUSO).strftime("%H:%M:%S")
            while time.time() < fim and not self.parar_ev.is_set():
                self.parar_ev.wait(1)

    # ---------------- catálogo
    def catalogar(self, ativos, gale, qtd):
        self.cat = {"status": "rodando", "itens": [], "msg": "Catalogando...", "quando": ""}
        itens = []
        try:
            for a in ativos:
                self.cat["msg"] = f"Baixando velas de {a}..."
                vs = self.corr.candles_hist(a, qtd)
                if len(vs) < 150:
                    continue
                for est in ESTRATEGIAS:
                    r = backtest(vs, est, gale)
                    if r["sinais"] >= 5:
                        r.update({"ativo": a, "estrategia": est, "nome": ESTRATEGIAS[est]["nome"],
                                  "grupo": ESTRATEGIAS[est]["grupo"], "velas": len(vs)})
                        itens.append(r)
            itens.sort(key=lambda x: x["taxaG"], reverse=True)
            self.cat = {"status": "pronto", "itens": itens[:120], "gale": gale,
                        "msg": f"{len(itens)} combinações testadas.", "quando": datetime.now(FUSO).strftime("%H:%M:%S")}
            log(f"Catalogação concluída: {len(itens)} combinações.")
        except Exception as e:
            self.cat = {"status": "erro", "itens": [], "msg": f"{type(e).__name__}: {e}", "quando": ""}
            log(f"Erro no catalogador: {e}")

    # ---------------- status / diagnóstico
    def proxima_em(self):
        if not self.rodando or not self.pares:
            return None
        a = self.agora()
        m = None
        for p in self.pares:
            per, off = periodo(p["est"]), ESTRATEGIAS[p["est"]]["off"]
            n = (math.floor((a - off) / per) + 1) * per + off - a
            m = n if m is None else min(m, n)
        return m

    def status(self):
        dec = self.wins + self.losses
        lv = self.cfg.get("loss_virtual", 0)
        modo = explica = None
        if self.rodando:
            if lv == 0:
                modo, explica = "real", "Loss virtual desligado: todas as entradas são reais."
            elif self.virtual_seq < lv:
                modo = f"virtual {self.virtual_seq}/{lv}"
                explica = f"Simulando sem usar saldo. {self.virtual_seq} de {lv} losses virtuais seguidos."
            else:
                modo, explica = "REAL no próximo sinal", f"Já deu {lv} losses virtuais seguidos: o PRÓXIMO SINAL será REAL."
        agora = time.time()
        ats = sorted(self.feed.ativos)
        lat = list(self.lat)
        est = (self.pares[0]["est"] if self.pares else self.cfg.get("estrategia"))
        return {
            "detalhe": self.detalhe, "explica": explica or "", "modo": modo,
            "virt_wins": self.virt_wins, "virt_losses": self.virt_losses,
            "ativo_atual": next(iter(self.ops), None),
            "conectado": self.online, "conta": self.corr.conta, "rodando": self.rodando,
            "situacao": self.situacao, "saldo": self.saldo, "lucro": self.lucro,
            "wins": self.wins, "losses": self.losses,
            "nivel": max([o.get("nivel", 0) for o in self.ops.values()] or [0]),
            "taxa": round(100 * self.wins / dec, 1) if dec else None,
            "estrategia": est,
            "auto": self.auto, "auto_info": self.auto_info,
            "estrategia_nome": ("Automático" if self.auto else f"{len(self.pares)} par(es)" if len(self.pares) > 1
                                else (ESTRATEGIAS[est]["nome"] if est in ESTRATEGIAS else None)),
            "pares": [{"estrategia": p["est"], "ativo": p["ativo"]} for p in self.pares],
            "ativos": sorted({p["ativo"] for p in self.pares}), "config": self.cfg,
            "proxima_em": self.proxima_em(), "historico": list(self.hist), "curva": list(self.curva),
            "catalogo": self.cat.get("status"), "logs": list(LOGS)[-80:], "eventos": list(self.eventos)[:40],
            "radar": list(self.radar.values()), "ops_abertas": len(self.ops), "incertas": self.incertas,
            "lat_med": int(sum(x["atraso"] for x in lat) / len(lat)) if lat else None,
            "lat_ult": lat[-1]["atraso"] if lat else None,
            "envio_med": int(sum(x["envio"] for x in lat) / len(lat)) if lat else None,
            "feed_total": len(ats), "feed_ok": sum(1 for a in ats if agora - self.feed.ult.get(a, 0) < 20),
        }

    def diagnostico(self):
        cli = self.corr.cli

        def nomes(o):
            return [n for n in dir(o) if not n.startswith("_")][:120] if o is not None else None
        agora = time.time()
        return {
            "recursos": {k: bool(v) for k, v in self.corr.fn.items()},
            "relogio_ms": int(self.corr.offset * 1000),
            "metodos_cliente": nomes(cli), "metodos_stream": nomes(getattr(cli, "stream", None)),
            "metodos_broker": nomes(getattr(cli, "broker", None)),
            "feed": {a: {"modo": self.feed.modo.get(a), "velas": len(self.velas.lista(a, 999)),
                         "ultimo_update_s": round(agora - self.feed.ult[a], 1) if a in self.feed.ult else None,
                         "erro": self.feed.erro.get(a)} for a in sorted(self.feed.ativos)},
            "amostras_stream": list(self.feed.amostras), "descartadas": self.feed.descartadas,
            "abertos_conhecidos": None if self.abertos is None else len(self.abertos),
            "payouts_conhecidos": len(self.payout), "bloqueados": [a for a, t in self.bloq.items() if t > agora],
        }

    def testar_stream(self, ativo, seg=6):
        """Assina o stream por alguns segundos e diz se está chegando vela em tempo real."""
        n, amostra, t0 = 0, None, time.time()
        sub = self.corr.assinar_velas(ativo)
        if sub is None:
            return {"ok": False, "msg": "a iqair não tem stream.candles; o robô usará polling (mais lento)."}

        def ler():
            nonlocal n, amostra
            for raw in sub:
                n += 1
                amostra = amostra or repr(raw)[:200]
                if time.time() - t0 > seg:
                    break
        th = threading.Thread(target=ler, daemon=True)
        th.start()
        th.join(seg + 1)
        c = getattr(sub, "close", None)
        if callable(c):
            try:
                c()
            except Exception:
                pass
        return {"ok": n > 0, "msg": f"{n} atualização(ões) em {seg}s" + ("" if n else " (mercado fechado ou stream sem dados)"),
                "amostra": amostra}

    def testar_ordem(self, ativo):
        t0 = time.time()
        r = self.corr.comprar(ativo, "call", 1)
        seg = round(time.time() - t0, 2)
        if r.ok:
            return {"ok": True, "msg": f"[{ativo}] Ordem de teste aceita em {seg}s (envio {r.ms} ms)."}
        return {"ok": False, "msg": f"[{ativo}] Recusada em {seg}s: {r.msg}"}

"""
Robô IQ Option v2 - FastAPI (Railway)
Estratégias: MHI 1/2/3 (minoria), MHI 1 maioria, C3 (Três Vizinhos)
Recursos: vários ativos, payout mínimo, Martingale, Stop Win/Loss,
          catalogador (backtest nas velas recentes), histórico e curva de lucro.
Credenciais: defina IQ_EMAIL, IQ_SENHA e IQ_CONTA (PRACTICE/REAL) nas Variables do Railway
para o robô conectar sozinho e se manter conectado (mesmo com o navegador fechado).
Defina ACCESS_TOKEN no Railway para proteger a API (opcional).
"""
import hmac
import logging
import os
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import queue
import subprocess
import sys
import time
from pathlib import Path
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from iqoptionapi.stable_api import IQ_Option

logging.getLogger("iqoptionapi").setLevel(logging.ERROR)

ACCESS_TOKEN = os.getenv("ACCESS_TOKEN", "")
IQ_EMAIL = os.getenv("IQ_EMAIL", "").strip()
IQ_SENHA = os.getenv("IQ_SENHA", "")
IQ_CONTA = os.getenv("IQ_CONTA", "PRACTICE").strip().upper()
FUSO = timezone(timedelta(hours=-3))

app = FastAPI(title="Robô IQ Option v2")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=False,
                   allow_methods=["*"], allow_headers=["*"])


def autenticar(x_token: Optional[str] = Header(default=None)):
    if ACCESS_TOKEN and not hmac.compare_digest(x_token or "", ACCESS_TOKEN):
        raise HTTPException(status_code=401, detail="Token inválido.")


# ---------------------------------------------------------------- estratégias
# off = segundo do bloco de 5 min em que a entrada acontece
ESTRATEGIAS = {
    # --- LENTAS: analisam blocos de 5 min ---
    "mhi1": {"nome": "MHI 1 (minoria)", "off": 0, "grupo": "lenta"},
    "mhi2": {"nome": "MHI 2 (minoria, entra na 2ª vela)", "off": 60, "grupo": "lenta"},
    "mhi3": {"nome": "MHI 3 (minoria, entra na 3ª vela)", "off": 120, "grupo": "lenta"},
    "mhi1_maioria": {"nome": "MHI 1 (maioria)", "off": 0, "grupo": "lenta"},
    "c3": {"nome": "C3 / Três Vizinhos (segue a 3ª vela)", "off": 180, "grupo": "lenta"},
    # --- RÁPIDAS: analisam a última vela fechada e entram todo minuto ---
    "r_fluxo": {"nome": "Fluxo · segue a última vela", "off": 0, "grupo": "rapida"},
    "r_rev3": {"nome": "Reversão · 3 velas iguais", "off": 0, "grupo": "rapida"},
    "r_engolfo": {"nome": "Engolfo (padrão de vela)", "off": 0, "grupo": "rapida"},
    "r_pavio": {"nome": "Martelo / Estrela cadente", "off": 0, "grupo": "rapida"},
    "r_rsi": {"nome": "RSI 14 (sobrecompra/sobrevenda)", "off": 0, "grupo": "rapida"},
    "r_bb": {"nome": "Bollinger + RSI + Estocástico", "off": 0, "grupo": "rapida"},
    "r_mm": {"nome": "Cruzamento de médias (EMA 5/10)", "off": 0, "grupo": "rapida"},
}


def periodo(est: str) -> int:
    """Rápidas entram a cada 60 s; lentas, a cada bloco de 300 s."""
    return 60 if ESTRATEGIAS[est]["grupo"] == "rapida" else 300

def cor(v):
    if not v:
        return None
    if v["close"] > v["open"]:
        return "call"
    if v["close"] < v["open"]:
        return "put"
    return None


def sinal(est: str, get, bs: int) -> Optional[str]:
    """get(t) devolve a vela M1 que começa em t. bs = início do bloco de 5 min."""
    if est == "c3":
        return cor(get(bs + 120))
    cs = [cor(get(bs - 180 + 60 * i)) for i in range(3)]
    if None in cs:
        return None
    verdes = cs.count("call")
    if est == "mhi1_maioria":
        return "call" if verdes >= 2 else "put"
    return "put" if verdes >= 2 else "call"  # minoria


def _rsi(c, p=14):
    g = l = 0.0
    for i in range(1, p + 1):
        d = c[i] - c[i - 1]
        g += max(d, 0)
        l += max(-d, 0)
    g /= p
    l /= p
    for i in range(p + 1, len(c)):
        d = c[i] - c[i - 1]
        g = (g * (p - 1) + max(d, 0)) / p
        l = (l * (p - 1) + max(-d, 0)) / p
    return 100.0 if l == 0 else 100 - 100 / (1 + g / l)


def _ema(c, p):
    k = 2 / (p + 1)
    e = sum(c[:p]) / p
    for x in c[p:]:
        e = x * k + e * (1 - k)
    return e


def sinal_rapido(est: str, vs: list) -> Optional[str]:
    """vs = velas M1 FECHADAS em ordem; a última é a vela logo antes da entrada."""
    # Só exige o mínimo de velas de cada estratégia (entrada mais rápida).
    min_n = {"r_fluxo": 2, "r_rev3": 3, "r_engolfo": 2, "r_pavio": 1,
             "r_rsi": 16, "r_bb": 30, "r_mm": 12}.get(est, 30)
    if len(vs) < min_n:
        return None
    u = vs[-1]
    p = vs[-2] if len(vs) >= 2 else vs[-1]
    c = [v["close"] for v in vs]
    if est == "r_fluxo":
        return cor(u)
    if est == "r_rev3":
        cs = [cor(v) for v in vs[-3:]]
        if None in cs or len(set(cs)) != 1:
            return None
        return "put" if cs[0] == "call" else "call"
    if est == "r_engolfo":
        cu, cp = cor(u), cor(p)
        if cu and cp and cu != cp and \
                max(u["open"], u["close"]) >= max(p["open"], p["close"]) and \
                min(u["open"], u["close"]) <= min(p["open"], p["close"]):
            return cu
        return None
    if est == "r_pavio":
        corpo = abs(u["close"] - u["open"])
        rng = u["max"] - u["min"]
        if rng <= 0 or corpo > rng * 0.35:
            return None
        sup = u["max"] - max(u["open"], u["close"])
        inf = min(u["open"], u["close"]) - u["min"]
        b = max(corpo, rng * 0.1)
        if sup >= 2 * b and inf <= b:
            return "put"   # estrela cadente
        if inf >= 2 * b and sup <= b:
            return "call"  # martelo
        return None
    if est == "r_rsi":
        r = _rsi(c)
        return "call" if r < 30 else ("put" if r > 70 else None)
    if est == "r_bb":
        w = c[-20:]
        m = sum(w) / 20
        sd = (sum((x - m) ** 2 for x in w) / 20) ** 0.5
        r = _rsi(c)
        h = max(v["max"] for v in vs[-14:])
        l = min(v["min"] for v in vs[-14:])
        k = 100 * (u["close"] - l) / (h - l) if h > l else 50
        if u["close"] > m + 2 * sd and r > 70 and k > 80:
            return "put"
        if u["close"] < m - 2 * sd and r < 30 and k < 20:
            return "call"
        return None
    if est == "r_mm":
        a1, b1 = _ema(c, 5), _ema(c, 10)
        a0, b0 = _ema(c[:-1], 5), _ema(c[:-1], 10)
        if a0 <= b0 and a1 > b1:
            return "call"
        if a0 >= b0 and a1 < b1:
            return "put"
        return None
    return None


def backtest_rapido(velas: list, est: str, gale: int) -> dict:
    vs = sorted(velas, key=lambda v: v["from"])
    d = {v["from"]: v for v in vs}
    n = {"w0": 0, "wg": 0, "l": 0, "e": 0}
    sinais = 0
    for i in range(29, len(vs) - gale - 1):
        jan = vs[max(0, i - 59):i + 1]
        if jan[-1]["from"] - jan[0]["from"] != 60 * (len(jan) - 1):
            continue  # buraco nas velas
        s = sinal_rapido(est, jan)
        if not s:
            continue
        t0 = vs[i]["from"] + 60
        res = "l"
        for k in range(gale + 1):
            c = cor(d.get(t0 + 60 * k))
            if c is None:
                res = "e"
                break
            if c == s:
                res = "w0" if k == 0 else "wg"
                break
        sinais += 1
        n[res] += 1
    dec = n["w0"] + n["wg"] + n["l"]
    return {
        "sinais": sinais, "empates": n["e"], "losses": n["l"],
        "taxa0": round(100 * n["w0"] / dec, 1) if dec else 0,
        "taxaG": round(100 * (n["w0"] + n["wg"]) / dec, 1) if dec else 0,
    }


def backtest(velas: list, est: str, gale: int) -> dict:
    if ESTRATEGIAS[est]["grupo"] == "rapida":
        return backtest_rapido(velas, est, gale)
    d = {v["from"]: v for v in velas}
    off = ESTRATEGIAS[est]["off"]
    ini, fim = min(d), max(d)
    bs = ((ini + 180) // 300 + 1) * 300
    sinais = w0 = wg = lo = emp = 0
    while bs + off + 60 * (gale + 1) <= fim:
        s = sinal(est, d.get, bs)
        if s:
            res = "l"
            for k in range(gale + 1):
                c = cor(d.get(bs + off + 60 * k))
                if c is None:
                    res = "e"
                    break
                if c == s:
                    res = "w0" if k == 0 else "wg"
                    break
            sinais += 1
            if res == "w0":
                w0 += 1
            elif res == "wg":
                wg += 1
            elif res == "l":
                lo += 1
            else:
                emp += 1
        bs += 300
    dec = w0 + wg + lo
    return {
        "sinais": sinais, "empates": emp, "losses": lo,
        "taxa0": round(100 * w0 / dec, 1) if dec else 0,
        "taxaG": round(100 * (w0 + wg) / dec, 1) if dec else 0,
    }


# ---------------------------------------------------------------- estado
class Estado:
    def __init__(self):
        self.lock = threading.RLock()
        self.api_lock = threading.RLock()
        self.api = None
        self.email = ""
        self.senha = ""
        self.conta = "PRACTICE"
        self.config = {}
        self.thread = None
        self.parar = threading.Event()
        self.manual_off = False  # True quando o usuário clica em Desconectar
        self.rodando = False
        self.situacao = "parado"
        self.lucro = 0.0
        self.wins = 0
        self.losses = 0
        self.nivel = 0
        self.ativo_atual = None
        self.ordem = None
        self.ordens = {}      # ordens abertas por ativo (para o gráfico)
        self.em_curso = set() # ativos com operação em andamento
        self.detalhe = "parado"
        self.virtual_seq = 0
        self.virt_wins = 0
        self.virt_losses = 0
        self.saldo = None
        self.logs = deque(maxlen=200)
        self.eventos = deque(maxlen=80)
        self.hist = deque(maxlen=60)
        self.curva = deque(maxlen=200)
        self.cat = {"status": "vazio", "itens": [], "msg": "", "quando": ""}


E = Estado()
CACHE = {"abertos": None, "pay": {}, "t": 0.0, "candles": {}, "bloqueados": {}}
VCACHE = {}
PREF_STOP = threading.Event()
PREF_THREAD = None


def velas_do_cache(ativo, qtd=30, max_age=3.0):
    """Velas já baixadas em background. Instantâneo. None se velhas/ausentes."""
    item = (CACHE.get("candles") or {}).get(ativo)
    if not item:
        return None
    if time.time() - item["t"] > max_age:
        return None
    vs = item.get("vs") or []
    if len(vs) < 2:
        return None
    return vs[-qtd:] if len(vs) > qtd else vs


def atualizar_velas_ativo(api, ativo, qtd=40):
    """Baixa e guarda velas M1 no cache. Retorna lista ou None."""
    try:
        ts = int(api.get_server_timestamp())
        vs = velas(api, ativo, qtd, ts)
        if vs:
            CACHE.setdefault("candles", {})[ativo] = {"t": time.time(), "vs": vs}
            return vs
    except Exception as e:
        log(f"cache velas {ativo}: {e}")
    return None


def ativos_monitorados():
    """Lista de ativos que o robô está de olho agora."""
    c = E.config or {}
    pares = c.get("pares") or []
    if pares:
        return list({p["ativo"] for p in pares})
    return list(c.get("ativos") or [])


def pref_velas_loop():
    """Enquanto o robô roda, mantém velas frescas de todos os ativos (sem delay na entrada)."""
    log("Prefetch de velas ligado.")
    while not PREF_STOP.is_set() and E.rodando:
        try:
            if E.api is None or not garantir_conexao():
                PREF_STOP.wait(2)
                continue
            lista = ativos_monitorados()
            if not lista:
                PREF_STOP.wait(1)
                continue
            # Longe do segundo 0–15: atualiza mais devagar; perto da entrada: a cada 1s
            pos = int(time.time()) % 60
            perto = pos >= 55 or pos <= 15
            # baixa em paralelo
            def job(a):
                if ativo_bloqueado(a):
                    return
                atualizar_velas_ativo(E.api, a, 40)
            with ThreadPoolExecutor(max_workers=min(6, max(1, len(lista)))) as pool:
                list(pool.map(job, lista))
            PREF_STOP.wait(1.0 if perto else 2.5)
        except Exception as e:
            log(f"pref velas: {e}")
            PREF_STOP.wait(2)
    log("Prefetch de velas desligado.")


def iniciar_prefetch():
    global PREF_THREAD
    PREF_STOP.clear()
    if PREF_THREAD and PREF_THREAD.is_alive():
        return
    PREF_THREAD = threading.Thread(target=pref_velas_loop, daemon=True)
    PREF_THREAD.start()


def parar_prefetch():
    PREF_STOP.set()



def log(msg: str):
    linha = f"[{datetime.now(FUSO).strftime('%H:%M:%S')}] {msg}"
    E.logs.append(linha)
    print(linha, flush=True)


def evento(tipo: str, titulo: str, detalhe: str = ""):
    """Mensagem em português simples para a tela (tipos: sinal, entrada, win, loss,
    virtual, vwin, vloss, aviso, erro, info)."""
    E.eventos.appendleft({"hora": datetime.now(FUSO).strftime("%H:%M:%S"),
                          "tipo": tipo, "titulo": titulo, "detalhe": detalhe})


def dtxt(d: str) -> str:
    return "COMPRA (preço sobe)" if d == "call" else "VENDA (preço desce)"

def conectar_api(email, senha, conta):
    api = IQ_Option(email, senha)
    ok, motivo = api.connect()
    if ok:
        api.change_balance(conta)
    return api, ok, motivo


def garantir_conexao() -> bool:
    with E.lock:
        if E.api is not None:
            try:
                if E.api.check_connect():
                    return True
            except Exception:
                pass
        if not E.email:
            return False
        log("Conexão caiu. Tentando reconectar...")
        evento("aviso", "A conexão caiu", "O robô está tentando reconectar sozinho.")
        for t in range(1, 6):
            try:
                api, ok, motivo = conectar_api(E.email, E.senha, E.conta)
                if ok:
                    E.api = api
                    log("Reconectado com sucesso.")
                    evento("info", "Reconectado", "A conexão com a IQ Option voltou.")
                    return True
                log(f"Reconexão falhou: {motivo}")
            except Exception as e:
                log(f"Erro ao reconectar: {e}")
            time.sleep(min(5 * t, 30))
        return False


def velas(api, ativo, qtd, ts):
    with E.api_lock:
        return api.get_candles(ativo, 60, qtd, ts)


def preco_atual(api, ativo):
    try:
        vs = velas(api, ativo, 1, int(api.get_server_timestamp()))
        if vs:
            return vs[-1]["close"]
    except Exception:
        pass
    return None


def com_timeout(fn, seg, *args):
    """Roda fn em outra thread e desiste após seg segundos. Retorna (terminou, valor)."""
    res = {}

    def alvo():
        try:
            res["v"] = fn(*args)
        except Exception as e:
            res["e"] = e

    t = threading.Thread(target=alvo, daemon=True)
    t.start()
    t.join(seg)
    if t.is_alive():
        return False, None
    if "e" in res:
        raise res["e"]
    return True, res.get("v")


def _falha_lista(msg):
    CACHE["falhas"] = CACHE.get("falhas", 0) + 1
    if CACHE["falhas"] <= 3:
        log(f"Lista de ativos abertos não carregou: {msg}")


def mapa_abertos(api):
    """Devolve {"turbo": {...}, "binary": {...}, "digital": {...}} com os ativos abertos
    em cada tipo, ou None se não conseguir consultar."""
    try:
        fim, d = com_timeout(api.get_all_open_time, 25)
        if not fim or not d:
            _falha_lista("a corretora demorou mais de 25 s ou não respondeu")
            return None
        return {t: {n for n, i in (d.get(t) or {}).items() if i.get("open")}
                for t in ("turbo", "binary", "digital")}
    except Exception as e:
        _falha_lista(f"erro {e}")
        return None


def tipos_abertos(m, ativo):
    """Tipos de ordem de 1 min aceitos agora para o ativo. None = não sei (tenta todos)."""
    if m is None:
        return None
    t = []
    # turbo e binary = opções binárias clássicas
    if ativo in (m.get("turbo") or set()) or ativo in (m.get("binary") or set()):
        t.append("binaria")
    if ativo in (m.get("digital") or set()):
        t.append("digital")
    return t


def ativo_bloqueado(ativo) -> bool:
    """Ativos que a corretora recusou ficam bloqueados por alguns minutos."""
    ate = (CACHE.get("bloqueados") or {}).get(ativo)
    return bool(ate and time.time() < ate)


def bloquear_ativo(ativo, seg=480):
    CACHE.setdefault("bloqueados", {})[ativo] = time.time() + seg
    log(f"{ativo}: bloqueado por {seg}s (corretora recusou/indisponível).")


def payout(api, ativo) -> Optional[float]:
    try:
        p = CACHE["pay"].get(ativo) if CACHE["pay"] else api.get_all_profit().get(ativo)
        if p:
            return round(100 * max(p.get("turbo") or 0, p.get("binary") or 0), 1)
    except Exception:
        pass
    return None


# ---------------------------------------------------------------- ponte iqair
# Todas as COMPRAS passam pela biblioteca nova (iqair), num processo separado e
# permanente (ela exige outro websocket-client que a biblioteca antiga). A antiga
# continua só para velas, saldo, payout e lista de ativos abertos.
IQAIR_DIR = "/tmp/iqair_env"
SCRIPT_PONTE = r"""
import json, os, sys
out = sys.stdout
sys.stdout = sys.stderr          # prints da biblioteca não atrapalham o protocolo
def send(o):
    out.write("@@" + json.dumps(o) + "\n"); out.flush()
cli = None
try:
    from iqair.client import IQOptionClient
    c = IQOptionClient(os.environ["IQ_T_EMAIL"], os.environ["IQ_T_SENHA"])
    ok, motivo = c.connect()
    if not ok:
        send({"op": "ready", "ok": False, "msg": "não conectou: %s" % (motivo,)}); sys.exit(0)
    c.change_balance(os.environ["IQ_T_CONTA"])
    cli = c
    send({"op": "ready", "ok": True})
except Exception as e:
    send({"op": "ready", "ok": False, "msg": "erro: %s" % (e,)}); sys.exit(0)
for linha in sys.stdin:
    try:
        q = json.loads(linha)
        r = cli.buy(q["valor"], q["ativo"], q["dir"], 1)
        ok = bool(r and r[0])
        send({"id": q["id"], "ok": ok, "r": str(r[1] if r and len(r) > 1 else r)})
    except Exception as e:
        send({"id": q.get("id") if isinstance(q, dict) else None, "ok": False, "r": "erro: %s" % (e,)})
"""


class Ponte:
    def __init__(self):
        self.lock = threading.RLock()
        self.p = None
        self.cred = None
        self.q = queue.Queue()
        self.seq = 0
        self.pronta = False

    def instalar(self):
        if os.path.isdir(IQAIR_DIR + "/iqair"):
            return True
        log("Instalando a biblioteca iqair (pode levar alguns minutos)...")
        r = subprocess.run([sys.executable, "-m", "pip", "install", "--quiet", "--target", IQAIR_DIR, "iqair"],
                           capture_output=True, text=True, timeout=300)
        if r.returncode != 0:
            log("Falha ao instalar a iqair: " + (r.stderr or r.stdout)[-300:])
            return False
        log("iqair instalada.")
        return True

    def _leitor(self, p):
        for l in p.stdout:
            if l.startswith("@@"):
                try:
                    self.q.put(json.loads(l[2:]))
                except Exception:
                    pass
        self.q.put({"op": "morreu"})

    def parar(self):
        with self.lock:
            if self.p is not None:
                try:
                    self.p.kill()
                except Exception:
                    pass
            self.p, self.cred, self.pronta = None, None, False

    def garantir(self):
        """Mantém o processo da iqair logado com a conta atual. True se está pronto."""
        with self.lock:
            if not E.email:
                return False
            cred = (E.email, E.senha, E.conta)
            if self.p is not None and self.p.poll() is None and self.cred == cred and self.pronta:
                return True
            self.parar()
            if not self.instalar():
                return False
            env = dict(os.environ, PYTHONPATH=IQAIR_DIR, IQ_T_EMAIL=E.email, IQ_T_SENHA=E.senha, IQ_T_CONTA=E.conta)
            self.q = queue.Queue()
            self.p = subprocess.Popen([sys.executable, "-u", "-c", SCRIPT_PONTE], env=env, text=True, bufsize=1,
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
            threading.Thread(target=self._leitor, args=(self.p,), daemon=True).start()
            try:
                m = self.q.get(timeout=60)
            except queue.Empty:
                m = {"ok": False, "msg": "sem resposta em 60 s"}
            if m.get("op") == "ready" and m.get("ok"):
                self.cred, self.pronta = cred, True
                log(f"Ponte iqair conectada na conta {E.conta}.")
                return True
            log("Ponte iqair não conectou: " + str(m.get("msg", m)))
            self.parar()
            return False

    def comprar(self, ativo, direcao, valor, limite=3.5):
        """Devolve (ok, order_id_ou_mensagem)."""
        with self.lock:
            if not self.garantir():
                return False, "ponte da biblioteca iqair indisponível"
            self.seq += 1
            i = self.seq
            try:
                self.p.stdin.write(json.dumps({"id": i, "ativo": ativo, "dir": direcao, "valor": valor}) + "\n")
                self.p.stdin.flush()
            except Exception as e:
                self.parar()
                return False, f"falha ao falar com a ponte: {e}"
            fim = time.time() + limite
            while time.time() < fim:
                try:
                    m = self.q.get(timeout=max(0.1, fim - time.time()))
                except queue.Empty:
                    break
                if m.get("op") == "morreu":
                    self.parar()
                    return False, "a ponte fechou durante a compra"
                if m.get("id") == i:
                    if not m["ok"] and "erro" in str(m["r"]).lower():
                        self.parar()  # conexão pode estar ruim: reinicia na próxima
                    return m["ok"], m["r"]
            self.parar()
            return False, f"sem resposta da corretora em {limite} s"


PONTE = Ponte()


# ---------------------------------------------------------------- operação
def _tentar_compra(ativo, direcao, valor):
    """Uma tentativa de compra. Retorna (ok, resposta)."""
    return PONTE.comprar(ativo, direcao, valor, limite=3.5)


def abrir_ordem(api, ativo, direcao, valor, tipos=None):
    """Compra de 1 min. Se recusar e não for OTC, tenta o mesmo par -OTC na hora."""
    if ativo_bloqueado(ativo):
        E.ult_falha = "ativo temporariamente bloqueado após recusa recente"
        return None, None
    if tipos is not None and "binaria" not in tipos and "digital" not in tipos:
        E.ult_falha = "fechado para compra de 1 min"
        return None, None

    ok, r = _tentar_compra(ativo, direcao, valor)
    if ok:
        return "binaria", r

    motivo = str(r).lower()
    log(f"Ordem recusada em {ativo}: {r}")
    E.ult_falha = str(r)

    # Fallback automático: EURUSD → EURUSD-OTC (muitas vezes o OTC aceita quando o normal não)
    if not ativo.endswith("-OTC") and any(x in motivo for x in (
            "not available", "suspended", "closed", "invalid", "cannot", "not open", "unavailable")):
        otc = ativo + "-OTC"
        if not ativo_bloqueado(otc):
            log(f"{ativo} indisponível → tentando {otc}…")
            ok2, r2 = _tentar_compra(otc, direcao, valor)
            if ok2:
                log(f"Ordem aceita em {otc}")
                return "binaria", r2
            log(f"OTC também recusou: {r2}")
            E.ult_falha = str(r2)
            bloquear_ativo(otc, 300)
        bloquear_ativo(ativo, 300)
    elif any(x in motivo for x in ("not available", "suspended", "closed", "invalid", "cannot", "not open")):
        bloquear_ativo(ativo, 300)
    return None, None


def saldo_agora(api):
    try:
        return float(api.get_balance())
    except Exception:
        return None


def lucro_por_saldo(api, bal0):
    """Plano B quando a corretora não devolve o resultado: lucro = saldo agora - saldo antes."""
    if bal0 is None:
        return None
    time.sleep(3)
    b = saldo_agora(api)
    if b is None:
        return None
    r = round(b - bal0, 2)
    log(f"Resultado pelo saldo: {bal0:.2f} -> {b:.2f} ({r:+.2f})")
    return r


def aguardar_resultado(api, bal0, valor):
    """A iqair não informa o resultado: espera o vencimento e compara o saldo.
    Vitória/empate devolvem dinheiro; derrota deixa o saldo em bal0 - valor."""
    if bal0 is None:
        return None
    exp = (int(api.get_server_timestamp()) // 60 + 1) * 60  # fim do minuto da compra
    while int(api.get_server_timestamp()) < exp + 3 and not E.parar.is_set():
        time.sleep(0.5)
    nivel_loss = bal0 - valor
    limite = time.time() + 25
    b = None
    while time.time() < limite:
        b = saldo_agora(api)
        if b is not None and b > nivel_loss + 0.005:
            r = round(b - bal0, 2)
            log(f"Resultado pelo saldo: {bal0:.2f} -> {b:.2f} ({r:+.2f})")
            return r
        time.sleep(1)
    if b is None:
        return None
    log(f"Resultado pelo saldo: {bal0:.2f} -> {b:.2f} (sem retorno: LOSS)")
    return round(-valor, 2)


def atingiu_stop() -> bool:
    c = E.config
    if E.lucro >= c["stop_win"]:
        log(f"STOP WIN atingido (+{E.lucro:.2f}). Robô parado.")
        evento("win", "Meta de lucro atingida", f"Lucro de ${E.lucro:.2f}. O robô parou para proteger o ganho.")
        return True
    if E.lucro <= -c["stop_loss"]:
        log(f"STOP LOSS atingido ({E.lucro:.2f}). Robô parado.")
        evento("loss", "Limite de perda atingido", f"Prejuízo de ${abs(E.lucro):.2f}. O robô parou para proteger sua banca.")
        return True
    return False


def registrar(ativo, est, direcao, valor, nivel, lucro, t=None, preco=None):
    E.hist.appendleft({
        "hora": datetime.now(FUSO).strftime("%H:%M:%S"), "ativo": ativo,
        "estrategia": est, "direcao": direcao, "valor": valor, "nivel": nivel,
        "resultado": "WIN" if lucro > 0 else ("EMPATE" if lucro == 0 else "LOSS"),
        "lucro": round(lucro, 2), "t": t, "preco": preco,
    })
    E.curva.append({"y": E.lucro, "k": "rw" if lucro > 0 else ("re" if lucro == 0 else "rl")})


def _qtd_velas(est: str, rapida: bool) -> int:
    if not rapida:
        return 8
    return {"r_fluxo": 5, "r_rev3": 6, "r_engolfo": 6, "r_pavio": 5,
            "r_rsi": 22, "r_bb": 32, "r_mm": 16}.get(est, 32)


def _avaliar_sinal(est, vs, bs, rapida):
    if not vs:
        return None
    if rapida:
        fech = [v for v in vs if v["from"] < bs]
        if not fech or fech[-1]["from"] != bs - 60:
            return None
        return sinal_rapido(est, fech)
    d = {v["from"]: v for v in vs}
    return sinal(est, d.get, bs)


def executar_ciclo(api, c, bs):
    """Lê cache, monta lista de sinais e tenta no máximo 2 compras (rápido)."""
    if E.em_curso:
        return
    est = c["estrategia"]
    rapida = ESTRATEGIAS[est]["grupo"] == "rapida"
    per = periodo(est)
    off = ESTRATEGIAS[est]["off"]
    qtd = _qtd_velas(est, rapida)
    abertos = CACHE.get("abertos")
    lv = c.get("loss_virtual", 0)
    t0 = time.time()

    # --- fase 1: só leitura de cache (milissegundos) ---
    sinais = []  # (ativo, direcao, tipos, pay)
    for a in c["ativos"]:
        if ativo_bloqueado(a):
            continue
        tipos = tipos_abertos(abertos, a)
        if tipos is not None and "binaria" not in tipos and "digital" not in tipos:
            continue
        pay = payout(api, a)
        if pay is not None and pay < c["payout_min"]:
            continue
        vs = velas_do_cache(a, qtd, max_age=5.0)
        if vs is None:
            continue  # sem cache = não atrasa pedindo agora
        s = _avaliar_sinal(est, vs, bs, rapida)
        if s:
            sinais.append((a, s, tipos, pay))

    if not sinais:
        # fallback: tenta baixar 1 ativo prioritário se cache vazio
        for a in c["ativos"][:2]:
            if ativo_bloqueado(a):
                continue
            vs = atualizar_velas_ativo(api, a, max(qtd, 40))
            if not vs:
                continue
            s = _avaliar_sinal(est, vs[-qtd:], bs, rapida)
            if s:
                tipos = tipos_abertos(abertos, a)
                pay = payout(api, a)
                sinais.append((a, s, tipos, pay))
                break

    if not sinais:
        return

    # prioriza binária aberta
    sinais.sort(key=lambda x: 0 if (x[2] and "binaria" in x[2]) else 1)

    # --- fase 2: no máximo 2 tentativas de compra ---
    tentativas = 0
    for a, s, tipos, pay in sinais:
        if E.parar.is_set() or E.em_curso:
            break
        lag = time.time() % per - off
        if lag > 18:
            log(f"Janela esgotada ({lag:.0f}s). Sinais que sobraram ignorados.")
            break
        if tentativas >= 2:
            break
        tentativas += 1
        lag_agora = max(lag, 0)
        ms = int((time.time() - t0) * 1000)
        E.ativo_atual = a
        log(f"SINAL {a} {s.upper()} em {lag_agora:.1f}s (decisão {ms}ms) tentativa {tentativas}/2")
        evento("sinal", f"Sinal em {a}",
               f"{dtxt(s)} · {lag_agora:.1f}s · {ms}ms. Enviando ordem.")
        E.em_curso.add(a)
        virtual = lv > 0 and E.virtual_seq < lv
        ok = _rodar(api, c, a, s, bs, est, tipos, virtual, pay)
        if ok:
            return
        # recusou: próximo sinal (sem spam de erro vermelho)
        log(f"{a}: recusada, tentando próximo sinal…")

    log(f"Nenhuma ordem aceita neste bloco ({tentativas} tentativa(s), {len(sinais)} sinal(is)).")


def _rodar(api, c, ativo, direcao, bs, est, tipos, virtual, pay) -> bool:
    """Executa uma operação. Retorna True se a ordem foi aberta (ou virtual concluída)."""
    try:
        if virtual:
            ciclo_virtual(api, c, ativo, direcao, bs, est)
            return True
        ok = ciclo_real(api, c, ativo, direcao, est, tipos, pay)
        if ok and c.get("loss_virtual", 0) > 0:
            E.virtual_seq = 0
            log("Operação real concluída. Voltando ao modo virtual.")
        return bool(ok)
    except Exception as e:
        log(f"Erro na operação de {ativo}: {e}")
        evento("erro", f"Algo deu errado em {ativo}", str(e))
        return False
    finally:
        E.em_curso.discard(ativo)
        E.ordens.pop(ativo, None)


def ciclo_virtual(api, c, ativo, direcao, bs, est):
    """Entrada simulada: não gasta saldo. Confere o resultado pela vela de entrada."""
    lv = c["loss_virtual"]
    t0 = bs + ESTRATEGIAS[est]["off"]
    log(f"[VIRTUAL] {direcao.upper()} em {ativo} (losses seguidos: {E.virtual_seq}/{lv})")
    evento("virtual", f"Teste virtual: {dtxt(direcao)} em {ativo}", "É só uma simulação: não gasta saldo. Resultado em cerca de 1 minuto.")
    E.detalhe = f"Entrada VIRTUAL em {ativo}: {direcao.upper()} (simulada, sem usar saldo). Aguardando a vela fechar."
    p_v = preco_atual(api, ativo)
    E.ordens[ativo] = {"ativo": ativo, "dir": direcao, "preco": p_v, "virtual": True,
               "expira": t0 + 60, "valor": 0}
    while not E.parar.is_set() and int(api.get_server_timestamp()) < t0 + 62:
        E.parar.wait(1)
    E.ordens.pop(ativo, None)
    if E.parar.is_set():
        return
    ts = int(api.get_server_timestamp())
    vs = velas(api, ativo, 4, ts) or []
    v = {x["from"]: x for x in vs}.get(t0)
    if v is None:
        log("[VIRTUAL] Vela do resultado indisponível. Entrada ignorada.")
        return
    r = cor(v)
    if r is None:
        res = "EMPATE"
    elif r == direcao:
        res = "WIN"
        E.virtual_seq = 0
        E.virt_wins += 1
    else:
        res = "LOSS"
        E.virtual_seq += 1
        E.virt_losses += 1
    E.hist.appendleft({
        "hora": datetime.now(FUSO).strftime("%H:%M:%S"), "ativo": ativo,
        "estrategia": est, "direcao": direcao, "valor": 0, "nivel": 0,
        "resultado": res, "lucro": 0, "virtual": True, "t": t0, "preco": p_v,
    })
    log(f"[VIRTUAL] {res} (losses seguidos: {E.virtual_seq}/{lv})")
    E.curva.append({"y": E.lucro, "k": "vw" if res == "WIN" else ("vl" if res == "LOSS" else "ve")})
    if res == "WIN":
        evento("vwin", "Teste virtual: acertou", "Nenhum dinheiro foi usado.")
    elif res == "LOSS":
        evento("vloss", "Teste virtual: errou", f"{E.virtual_seq} de {lv} erros seguidos. Ao chegar em {lv}, a próxima entrada será com dinheiro de verdade.")
    else:
        evento("info", "Teste virtual: empate", "")
    if E.virtual_seq >= lv:
        log(f"{lv} losses virtuais seguidos: a próxima entrada será REAL.")


ATIVAS = set()   # ordens reais em andamento
SOBRE = set()    # ordens que andaram junto com outras (saldo não serve para medir)


def resultado_por_preco(api, ativo, direcao, p_ent, t_ent, valor, pay):
    """Estimativa quando há várias ordens ao mesmo tempo: compara o fechamento da vela
    de entrada com o preço na entrada. Lucro = valor x payout se acertou."""
    exp = t_ent + 60
    while int(api.get_server_timestamp()) < exp + 3 and not E.parar.is_set():
        time.sleep(0.5)
    vs = velas(api, ativo, 4, int(api.get_server_timestamp())) or []
    v = {x["from"]: x for x in vs}.get(t_ent)
    if v is None or p_ent is None:
        return None
    if v["close"] == p_ent:
        return 0.0
    ganhou = (v["close"] > p_ent) == (direcao == "call")
    return round(valor * (pay or 85) / 100, 2) if ganhou else round(-valor, 2)


def ciclo_real(api, c, ativo, direcao, est, tipos=None, pay=None):
    """Retorna True se pelo menos uma ordem foi aberta neste ciclo; False se cancelou/recusou."""
    valor = c["entrada"]
    abriu = False
    for nivel in range(c["martingale"] + 1):
        if E.parar.is_set():
            return abriu
        E.nivel = nivel
        rot = "Entrada" if nivel == 0 else f"Gale {nivel}"
        E.detalhe = f"Enviando ordem REAL ({direcao.upper()}) em {ativo}..."
        lag_agora = time.time() % periodo(est) - ESTRATEGIAS[est]["off"]
        # Entrada inicial: no máximo 28s após o momento ideal
        if nivel == 0 and lag_agora > 28:
            log(f"{ativo}: entrada cancelada: {lag_agora:.0f}s após abertura (limite 28s).")
            return False
        # Gale: só se ainda estiver no começo da nova vela (senão a corretora recusa/atrasa)
        if nivel > 0 and (lag_agora < 0 or lag_agora > 12):
            log(f"{ativo}: Gale {nivel} cancelado — fora da janela ({lag_agora:.1f}s).")
            evento("aviso", f"Gale cancelado em {ativo}",
                   "Já tinha passado do início da vela. Melhor não forçar a ordem.")
            E.losses += 1
            return abriu
        tok = object()
        with E.lock:
            if ATIVAS:
                SOBRE.update(ATIVAS)
                SOBRE.add(tok)
            ATIVAS.add(tok)
        try:
            bal0 = saldo_agora(api)
            tipo, oid = abrir_ordem(api, ativo, direcao, valor, tipos)
            if not oid:
                motivo = getattr(E, "ult_falha", "") or ""
                log(f"{rot}: ordem recusada em {ativo}: {motivo}")
                # Na entrada (nível 0) não enche a tela — o ciclo tenta outro ativo.
                if nivel == 0:
                    return False
                # No Gale: para de insistir neste ativo
                evento("aviso", f"Gale recusado em {ativo}",
                       "A corretora não aceitou a ordem de recuperação. Seguindo em frente.")
                E.losses += 1
                return abriu
            abriu = True
            t_ent = (int(api.get_server_timestamp()) // 60) * 60
            p_ent = preco_atual(api, ativo)
            E.ordens[ativo] = {"ativo": ativo, "dir": direcao, "preco": p_ent, "virtual": False,
                               "expira": t_ent + 60, "valor": valor}
            E.detalhe = f"Ordem REAL aberta: {direcao.upper()} em {ativo}. Aguardando o resultado (1 min)."
            log(f"{rot}: {direcao.upper()} {valor:.2f} em {ativo} ({tipo}) id={oid}")
            atraso = max(time.time() % periodo(est) - ESTRATEGIAS[est]["off"], 0)
            evento("entrada", f"Entrada feita: {dtxt(direcao)} em {ativo}",
                   f"{rot} · ${valor:.2f}" + (f" · confirmada {atraso:.1f}s após abrir a vela" if nivel == 0 else ""))
            estimado = tok in SOBRE
            if estimado:
                lucro = resultado_por_preco(api, ativo, direcao, p_ent, t_ent, valor, pay)
            else:
                lucro = aguardar_resultado(api, bal0, valor)
                if tok in SOBRE:  # outra ordem abriu no meio: o saldo não é confiável
                    lucro = resultado_por_preco(api, ativo, direcao, p_ent, t_ent, valor, pay)
                    estimado = True
            E.ordens.pop(ativo, None)
        finally:
            with E.lock:
                ATIVAS.discard(tok)
                SOBRE.discard(tok)
        if lucro is None:
            log(f"{ativo}: resultado não obtido. Ciclo encerrado.")
            evento("aviso", f"Não consegui ver o resultado em {ativo}", "Confira na IQ Option. O robô seguiu para o próximo sinal.")
            return
        if estimado:
            log(f"{ativo}: resultado ESTIMADO pelo preço (havia outras ordens abertas): {lucro:+.2f}")
        with E.lock:
            E.lucro = round(E.lucro + lucro, 2)
        registrar(ativo, est, direcao, valor, nivel, lucro, t_ent, p_ent)
        nota = " (estimado: várias ordens ao mesmo tempo)" if estimado else ""
        if lucro > 0:
            E.wins += 1
            log(f"WIN +{lucro:.2f} em {ativo} | Lucro da sessão: {E.lucro:.2f}")
            evento("win", f"Ganhou +${lucro:.2f} em {ativo}", f"Lucro total da sessão: ${E.lucro:.2f}" + (f" (recuperou no Gale {nivel})" if nivel else "") + nota)
            if atingiu_stop():
                E.parar.set()
            return abriu
        if lucro == 0:
            log("Empate (reembolsado).")
            evento("info", f"Empate em {ativo}", "O valor foi devolvido. Nem ganhou nem perdeu.")
            return abriu
        log(f"LOSS {lucro:.2f} em {ativo} | Lucro da sessão: {E.lucro:.2f}")
        mais = nivel < c["martingale"]
        evento("loss", f"Perdeu -${abs(lucro):.2f} em {ativo}",
               (f"Vai tentar de novo (Gale {nivel + 1}) com ${round(valor * c['fator'], 2):.2f}." if mais
                else "Acabaram as tentativas deste sinal.") + nota)
        if atingiu_stop():
            E.losses += 1
            E.parar.set()
            return abriu
        valor = round(valor * c["fator"], 2)
    E.losses += 1
    return abriu


def loop_robo():
    pares = E.config.get("pares")
    if pares:
        nomes = ", ".join(f"{x['ativo']}·{ESTRATEGIAS[x['estrategia']]['nome']}" for x in pares[:5])
        if len(pares) > 5:
            nomes += f" +{len(pares)-5}"
        log(f"Robô iniciado com {len(pares)} pares do catálogo.")
        evento("info", f"Robô ligado · {len(pares)} pares", nomes)
    else:
        log("Robô iniciado.")
        evento("info", "Robô ligado",
               ESTRATEGIAS[E.config["estrategia"]]["nome"] + " · " + ", ".join(E.config["ativos"]))
    ultimo = set()
    while not E.parar.is_set():
        try:
            if not garantir_conexao():
                E.situacao = "reconectando"
                E.parar.wait(5)
                continue
            api = E.api
            try:
                PONTE.garantir()
            except Exception:
                pass
            if E.em_curso:
                E.situacao = "operando"
                E.detalhe = "Operação em andamento (1 por vez)."
                E.parar.wait(0.3)
                continue
            E.situacao = "aguardando sinal"
            ts = int(api.get_server_timestamp())
            pares = E.config.get("pares")
            if pares:
                E.detalhe = f"Monitorando {len(pares)} pares (cache)…"
                # Agrupa pares que estão na janela de entrada AGORA
                na_janela = []
                for pitem in pares:
                    est = pitem["estrategia"]
                    ativo = pitem["ativo"]
                    per = periodo(est)
                    off = ESTRATEGIAS[est]["off"]
                    bloco = ts // per
                    pos = ts % per
                    key = (ativo, est, bloco)
                    if key in ultimo:
                        continue
                    if off <= pos <= off + 15:
                        na_janela.append((pitem, bloco, key))
                if na_janela:
                    # Marca todos como tentados neste bloco (não repete)
                    for _, _, key in na_janela:
                        ultimo.add(key)
                    # Avalia sinais de todos (só cache) e monta lista
                    sinais = []
                    for pitem, bloco, _ in na_janela:
                        if ativo_bloqueado(pitem["ativo"]):
                            continue
                        est = pitem["estrategia"]
                        ativo = pitem["ativo"]
                        qtd = _qtd_velas(est, ESTRATEGIAS[est]["grupo"] == "rapida")
                        vs = velas_do_cache(ativo, qtd, max_age=5.0)
                        if not vs:
                            continue
                        s = _avaliar_sinal(est, vs, bloco * periodo(est), ESTRATEGIAS[est]["grupo"] == "rapida")
                        if s:
                            sinais.append((pitem, s, bloco))
                    if sinais:
                        E.situacao = "operando"
                        # no máx 2 tentativas de compra neste minuto
                        for pitem, s, bloco in sinais[:2]:
                            if E.parar.is_set() or E.em_curso:
                                break
                            est = pitem["estrategia"]
                            ativo = pitem["ativo"]
                            lag = time.time() % periodo(est) - ESTRATEGIAS[est]["off"]
                            if lag > 18:
                                break
                            cfg_par = dict(E.config)
                            cfg_par["estrategia"] = est
                            cfg_par["ativos"] = [ativo]
                            cfg_par["pares"] = None
                            # força direção já conhecida: usa executar via _rodar direto
                            abertos = CACHE.get("abertos")
                            tipos = tipos_abertos(abertos, ativo)
                            pay = payout(api, ativo)
                            ms_lag = max(lag, 0)
                            log(f"SINAL {ativo} {s.upper()} ({ESTRATEGIAS[est]['nome']}) {ms_lag:.1f}s")
                            evento("sinal", f"Sinal em {ativo}",
                                   f"{dtxt(s)} · {ESTRATEGIAS[est]['nome']} · {ms_lag:.1f}s. Enviando ordem.")
                            E.em_curso.add(ativo)
                            E.ativo_atual = ativo
                            lv = E.config.get("loss_virtual", 0)
                            virtual = lv > 0 and E.virtual_seq < lv
                            ok = _rodar(api, cfg_par, ativo, s, bloco * periodo(est), est, tipos, virtual, pay)
                            if ok:
                                break
                            log(f"{ativo}: recusada.")
                if len(ultimo) > 400:
                    ultimo = {k for k in ultimo if k[2] >= (ts // 60) - 3}
                pos = int(time.time()) % 60
                if pos >= 58 or pos <= 2:
                    E.parar.wait(0.05)
                elif pos >= 55 or pos <= 14:
                    E.parar.wait(0.12)
                else:
                    E.parar.wait(0.4)
            else:
                est = E.config["estrategia"]
                off = ESTRATEGIAS[est]["off"]
                per = periodo(est)
                E.detalhe = "Aguardando momento de entrada (cache)…"
                bloco = ts // per
                pos = ts % per
                key = ("*", est, bloco)
                if off <= pos <= off + 15 and key not in ultimo:
                    ultimo.add(key)
                    executar_ciclo(api, E.config, bloco * per)
                    E.nivel = 0
                else:
                    falta = (off - pos) % per
                    if falta <= 2:
                        E.parar.wait(0.05)
                    elif falta <= 5:
                        E.parar.wait(0.2)
                    else:
                        E.parar.wait(min(falta - 1.5, 1.0))
        except Exception as e:
            E.ordens.clear()
            log(f"Erro no robô: {e}")
            evento("erro", "Algo deu errado", str(e))
            E.parar.wait(2)
    parar_prefetch()
    E.rodando = False
    E.situacao = "parado"
    E.nivel = 0
    log("Robô parado.")
    evento("info", "Robô desligado", "")



def vigia_conexao():
    """Roda sempre em segundo plano: conecta com as variáveis de ambiente e
    reconecta sozinho se a sessão cair, independente de haver alguém com o site aberto."""
    while True:
        try:
            if not E.manual_off:
                if E.api is None and not E.email and IQ_EMAIL and IQ_SENHA:
                    conta = IQ_CONTA if IQ_CONTA in ("PRACTICE", "REAL") else "PRACTICE"
                    log("Conectando automaticamente com as credenciais do Railway...")
                    api, ok, motivo = conectar_api(IQ_EMAIL, IQ_SENHA, conta)
                    if ok:
                        with E.lock:
                            E.api, E.email, E.senha, E.conta = api, IQ_EMAIL, IQ_SENHA, conta
                            E.saldo = api.get_balance()
                        log(f"Conectado automaticamente na conta {conta}. Saldo: {E.saldo}")
                    else:
                        log(f"Conexão automática falhou: {motivo}")
                elif E.email:
                    garantir_conexao()
                if E.email and E.api is not None:
                    PONTE.garantir()
        except Exception as e:
            log(f"Erro no vigia de conexão: {e}")
        time.sleep(20)


def vigia_cache():
    while True:
        try:
            if E.api is not None:
                # Atualiza lista de abertos longe do segundo 0–12 (não compete com a entrada)
                pos = time.time() % 60
                if pos < 12 or pos > 55:
                    time.sleep(2)
                    continue
                CACHE["abertos"] = mapa_abertos(E.api)
                try:
                    CACHE["pay"] = E.api.get_all_profit() or {}
                except Exception:
                    pass
                CACHE["t"] = time.time()
        except Exception:
            pass
        time.sleep(8 if E.rodando else 30)


@app.on_event("startup")
def ao_iniciar():
    threading.Thread(target=vigia_conexao, daemon=True).start()
    threading.Thread(target=vigia_cache, daemon=True).start()


# ---------------------------------------------------------------- catalogador
def tarefa_catalogo(ativos, gale, qtd):
    E.cat = {"status": "rodando", "itens": [], "msg": "Catalogando...", "quando": ""}
    itens = []
    try:
        ts = int(E.api.get_server_timestamp())
        for a in ativos:
            E.cat["msg"] = f"Baixando velas de {a}..."
            vs = velas(E.api, a, qtd, ts)
            if not vs or len(vs) < 150:
                continue
            for est in ESTRATEGIAS:
                r = backtest(vs, est, gale)
                if r["sinais"] >= 5:
                    r.update({"ativo": a, "estrategia": est,
                              "nome": ESTRATEGIAS[est]["nome"], "grupo": ESTRATEGIAS[est]["grupo"],
                              "velas": len(vs)})
                    itens.append(r)
        itens.sort(key=lambda x: x["taxaG"], reverse=True)
        E.cat = {"status": "pronto", "itens": itens[:120], "gale": gale,
                 "msg": f"{len(itens)} combinações testadas.",
                 "quando": datetime.now(FUSO).strftime("%H:%M:%S")}
        log(f"Catalogação concluída: {len(itens)} combinações.")
    except Exception as e:
        E.cat = {"status": "erro", "itens": [], "msg": str(e), "quando": ""}
        log(f"Erro no catalogador: {e}")


# ---------------------------------------------------------------- modelos
class Login(BaseModel):
    email: str
    senha: str
    conta: str = "PRACTICE"


class ParItem(BaseModel):
    estrategia: str
    ativo: str


class Config(BaseModel):
    estrategia: str = "mhi1"
    ativos: List[str] = ["EURUSD"]
    # Pares (estratégia+ativo) do catálogo. Se preenchido, o robô opera só neles.
    pares: Optional[List[ParItem]] = None
    entrada: float = Field(default=2.0, gt=0)
    martingale: int = Field(default=2, ge=0, le=6)
    fator: float = Field(default=2.0, ge=1.0, le=5.0)
    stop_win: float = Field(default=20.0, gt=0)
    stop_loss: float = Field(default=20.0, gt=0)
    payout_min: float = Field(default=70.0, ge=0, le=100)
    loss_virtual: int = Field(default=0, ge=0, le=20)


class CatReq(BaseModel):
    ativos: List[str]
    gale: int = Field(default=2, ge=0, le=6)
    velas: int = Field(default=1000, ge=200, le=1000)


# ---------------------------------------------------------------- rotas
PAGINA = Path(__file__).with_name("index.html")


@app.get("/", include_in_schema=False)
def raiz():
    if PAGINA.exists():
        return FileResponse(PAGINA, media_type="text/html", headers={"Cache-Control": "no-cache"})
    return {"ok": True, "servico": "Robô IQ Option v2"}


@app.get("/saude")
def saude():
    return {"ok": True, "protegido": bool(ACCESS_TOKEN), "auto_login": bool(IQ_EMAIL and IQ_SENHA)}


@app.post("/conectar", dependencies=[Depends(autenticar)])
def conectar(dados: Login):
    conta = dados.conta.upper()
    if conta not in ("PRACTICE", "REAL"):
        raise HTTPException(400, "Conta deve ser PRACTICE ou REAL.")
    try:
        api, ok, motivo = conectar_api(dados.email.strip(), dados.senha, conta)
    except Exception as e:
        raise HTTPException(500, f"Erro ao conectar: {e}")
    if not ok:
        texto = str(motivo)
        if "2FA" in texto.upper() or "verification" in texto.lower():
            texto = "Conta com verificação em 2 etapas (SMS). Desative-a na IQ Option."
        raise HTTPException(400, f"Login recusado: {texto}")
    with E.lock:
        E.manual_off = False
        E.api, E.email, E.senha, E.conta = api, dados.email.strip(), dados.senha, conta
        E.saldo = api.get_balance()
    log(f"Conectado na conta {conta}. Saldo: {E.saldo}")
    return {"ok": True, "conta": conta, "saldo": E.saldo}


@app.post("/desconectar", dependencies=[Depends(autenticar)])
def desconectar():
    E.parar.set()
    with E.lock:
        E.manual_off = True
        E.api, E.email, E.senha, E.saldo = None, "", "", None
    PONTE.parar()
    log("Desconectado. Credenciais apagadas da memória.")
    return {"ok": True}


@app.post("/iniciar", dependencies=[Depends(autenticar)])
def iniciar(cfg: Config):
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    if E.rodando:
        raise HTTPException(409, "O robô já está rodando.")
    pares = None
    if cfg.pares:
        pares = []
        for pitem in cfg.pares:
            est = (pitem.estrategia or "").strip()
            at = (pitem.ativo or "").strip().upper()
            if est in ESTRATEGIAS and at:
                pares.append({"estrategia": est, "ativo": at})
        seen, uniq = set(), []
        for pitem in pares:
            k = (pitem["estrategia"], pitem["ativo"])
            if k not in seen:
                seen.add(k)
                uniq.append(pitem)
        pares = uniq
        if not pares:
            raise HTTPException(400, "Nenhum par válido (estratégia+ativo).")
        ativos = [x["ativo"] for x in pares]
        est_pri = pares[0]["estrategia"]
    else:
        if cfg.estrategia not in ESTRATEGIAS:
            raise HTTPException(400, "Estratégia inválida.")
        ativos = [a.strip().upper() for a in cfg.ativos if a.strip()]
        if not ativos:
            raise HTTPException(400, "Escolha ao menos um ativo.")
        est_pri = cfg.estrategia
    E.config = cfg.model_dump()
    E.config["estrategia"] = est_pri
    E.config["ativos"] = ativos
    E.config["pares"] = pares
    E.lucro, E.wins, E.losses, E.nivel = 0.0, 0, 0, 0
    E.virtual_seq, E.virt_wins, E.virt_losses = 0, 0, 0
    E.hist.clear()
    E.curva.clear()
    E.eventos.clear()
    E.em_curso.clear()
    E.ordens.clear()
    E.parar.clear()
    E.rodando = True
    # Aquece a ponte de compra e o cache de velas ANTES do loop (entrada sem delay)
    try:
        PONTE.garantir()
    except Exception as e:
        log(f"Aviso ponte: {e}")
    iniciar_prefetch()
    # Pré-carrega velas dos ativos agora (bloqueia no máximo ~6s)
    try:
        lista = list({*(ativos or []), *([x["ativo"] for x in (pares or [])])})
        with ThreadPoolExecutor(max_workers=min(6, max(1, len(lista)))) as pool:
            list(pool.map(lambda a: atualizar_velas_ativo(E.api, a, 40), lista[:20]))
        log(f"Cache inicial: {len(CACHE.get('candles') or {})} ativos com velas.")
    except Exception as e:
        log(f"Cache inicial falhou: {e}")
    E.thread = threading.Thread(target=loop_robo, daemon=True)
    E.thread.start()
    if pares:
        desc = ", ".join(f"{x['ativo']}/{ESTRATEGIAS[x['estrategia']]['nome']}" for x in pares[:8])
        if len(pares) > 8:
            desc += f" +{len(pares)-8}"
        log(f"Config: {len(pares)} pares do catálogo | {desc} | entrada {cfg.entrada} | "
            f"gale {cfg.martingale}x{cfg.fator} | payout mín {cfg.payout_min}% | "
            f"loss virtual {cfg.loss_virtual}")
    else:
        log(f"Config: {ESTRATEGIAS[est_pri]['nome']} | {ativos} | entrada {cfg.entrada} | "
            f"gale {cfg.martingale}x{cfg.fator} | payout mín {cfg.payout_min}% | "
            f"loss virtual {cfg.loss_virtual}")
    return {"ok": True}


@app.post("/parar", dependencies=[Depends(autenticar)])
def parar():
    E.parar.set()
    parar_prefetch()
    return {"ok": True}


@app.post("/catalogar", dependencies=[Depends(autenticar)])
def catalogar(req: CatReq):
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    if E.cat.get("status") == "rodando":
        raise HTTPException(409, "Catalogação em andamento.")
    ativos = [a.strip().upper() for a in req.ativos if a.strip()]
    if not ativos:
        raise HTTPException(400, "Escolha ao menos um ativo.")
    threading.Thread(target=tarefa_catalogo, args=(ativos, req.gale, req.velas), daemon=True).start()
    return {"ok": True}


@app.get("/catalogo", dependencies=[Depends(autenticar)])
def catalogo():
    return E.cat


@app.get("/velas", dependencies=[Depends(autenticar)])
def velas_grafico(ativo: str, n: int = 30):
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    n = max(10, min(n, 200))
    ativo = ativo.strip().upper()
    c = VCACHE.get((ativo, n))
    if c and time.time() - c[0] < 1.2:
        out = c[1]
    else:
        ts = int(E.api.get_server_timestamp())
        vs = velas(E.api, ativo, n, ts) or []
        out = [{"t": v["from"], "o": v["open"], "h": v["max"], "l": v["min"], "c": v["close"]} for v in vs]
        VCACHE[(ativo, n)] = (time.time(), out)
    marcas = [{"t": h["t"], "dir": h["direcao"], "res": h["resultado"], "virtual": bool(h.get("virtual")), "preco": h.get("preco")}
              for h in E.hist if h.get("t") and h["ativo"] == ativo]
    ordem = E.ordens.get(ativo)
    return {"ativo": ativo, "velas": out, "marcas": marcas, "ordem": ordem}


@app.post("/testar_ordem", dependencies=[Depends(autenticar)])
def testar_ordem(ativo: str):
    """Compra de teste de $1 (só conta DEMO), pela mesma ponte iqair que o robô usa."""
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    if E.conta != "PRACTICE":
        raise HTTPException(400, "O teste só roda na conta DEMO.")
    ativo = ativo.strip().upper()
    t0 = time.time()
    tipo, oid = abrir_ordem(E.api, ativo, "call", 1, None)
    seg = round(time.time() - t0, 1)
    if tipo:
        return {"ok": True, "msg": f"[{ativo}] Ordem de teste aceita pela iqair (id {oid}) em {seg}s."}
    return {"ok": False, "msg": f"[{ativo}] Recusada em {seg}s. Resposta: {getattr(E, 'ult_falha', '')}"}


@app.get("/abertos", dependencies=[Depends(autenticar)])
def abertos_agora():
    m = CACHE["abertos"]
    if not m:
        return {"t": 0, "turbo": [], "digital": []}
    return {"t": CACHE["t"], "turbo": sorted(m["turbo"]), "digital": sorted(m["digital"])}


@app.get("/status", dependencies=[Depends(autenticar)])
def status():
    conectado = False
    if E.api is not None:
        try:
            conectado = bool(E.api.check_connect())
            if conectado:
                E.saldo = E.api.get_balance()
        except Exception:
            conectado = False
    est = E.config.get("estrategia")
    proxima = None
    if E.rodando and est in ESTRATEGIAS:
        per = periodo(est)
        pos = int(time.time()) % per
        off = ESTRATEGIAS[est]["off"]
        proxima = off - pos if pos <= off else per - pos + off
    dec = E.wins + E.losses
    lv = E.config.get("loss_virtual", 0)
    modo = None
    if E.rodando:
        if lv == 0:
            modo = "real"
        elif E.virtual_seq < lv:
            modo = f"virtual {E.virtual_seq}/{lv}"
        else:
            modo = "REAL no próximo sinal"
    if not E.rodando:
        explica = ""
    elif lv == 0:
        explica = "Loss virtual desligado: todas as entradas são reais."
    elif E.virtual_seq < lv:
        explica = (f"Loss virtual ligado: o robô simula as entradas, sem usar saldo. Já deu {E.virtual_seq} de {lv} "
                   f"losses virtuais seguidos. Quando chegar em {lv}, o próximo sinal entra com dinheiro de verdade.")
    else:
        explica = f"Já deu {lv} losses virtuais seguidos: o PRÓXIMO SINAL será uma entrada REAL."
    return {
        "detalhe": E.detalhe, "explica": explica,
        "modo": modo, "virt_wins": E.virt_wins, "virt_losses": E.virt_losses,
        "ativo_atual": E.ativo_atual,
        "conectado": conectado, "auto_login": bool(IQ_EMAIL and IQ_SENHA), "conta": E.conta, "rodando": E.rodando,
        "situacao": E.situacao, "saldo": E.saldo, "lucro": E.lucro,
        "wins": E.wins, "losses": E.losses, "nivel": E.nivel,
        "taxa": round(100 * E.wins / dec, 1) if dec else None,
        "estrategia": est,
        "estrategia_nome": (
            (f"{len(E.config['pares'])} pares do catálogo" if E.config.get("pares") else None)
            or (ESTRATEGIAS[est]["nome"] if est in ESTRATEGIAS else None)
        ),
        "pares": E.config.get("pares") or [],
        "ativos": E.config.get("ativos", []), "config": E.config,
        "proxima_em": proxima, "historico": list(E.hist),
        "curva": list(E.curva), "catalogo": E.cat.get("status"),
        "logs": list(E.logs)[-80:], "eventos": list(E.eventos)[:40],
    }

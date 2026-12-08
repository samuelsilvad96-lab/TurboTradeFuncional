"""
Robô IQ Option v2 - FastAPI (Railway)
Estratégias: MHI 1/2/3 (minoria), MHI 1 maioria, C3 (Três Vizinhos)
Recursos: vários ativos, payout mínimo, Martingale, Stop Win/Loss,
          catalogador (backtest nas velas recentes), histórico e curva de lucro.
Credenciais ficam só na RAM. Defina ACCESS_TOKEN no Railway para proteger a API (opcional).
"""
import hmac
import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from iqoptionapi.stable_api import IQ_Option

logging.getLogger("iqoptionapi").setLevel(logging.ERROR)

ACCESS_TOKEN = os.getenv("ACCESS_TOKEN", "")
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
    "mhi1": {"nome": "MHI 1 (minoria)", "off": 0},
    "mhi2": {"nome": "MHI 2 (minoria, entra na 2ª vela)", "off": 60},
    "mhi3": {"nome": "MHI 3 (minoria, entra na 3ª vela)", "off": 120},
    "mhi1_maioria": {"nome": "MHI 1 (maioria)", "off": 0},
    "c3": {"nome": "C3 / Três Vizinhos (segue a 3ª vela)", "off": 180},
}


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


def backtest(velas: list, est: str, gale: int) -> dict:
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
        self.rodando = False
        self.situacao = "parado"
        self.lucro = 0.0
        self.wins = 0
        self.losses = 0
        self.nivel = 0
        self.ativo_atual = None
        self.virtual_seq = 0
        self.virt_wins = 0
        self.virt_losses = 0
        self.saldo = None
        self.logs = deque(maxlen=200)
        self.hist = deque(maxlen=60)
        self.curva = deque(maxlen=200)
        self.cat = {"status": "vazio", "itens": [], "msg": "", "quando": ""}


E = Estado()


def log(msg: str):
    linha = f"[{datetime.now(FUSO).strftime('%H:%M:%S')}] {msg}"
    E.logs.append(linha)
    print(linha, flush=True)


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
        for t in range(1, 6):
            try:
                api, ok, motivo = conectar_api(E.email, E.senha, E.conta)
                if ok:
                    E.api = api
                    log("Reconectado com sucesso.")
                    return True
                log(f"Reconexão falhou: {motivo}")
            except Exception as e:
                log(f"Erro ao reconectar: {e}")
            time.sleep(min(5 * t, 30))
        return False


def velas(api, ativo, qtd, ts):
    with E.api_lock:
        return api.get_candles(ativo, 60, qtd, ts)


def payout(api, ativo) -> Optional[float]:
    try:
        p = api.get_all_profit().get(ativo)
        if p:
            return round(100 * max(p.get("turbo") or 0, p.get("binary") or 0), 1)
    except Exception:
        pass
    return None


# ---------------------------------------------------------------- operação
def abrir_ordem(api, ativo, direcao, valor):
    try:
        ok, oid = api.buy(valor, ativo, direcao, 1)
        if ok:
            return "binaria", oid
    except Exception as e:
        log(f"Erro na binária: {e}")
    try:
        ok, oid = api.buy_digital_spot(ativo, valor, direcao, 1)
        if ok and isinstance(oid, int):
            return "digital", oid
    except Exception as e:
        log(f"Erro na digital: {e}")
    return None, None


def aguardar_resultado(api, tipo, oid):
    if tipo == "binaria":
        return api.check_win_v3(oid)
    limite = time.time() + 240
    while time.time() < limite:
        feito, lucro = api.check_win_digital_v2(oid)
        if feito:
            return lucro
        time.sleep(1)
    return None


def atingiu_stop() -> bool:
    c = E.config
    if E.lucro >= c["stop_win"]:
        log(f"STOP WIN atingido (+{E.lucro:.2f}). Robô parado.")
        return True
    if E.lucro <= -c["stop_loss"]:
        log(f"STOP LOSS atingido ({E.lucro:.2f}). Robô parado.")
        return True
    return False


def registrar(ativo, est, direcao, valor, nivel, lucro, t=None):
    E.hist.appendleft({
        "hora": datetime.now(FUSO).strftime("%H:%M:%S"), "ativo": ativo,
        "estrategia": est, "direcao": direcao, "valor": valor, "nivel": nivel,
        "resultado": "WIN" if lucro > 0 else ("EMPATE" if lucro == 0 else "LOSS"),
        "lucro": round(lucro, 2), "t": t,
    })
    E.curva.append(E.lucro)


def executar_ciclo(api, c, bs):
    est = c["estrategia"]
    ts = int(api.get_server_timestamp())
    escolhido = None
    for a in c["ativos"]:
        pay = payout(api, a)
        if pay is not None and pay < c["payout_min"]:
            continue
        vs = velas(api, a, 8, ts)
        if not vs:
            continue
        d = {v["from"]: v for v in vs}
        s = sinal(est, d.get, bs)
        if s:
            escolhido = (a, s, pay)
            break
    if not escolhido:
        log("Sem sinal neste bloco (doji, payout baixo ou ativo indisponível).")
        return
    ativo, direcao, pay = escolhido
    E.ativo_atual = ativo
    log(f"Sinal {ESTRATEGIAS[est]['nome']} em {ativo}: {direcao.upper()} (payout {pay}%)")
    lv = c.get("loss_virtual", 0)
    if lv > 0 and E.virtual_seq < lv:
        ciclo_virtual(api, c, ativo, direcao, bs, est)
        return
    ciclo_real(api, c, ativo, direcao, est)
    if lv > 0:
        E.virtual_seq = 0
        log("Operação real concluída. Voltando ao modo virtual.")


def ciclo_virtual(api, c, ativo, direcao, bs, est):
    """Entrada simulada: não gasta saldo. Confere o resultado pela vela de entrada."""
    lv = c["loss_virtual"]
    t0 = bs + ESTRATEGIAS[est]["off"]
    log(f"[VIRTUAL] {direcao.upper()} em {ativo} (losses seguidos: {E.virtual_seq}/{lv})")
    while not E.parar.is_set() and int(api.get_server_timestamp()) < t0 + 62:
        E.parar.wait(1)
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
        "resultado": res, "lucro": 0, "virtual": True, "t": t0,
    })
    log(f"[VIRTUAL] {res} (losses seguidos: {E.virtual_seq}/{lv})")
    if E.virtual_seq >= lv:
        log(f"{lv} losses virtuais seguidos: a próxima entrada será REAL.")


def ciclo_real(api, c, ativo, direcao, est):
    valor = c["entrada"]
    for nivel in range(c["martingale"] + 1):
        if E.parar.is_set():
            return
        E.nivel = nivel
        rot = "Entrada" if nivel == 0 else f"Gale {nivel}"
        tipo, oid = abrir_ordem(api, ativo, direcao, valor)
        if not oid:
            log(f"{rot}: ordem recusada (mercado fechado ou saldo insuficiente).")
            return
        t_ent = (int(api.get_server_timestamp()) // 60) * 60
        log(f"{rot}: {direcao.upper()} {valor:.2f} em {ativo} ({tipo}) id={oid}")
        lucro = aguardar_resultado(api, tipo, oid)
        if lucro is None:
            log("Resultado não obtido. Ciclo encerrado.")
            return
        with E.lock:
            E.lucro = round(E.lucro + lucro, 2)
        registrar(ativo, est, direcao, valor, nivel, lucro, t_ent)
        if lucro > 0:
            E.wins += 1
            log(f"WIN +{lucro:.2f} | Lucro da sessão: {E.lucro:.2f}")
            return
        if lucro == 0:
            log("Empate (reembolsado).")
            return
        log(f"LOSS {lucro:.2f} | Lucro da sessão: {E.lucro:.2f}")
        if atingiu_stop():
            E.losses += 1
            E.parar.set()
            return
        valor = round(valor * c["fator"], 2)
    E.losses += 1


def loop_robo():
    log("Robô iniciado.")
    ultimo = -1
    while not E.parar.is_set():
        try:
            if not garantir_conexao():
                E.situacao = "reconectando"
                E.parar.wait(10)
                continue
            api = E.api
            off = ESTRATEGIAS[E.config["estrategia"]]["off"]
            E.situacao = "aguardando sinal"
            ts = int(api.get_server_timestamp())
            bloco = ts // 300
            pos = ts % 300
            if off <= pos <= off + 8 and bloco != ultimo:
                ultimo = bloco
                E.situacao = "operando"
                executar_ciclo(api, E.config, bloco * 300)
                E.nivel = 0
            else:
                E.parar.wait(0.5)
        except Exception as e:
            log(f"Erro no robô: {e}")
            E.parar.wait(3)
    E.rodando = False
    E.situacao = "parado"
    E.nivel = 0
    log("Robô parado.")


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
                              "nome": ESTRATEGIAS[est]["nome"], "velas": len(vs)})
                    itens.append(r)
        itens.sort(key=lambda x: x["taxaG"], reverse=True)
        E.cat = {"status": "pronto", "itens": itens[:60], "gale": gale,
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


class Config(BaseModel):
    estrategia: str = "mhi1"
    ativos: List[str] = ["EURUSD"]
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
@app.get("/")
def raiz():
    return {"ok": True, "servico": "Robô IQ Option v2"}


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
        E.api, E.email, E.senha, E.conta = api, dados.email.strip(), dados.senha, conta
        E.saldo = api.get_balance()
    log(f"Conectado na conta {conta}. Saldo: {E.saldo}")
    return {"ok": True, "conta": conta, "saldo": E.saldo}


@app.post("/desconectar", dependencies=[Depends(autenticar)])
def desconectar():
    E.parar.set()
    with E.lock:
        E.api, E.email, E.senha, E.saldo = None, "", "", None
    log("Desconectado. Credenciais apagadas da memória.")
    return {"ok": True}


@app.post("/iniciar", dependencies=[Depends(autenticar)])
def iniciar(cfg: Config):
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    if E.rodando:
        raise HTTPException(409, "O robô já está rodando.")
    if cfg.estrategia not in ESTRATEGIAS:
        raise HTTPException(400, "Estratégia inválida.")
    ativos = [a.strip().upper() for a in cfg.ativos if a.strip()][:10]
    if not ativos:
        raise HTTPException(400, "Escolha ao menos um ativo.")
    E.config = cfg.model_dump()
    E.config["ativos"] = ativos
    E.lucro, E.wins, E.losses, E.nivel = 0.0, 0, 0, 0
    E.virtual_seq, E.virt_wins, E.virt_losses = 0, 0, 0
    E.hist.clear()
    E.curva.clear()
    E.parar.clear()
    E.rodando = True
    E.thread = threading.Thread(target=loop_robo, daemon=True)
    E.thread.start()
    log(f"Config: {ESTRATEGIAS[cfg.estrategia]['nome']} | {ativos} | entrada {cfg.entrada} | "
        f"gale {cfg.martingale}x{cfg.fator} | payout mín {cfg.payout_min}% | "
        f"loss virtual {cfg.loss_virtual}")
    return {"ok": True}


@app.post("/parar", dependencies=[Depends(autenticar)])
def parar():
    E.parar.set()
    return {"ok": True}


@app.post("/catalogar", dependencies=[Depends(autenticar)])
def catalogar(req: CatReq):
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    if E.cat.get("status") == "rodando":
        raise HTTPException(409, "Catalogação em andamento.")
    ativos = [a.strip().upper() for a in req.ativos if a.strip()][:10]
    if not ativos:
        raise HTTPException(400, "Escolha ao menos um ativo.")
    threading.Thread(target=tarefa_catalogo, args=(ativos, req.gale, req.velas), daemon=True).start()
    return {"ok": True}


@app.get("/catalogo", dependencies=[Depends(autenticar)])
def catalogo():
    return E.cat


@app.get("/velas", dependencies=[Depends(autenticar)])
def velas_grafico(ativo: str, n: int = 60):
    if E.api is None:
        raise HTTPException(400, "Conecte-se primeiro.")
    n = max(10, min(n, 200))
    ativo = ativo.strip().upper()
    ts = int(E.api.get_server_timestamp())
    vs = velas(E.api, ativo, n, ts) or []
    out = [{"t": v["from"], "o": v["open"], "h": v["max"], "l": v["min"], "c": v["close"]} for v in vs]
    marcas = [{"t": h["t"], "dir": h["direcao"], "res": h["resultado"], "virtual": bool(h.get("virtual"))}
              for h in E.hist if h.get("t") and h["ativo"] == ativo]
    return {"ativo": ativo, "velas": out, "marcas": marcas}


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
        pos = int(time.time()) % 300
        off = ESTRATEGIAS[est]["off"]
        proxima = off - pos if pos <= off else 300 - pos + off
    dec = E.wins + E.losses
    lv = E.config.get("loss_virtual", 0)
    modo = None
    if E.rodando:
        if lv == 0:
            modo = "real"
        elif E.virtual_seq < lv:
            modo = f"virtual {E.virtual_seq}/{lv}"
        else:
            modo = "REAL na próxima"
    return {
        "modo": modo, "virt_wins": E.virt_wins, "virt_losses": E.virt_losses,
        "ativo_atual": E.ativo_atual,
        "conectado": conectado, "conta": E.conta, "rodando": E.rodando,
        "situacao": E.situacao, "saldo": E.saldo, "lucro": E.lucro,
        "wins": E.wins, "losses": E.losses, "nivel": E.nivel,
        "taxa": round(100 * E.wins / dec, 1) if dec else None,
        "estrategia": est,
        "estrategia_nome": ESTRATEGIAS[est]["nome"] if est in ESTRATEGIAS else None,
        "ativos": E.config.get("ativos", []), "config": E.config,
        "proxima_em": proxima, "historico": list(E.hist),
        "curva": list(E.curva), "catalogo": E.cat.get("status"),
        "logs": list(E.logs)[-80:],
    }

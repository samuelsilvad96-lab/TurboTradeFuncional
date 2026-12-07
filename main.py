"""
Robô IQ Option (MHI M1 + Martingale) - Backend FastAPI para Railway.

- Credenciais ficam SOMENTE na memória RAM (nunca em arquivo/código).
- O robô roda em uma thread de fundo: continua mesmo com o site fechado.
- Proteção opcional: defina a variável ACCESS_TOKEN no Railway e o painel
  enviará esse token no cabeçalho X-Token (evita que estranhos usem seu robô).
"""
import hmac
import logging
import os
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from iqoptionapi.stable_api import IQ_Option

logging.getLogger("iqoptionapi").setLevel(logging.ERROR)

ACCESS_TOKEN = os.getenv("ACCESS_TOKEN", "")
FUSO = timezone(timedelta(hours=-3))  # horário de Brasília nos logs

app = FastAPI(title="Robô IQ Option")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


def autenticar(x_token: Optional[str] = Header(default=None)):
    if ACCESS_TOKEN and not hmac.compare_digest(x_token or "", ACCESS_TOKEN):
        raise HTTPException(status_code=401, detail="Token inválido.")


# --------------------------------------------------------------------------
# Estado global (somente RAM)
# --------------------------------------------------------------------------
class Estado:
    def __init__(self):
        self.lock = threading.RLock()
        self.api: Optional[IQ_Option] = None
        self.email = ""
        self.senha = ""
        self.conta = "PRACTICE"
        self.config = {}
        self.thread: Optional[threading.Thread] = None
        self.parar = threading.Event()
        self.rodando = False
        self.situacao = "parado"
        self.lucro = 0.0
        self.wins = 0
        self.losses = 0
        self.nivel = 0
        self.saldo = None
        self.logs = deque(maxlen=200)


E = Estado()


def log(msg: str):
    linha = f"[{datetime.now(FUSO).strftime('%H:%M:%S')}] {msg}"
    E.logs.append(linha)
    print(linha, flush=True)


# --------------------------------------------------------------------------
# Conexão e reconexão
# --------------------------------------------------------------------------
def conectar_api(email: str, senha: str, conta: str):
    api = IQ_Option(email, senha)
    ok, motivo = api.connect()
    if ok:
        api.change_balance(conta)
    return api, ok, motivo


def garantir_conexao() -> bool:
    """Confere a conexão e reconecta sozinho se caiu."""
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
        for tentativa in range(1, 6):
            if E.parar.is_set() and not E.rodando:
                return False
            try:
                api, ok, motivo = conectar_api(E.email, E.senha, E.conta)
                if ok:
                    E.api = api
                    log("Reconectado com sucesso.")
                    return True
                log(f"Reconexão falhou: {motivo}")
            except Exception as e:
                log(f"Erro ao reconectar: {e}")
            time.sleep(min(5 * tentativa, 30))
        log("Não foi possível reconectar. Nova tentativa em instantes.")
        return False


# --------------------------------------------------------------------------
# Estratégia MHI (minoria das 3 últimas velas M1 do bloco de 5 minutos)
# --------------------------------------------------------------------------
def sinal_mhi(api, ativo: str) -> Optional[str]:
    ts = int(api.get_server_timestamp())
    velas = api.get_candles(ativo, 60, 6, ts)
    inicio_atual = (ts // 60) * 60
    fechadas = [v for v in velas if v["from"] < inicio_atual][-3:]
    if len(fechadas) < 3:
        return None
    cores = []
    for v in fechadas:
        if v["close"] > v["open"]:
            cores.append("call")
        elif v["close"] < v["open"]:
            cores.append("put")
        else:
            return None  # doji: sem sinal
    verdes = cores.count("call")
    # entra na cor minoritária (contra a maioria)
    return "put" if verdes >= 2 else "call"


# --------------------------------------------------------------------------
# Execução de ordens
# --------------------------------------------------------------------------
def abrir_ordem(api, ativo: str, direcao: str, valor: float):
    """Tenta binária (1 min); se falhar, tenta digital. Retorna (tipo, id)."""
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


def aguardar_resultado(api, tipo: str, oid) -> Optional[float]:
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


def executar_ciclo(api, c: dict):
    ativo = c["ativo"]
    direcao = sinal_mhi(api, ativo)
    if not direcao:
        log("Sem sinal (vela doji ou dados insuficientes). Aguardando próximo bloco.")
        return
    log(f"Sinal MHI em {ativo}: {direcao.upper()}")
    valor = c["entrada"]
    for nivel in range(c["martingale"] + 1):
        if E.parar.is_set():
            return
        E.nivel = nivel
        rotulo = "Entrada" if nivel == 0 else f"Gale {nivel}"
        tipo, oid = abrir_ordem(api, ativo, direcao, valor)
        if not oid:
            log(f"{rotulo}: ordem recusada (mercado fechado ou saldo insuficiente).")
            return
        log(f"{rotulo}: {direcao.upper()} R$ {valor:.2f} ({tipo}) id={oid}")
        lucro = aguardar_resultado(api, tipo, oid)
        if lucro is None:
            log("Resultado não obtido. Ciclo encerrado.")
            return
        with E.lock:
            E.lucro = round(E.lucro + lucro, 2)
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
    E.losses += 1  # perdeu todos os níveis do ciclo
    E.nivel = 0


def loop_robo():
    log("Robô iniciado.")
    ultimo_bloco = -1
    while not E.parar.is_set():
        try:
            if not garantir_conexao():
                E.situacao = "reconectando"
                E.parar.wait(10)
                continue
            E.situacao = "aguardando sinal"
            api = E.api
            ts = int(api.get_server_timestamp())
            bloco = ts // 300
            # entra no início de cada bloco de 5 min (minutos 0,5,10...)
            if ts % 300 <= 8 and bloco != ultimo_bloco:
                ultimo_bloco = bloco
                E.situacao = "operando"
                executar_ciclo(api, E.config)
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


# --------------------------------------------------------------------------
# Modelos
# --------------------------------------------------------------------------
class Login(BaseModel):
    email: str
    senha: str
    conta: str = "PRACTICE"


class Config(BaseModel):
    ativo: str = "EURUSD"
    entrada: float = Field(default=2.0, gt=0)
    martingale: int = Field(default=2, ge=0, le=6)
    fator: float = Field(default=2.0, ge=1.0, le=5.0)
    stop_win: float = Field(default=20.0, gt=0)
    stop_loss: float = Field(default=20.0, gt=0)


# --------------------------------------------------------------------------
# Rotas
# --------------------------------------------------------------------------
@app.get("/")
def raiz():
    return {"ok": True, "servico": "Robô IQ Option"}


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
        raise HTTPException(400, "Conecte-se primeiro em /conectar.")
    if E.rodando:
        raise HTTPException(409, "O robô já está rodando.")
    E.config = cfg.model_dump()
    E.config["ativo"] = cfg.ativo.strip().upper()
    E.lucro, E.wins, E.losses, E.nivel = 0.0, 0, 0, 0
    E.parar.clear()
    E.rodando = True
    E.thread = threading.Thread(target=loop_robo, daemon=True)
    E.thread.start()
    log(f"Config: {E.config}")
    return {"ok": True}


@app.post("/parar", dependencies=[Depends(autenticar)])
def parar():
    E.parar.set()
    return {"ok": True}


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
    return {
        "conectado": conectado,
        "conta": E.conta,
        "rodando": E.rodando,
        "situacao": E.situacao,
        "saldo": E.saldo,
        "lucro": E.lucro,
        "wins": E.wins,
        "losses": E.losses,
        "nivel": E.nivel,
        "config": E.config,
        "logs": list(E.logs)[-80:],
    }

"""Robô IQ Option v3 - FastAPI (Railway). Núcleo em motor.py / estrategias.py.
Variáveis do Railway: IQ_EMAIL, IQ_SENHA, IQ_CONTA (PRACTICE/REAL) = conecta sozinho; ACCESS_TOKEN = protege a API."""
import hmac
import os
import threading
import time
from pathlib import Path
from typing import List, Optional

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

import motor
from estrategias import ESTRATEGIAS

ACCESS_TOKEN = os.getenv("ACCESS_TOKEN", "")
IQ_EMAIL = os.getenv("IQ_EMAIL", "").strip()
IQ_SENHA = os.getenv("IQ_SENHA", "")
IQ_CONTA = os.getenv("IQ_CONTA", "PRACTICE").strip().upper()

R = motor.Robo()
app = FastAPI(title="Robô IQ Option v3")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=False,
                   allow_methods=["*"], allow_headers=["*"])


def autenticar(x_token: Optional[str] = Header(default=None)):
    if ACCESS_TOKEN and not hmac.compare_digest(x_token or "", ACCESS_TOKEN):
        raise HTTPException(status_code=401, detail="Token inválido.")


@app.on_event("startup")
def ao_iniciar():
    threading.Thread(target=R.vigia, args=(IQ_EMAIL, IQ_SENHA, IQ_CONTA), daemon=True).start()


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
    pares: Optional[List[ParItem]] = None
    entrada: float = Field(default=2.0, gt=0)
    martingale: int = Field(default=2, ge=0, le=6)
    fator: float = Field(default=2.0, ge=1.0, le=5.0)
    stop_win: float = Field(default=20.0, gt=0)
    stop_loss: float = Field(default=20.0, gt=0)
    payout_min: float = Field(default=70.0, ge=0, le=100)
    loss_virtual: int = Field(default=0, ge=0, le=20)
    simultaneas: int = Field(default=2, ge=1, le=6)
    atraso_max: float = Field(default=6.0, ge=1, le=25)
    auto: bool = False
    taxa_min: float = Field(default=62.0, ge=50, le=95)
    max_pares: int = Field(default=6, ge=1, le=12)


class CatReq(BaseModel):
    ativos: List[str]
    gale: int = Field(default=2, ge=0, le=6)
    velas: int = Field(default=1000, ge=200, le=1000)


PAGINA = Path(__file__).with_name("index.html")


@app.get("/", include_in_schema=False)
def raiz():
    if PAGINA.exists():
        return FileResponse(PAGINA, media_type="text/html", headers={"Cache-Control": "no-cache"})
    return {"ok": True, "servico": "Robô IQ Option v3"}


@app.get("/saude")
def saude():
    return {"ok": True, "protegido": bool(ACCESS_TOKEN), "auto_login": bool(IQ_EMAIL and IQ_SENHA)}


@app.post("/conectar", dependencies=[Depends(autenticar)])
def conectar(d: Login):
    conta = d.conta.upper()
    if conta not in ("PRACTICE", "REAL"):
        raise HTTPException(400, "Conta deve ser PRACTICE ou REAL.")
    try:
        ok, motivo = R.login(d.email.strip(), d.senha, conta)
    except Exception as e:
        raise HTTPException(500, f"Erro ao conectar: {e}")
    if not ok:
        t = str(motivo)
        if "2FA" in t.upper() or "verification" in t.lower():
            t = "Conta com verificação em 2 etapas (SMS). Desative-a na IQ Option."
        raise HTTPException(400, f"Login recusado: {t}")
    return {"ok": True, "conta": conta, "saldo": R.saldo}


@app.post("/desconectar", dependencies=[Depends(autenticar)])
def desconectar():
    R.logout()
    return {"ok": True}


@app.post("/iniciar", dependencies=[Depends(autenticar)])
def iniciar(cfg: Config):
    if not R.online:
        raise HTTPException(400, "Conecte-se primeiro.")
    if R.rodando:
        raise HTTPException(409, "O robô já está rodando.")
    pares, vistos = [], set()
    if cfg.auto:
        pass
    elif cfg.pares:
        for p in cfg.pares:
            est, at = (p.estrategia or "").strip(), (p.ativo or "").strip().upper()
            if est in ESTRATEGIAS and at and (est, at) not in vistos:
                vistos.add((est, at))
                pares.append({"estrategia": est, "ativo": at})
        if not pares:
            raise HTTPException(400, "Nenhum par válido (estratégia+ativo).")
    else:
        if cfg.estrategia not in ESTRATEGIAS:
            raise HTTPException(400, "Estratégia inválida.")
        ats = [a.strip().upper() for a in cfg.ativos if a.strip()]
        if not ats:
            raise HTTPException(400, "Escolha ao menos um ativo.")
        pares = [{"estrategia": cfg.estrategia, "ativo": a} for a in dict.fromkeys(ats)]
    R.iniciar(cfg.model_dump(exclude={"pares", "ativos"}), pares)
    return {"ok": True}


@app.post("/parar", dependencies=[Depends(autenticar)])
def parar():
    R.parar()
    return {"ok": True}


@app.post("/catalogar", dependencies=[Depends(autenticar)])
def catalogar(req: CatReq):
    if not R.online:
        raise HTTPException(400, "Conecte-se primeiro.")
    if R.cat.get("status") == "rodando":
        raise HTTPException(409, "Catalogação em andamento.")
    ativos = [a.strip().upper() for a in req.ativos if a.strip()]
    if not ativos:
        raise HTTPException(400, "Escolha ao menos um ativo.")
    threading.Thread(target=R.catalogar, args=(ativos, req.gale, req.velas), daemon=True).start()
    return {"ok": True}


@app.get("/catalogo", dependencies=[Depends(autenticar)])
def catalogo():
    return R.cat


@app.get("/velas", dependencies=[Depends(autenticar)])
def velas_grafico(ativo: str, n: int = 30):
    if not R.online:
        raise HTTPException(400, "Conecte-se primeiro.")
    n = max(10, min(n, 150))
    ativo = ativo.strip().upper()
    R.feed.garantir([ativo])  # o gráfico também liga o stream desse ativo
    vs = R.velas.lista(ativo, n)
    out = [{"t": v["from"], "o": v["open"], "h": v["max"], "l": v["min"], "c": v["close"]} for v in vs]
    marcas = [{"t": h["t"], "dir": h["direcao"], "res": h["resultado"], "virtual": bool(h.get("virtual")),
               "preco": h.get("preco")} for h in list(R.hist) if h.get("t") and h["ativo"] == ativo]
    ordem = R.ordens.get(ativo) or R.ordens.get(ativo + "#v")
    return {"ativo": ativo, "velas": out, "marcas": marcas, "ordem": ordem}


@app.post("/testar_ordem", dependencies=[Depends(autenticar)])
def testar_ordem(ativo: str):
    if not R.online:
        raise HTTPException(400, "Conecte-se primeiro.")
    if R.corr.conta != "PRACTICE":
        raise HTTPException(400, "O teste só roda na conta DEMO.")
    return R.testar_ordem(ativo.strip().upper())


@app.post("/testar_stream", dependencies=[Depends(autenticar)])
def testar_stream(ativo: str):
    if not R.online:
        raise HTTPException(400, "Conecte-se primeiro.")
    return R.testar_stream(ativo.strip().upper())


@app.get("/diagnostico", dependencies=[Depends(autenticar)])
def diagnostico():
    return R.diagnostico()


@app.get("/abertos", dependencies=[Depends(autenticar)])
def abertos_agora():
    if not R.abertos:
        return {"t": 0, "turbo": [], "digital": []}
    return {"t": time.time(), "turbo": sorted(R.abertos), "digital": []}


@app.get("/status", dependencies=[Depends(autenticar)])
def status():
    s = R.status()
    s["auto_login"] = bool(IQ_EMAIL and IQ_SENHA)
    return s

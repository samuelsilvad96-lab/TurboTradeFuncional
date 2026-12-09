"""Estratégias e backtest (funções puras, sem rede)."""
from typing import Optional

# off = segundo do bloco em que a entrada acontece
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

# mínimo de velas FECHADAS que cada estratégia rápida precisa
MIN_VELAS = {"r_fluxo": 2, "r_rev3": 3, "r_engolfo": 2, "r_pavio": 1,
             "r_rsi": 16, "r_bb": 30, "r_mm": 12}


def periodo(est: str) -> int:
    """Rápidas entram a cada 60 s; lentas, a cada bloco de 300 s."""
    return 60 if ESTRATEGIAS[est]["grupo"] == "rapida" else 300


def qtd_velas(est: str) -> int:
    """Quantas velas fechadas a estratégia olha (janela de cálculo)."""
    if ESTRATEGIAS[est]["grupo"] != "rapida":
        return 8
    return {"r_fluxo": 5, "r_rev3": 6, "r_engolfo": 6, "r_pavio": 5,
            "r_rsi": 40, "r_bb": 40, "r_mm": 30}.get(est, 40)


def cor(v):
    if not v:
        return None
    if v["close"] > v["open"]:
        return "call"
    if v["close"] < v["open"]:
        return "put"
    return None


def sinal(est: str, get, bs: int) -> Optional[str]:
    """Estratégias lentas. get(t) devolve a vela M1 que começa em t. bs = início do bloco de 5 min."""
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
    if len(vs) < MIN_VELAS.get(est, 30):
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


def contiguas(vs: list) -> bool:
    """True se as velas não têm buracos (cada uma começa 60 s depois da anterior)."""
    return all(b["from"] - a["from"] == 60 for a, b in zip(vs, vs[1:]))


def avaliar(est: str, fechadas: list, T: int):
    """Decide o sinal para a entrada em T usando só velas fechadas (from < T).
    Devolve (direcao|None, motivo). É A MESMA função para ao vivo e catálogo."""
    if not fechadas:
        return None, "sem dados do ativo"
    if fechadas[-1]["from"] != T - 60:
        return None, "vela anterior não chegou"
    if ESTRATEGIAS[est]["grupo"] == "rapida":
        need = MIN_VELAS.get(est, 30)
        jan = fechadas[-qtd_velas(est):]
        if len(fechadas) < need:
            return None, f"aquecendo ({len(fechadas)}/{need} velas)"
        if not contiguas(jan[-need:]):
            return None, "buraco nas velas"
        s = sinal_rapido(est, jan)
        return s, ("sinal" if s else "sem sinal")
    d = {v["from"]: v for v in fechadas}
    bs = T - ESTRATEGIAS[est]["off"]
    s = sinal(est, d.get, bs)
    return s, ("sinal" if s else "sem sinal")


# ------------------------------------------------------------------ backtest
def backtest_rapido(velas: list, est: str, gale: int) -> dict:
    vs = sorted(velas, key=lambda v: v["from"])
    d = {v["from"]: v for v in vs}
    n = {"w0": 0, "wg": 0, "l": 0, "e": 0}
    sinais = 0
    for i in range(29, len(vs) - gale - 1):
        jan = vs[max(0, i - 59):i + 1]
        if not contiguas(jan):
            continue  # buraco nas velas
        s = sinal_rapido(est, jan[-qtd_velas(est):])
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

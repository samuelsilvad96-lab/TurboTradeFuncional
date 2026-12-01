'use strict';
/* TurboTrade AI · Sinais na nuvem
   Roda 24h num servidor: conecta na Deriv, gera sinais e opera (loss virtual, ciclo, gale, martingale).
   Variáveis de ambiente: DERIV_TOKEN, DERIV_APP_ID, PAINEL_SENHA, ACCOUNT_TYPE (demo|real), CONFIRM_REAL=SIM (só p/ real),
   AUTO_ON_START=1 (opcional), DATA_DIR (opcional), PORT (automático). */
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const WebSocket = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const TOKEN = (process.env.DERIV_TOKEN || '').trim();
const APP_ID = (process.env.DERIV_APP_ID || '').trim();
const ACC_TYPE = (process.env.ACCOUNT_TYPE || 'demo').trim().toLowerCase();
const SENHA = process.env.PAINEL_SENHA || '';
const API_BASE = process.env.DERIV_API_BASE || 'https://api.derivws.com';
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const AUTO_ON_START = process.env.AUTO_ON_START === '1';
const log = (...a) => console.log(new Date().toISOString(), ...a);

if (!SENHA || SENHA.length < 6) { console.error('ERRO: defina PAINEL_SENHA (mínimo 6 caracteres) nas variáveis de ambiente.'); process.exit(1); }
if (ACC_TYPE !== 'demo' && ACC_TYPE !== 'real') { console.error('ERRO: ACCOUNT_TYPE deve ser demo ou real.'); process.exit(1); }

const SYMBOLS = [
  { symbol: 'R_10', name: 'Volatility 10 Index' }, { symbol: 'R_25', name: 'Volatility 25 Index' },
  { symbol: 'R_50', name: 'Volatility 50 Index' }, { symbol: 'R_75', name: 'Volatility 75 Index' },
  { symbol: 'R_100', name: 'Volatility 100 Index' }, { symbol: '1HZ10V', name: 'Volatility 10 (1s)' },
  { symbol: '1HZ25V', name: 'Volatility 25 (1s)' }, { symbol: '1HZ50V', name: 'Volatility 50 (1s)' },
  { symbol: '1HZ75V', name: 'Volatility 75 (1s)' }, { symbol: '1HZ100V', name: 'Volatility 100 (1s)' },
];

/* ---------- estado e persistência ---------- */
const sgDef = { type: 'DIGIT', prof: 'aggressive', base: .35, stake: .35, mart: 2.1, stop: 250, autoMul: true, auto: false, vOn: false, vN: 2, gOn: true, gN: 2, mOn: false, mN: 5, syms: {} };
const STATE_FILE = path.join(DATA_DIR, 'state.json');
let saved = {};
try { saved = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8')); } catch (e) {}
let accType = (saved.acct === 'real' || saved.acct === 'demo') ? saved.acct : ACC_TYPE;   // conta ativa (trocável no painel)
const sgStats = (saved.stats && typeof saved.stats === 'object') ? saved.stats : {};   // contador de acertos por conta (demo/real)
const stz = () => sgStats[accType] || (sgStats[accType] = { rw: 0, rl: 0, vw: 0, vl: 0 });
const sg = Object.assign({}, sgDef, saved.cfg || {});
sg.auto = AUTO_ON_START ? !!sg.auto : false;           // por segurança, reinício do servidor não religa o Auto-Trade
sg.pl = Number(saved.pl) || 0; sg.h = Array.isArray(saved.h) ? saved.h.slice(0, 30) : [];
sg.q = []; sg.uid = 0; sg.sigs = []; sg.d = {}; sg.p = {}; sg.key = null; sg.to = null;
sg.mL = 0; sg.vc = 0; sg.vReal = false; sg.vp = []; sg.cycStop = false; sg.cycL = 0; sg.msg = { t: '', ts: 0 };
if (!Object.values(sg.syms).some(Boolean)) SYMBOLS.forEach(s => sg.syms[s.symbol] = true);
let sgPending = false, lastTrade = null, owner = null;   // owner: quem tem a operação em andamento ('sg' ou 'mx')
const sgR = n => Math.round(n * 100) / 100;
let saveT = null;
function sgSave() {
  clearTimeout(saveT);
  saveT = setTimeout(() => {
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const cfg = {}; Object.keys(sgDef).forEach(k => cfg[k] = sg[k]);
      fs.writeFileSync(STATE_FILE, JSON.stringify({ cfg, pl: sg.pl, h: sg.h, acct: accType, stats: sgStats, mx: { cfg: mx.cfg, pl: mx.pl, st: mx.st, log: mx.log, seq: mx.seq }, sn: { cfg: sn.cfg, pl: sn.pl, st: sn.st, log: sn.log, seq: sn.seq } }));
    } catch (e) { log('Falha ao salvar estado:', e.message); }
  }, 300);
}
function sgToast(m) { sg.msg = { t: m, ts: Date.now() }; log('[sinais]', m); }

/* ---------- motor de sinais (idêntico ao do site) ---------- */
const sgP={max:{min:.9,n:3,mp:1.5,tiers:['green']},aggressive:{min:.5,n:8,mp:.7,tiers:['white','blue','green','gold']},balanced:{min:.7,n:5,mp:.9,tiers:['green','gold']},safe:{min:.85,n:3,mp:1.5,tiers:['green']}};
const sgTC={white:'#e5e7eb',blue:'#3b82f6',gold:'#f5b301',green:'#22c55e'};
/* ===== Motor de dígitos (portado do Turbo Signals) — dígitos: mais recente primeiro ===== */
const sgW={white:.2,blue:.4,green:.6,gold:.8,red:1},sgGI={red:'green',gold:'gold',green:'blue',blue:'white',white:'white'},sgPI={white:.4,blue:.6,gold:.8,green:1};
const sgRT={O:{1:1.19,2:1.35,3:1.56,4:1.85,5:2.26,6:2.92,7:4.13,8:7.04},U:{1:7.04,2:4.13,3:2.92,4:2.26,5:1.85,6:1.56,7:1.35,8:1.19}};
// [tipo, pagamento, extra, [limiar,nível] agressivo, equilibrado, seguro]
const sgPat=[
 ['par',1.85,{},[8,'green'],[12,'red'],[16,'red']],
 ['rng',1.85,{u:5,o:4},[10,'green'],[14,'red'],[18,'red']],['rng',1.85,{u:7,o:3},[6,'green'],[8,'red'],[10,'red']],['rng',1.85,{u:8,o:2},[4,'green'],[6,'red'],[8,'red']],
 ['rng',1.35,{u:7,o:2},[5,'blue'],[7,'green'],[9,'red']],['rng',1.19,{u:8,o:1},[4,'white'],[6,'blue'],[8,'green']],
 ['int',1.85,{},[6,'green'],[8,'red'],[10,'red']],['fpar',1.85,{lb:100},[52,'green'],[54,'red'],[56,'red']],
 ['same',1.06,{},[2,'green'],[3,'red'],[4,'red']],['rise',1.85,{},[5,'green'],[6,'red'],[7,'red']],['gap',1.85,{g:6},[4,'green'],[5,'red'],[6,'red']],
 ['rf',1.85,{u:5,o:4,lb:100},[52,'green'],[55,'red'],[58,'red']],['rf',1.35,{u:7,o:2,lb:100},[52,'blue'],[55,'green'],[58,'red']],['rf',1.19,{u:8,o:1,lb:100},[52,'white'],[55,'blue'],[58,'green']],
 ['rep',1.06,{lb:10},[5,'green'],[6,'red'],[7,'red']],['clu',1.85,{n:20},[12,'green'],[14,'red'],[16,'red']],['osc',1.85,{},[6,'green'],[8,'red'],[8,'red']]];
sgPat[sgPat.length-1][4]=[7,'red'];
function sgEval(d,pt,th,tier){
 const [k,pay,x]=pt,w=sgW[tier],n=d.length,mn=Math.min,R=(rec,conf,pred)=>({rec,conf:Number(mn(conf,1).toFixed(2)),pred,pay,tier});
 const ev=v=>v%2===0;let u,h,a,b;
 switch(k){
 case'par':if(n<th)return;u=d.slice(0,th);if(u.every(ev))return R('DIGITODD',.5+th/20+.2*w);if(u.every(v=>!ev(v)))return R('DIGITEVEN',.5+th/20+.2*w);return;
 case'rng':{if(n<th)return;u=d.slice(0,th);const lo=u.every(v=>v<5),hi=u.every(v=>v>4);if(!lo&&!hi)return;const rec=lo?'DIGITOVER':'DIGITUNDER',p=lo?x.o:x.u;
  return Object.assign(R(rec,.5+th/20+.2*w,p),{pay:(rec==='DIGITOVER'?sgRT.O:sgRT.U)[p]||pay})}
 case'int':{if(n<th)return;u=d.slice(0,th);a=u.every((v,i)=>(i%2===0)===ev(v));b=u.every((v,i)=>(i%2===0)!==ev(v));if(!a&&!b)return;return R(a?'DIGITODD':'DIGITEVEN',.5+th/12+.2*w)}
 case'fpar':{if(n<30)return;u=d.slice(0,mn(n,x.lb));const e=u.filter(ev).length,o=u.length-e;if(e/u.length*100>th)return R('DIGITODD',e/u.length+.2*w);if(o/u.length*100>th)return R('DIGITEVEN',o/u.length+.2*w);return}
 case'same':{if(n<th)return;u=d.slice(0,th);if(!u.every(v=>v===u[0]))return;return R('DIGITDIFF',.5+.1*th+.2*w,u[0])}
 case'rise':{if(n<th+1)return;u=d.slice(0,th+1);a=u.every((v,i)=>i===u.length-1||v>u[i+1]);b=u.every((v,i)=>i===u.length-1||v<u[i+1]);if(!a&&!b)return;return R(a?'DIGITEVEN':'DIGITODD',.5+th/8+.2*w)}
 case'gap':{if(n<th)return;u=d.slice(0,th);let c=0,s=0;for(let i=0;i<u.length-1;i++){const g=Math.abs(u[i]-u[i+1]);s+=g;if(g>=x.g)c++}if(c<th-1)return;return R('DIGITEVEN',.5+(s/(u.length-1))/10+.2*w)}
 case'rf':{if(n<30)return;u=d.slice(0,mn(n,x.lb));a=u.filter(v=>v<5).length/u.length*100;b=u.filter(v=>v>4).length/u.length*100;
  if(a>th)return Object.assign(R('DIGITOVER',.5+(a-50)/100+.2*w,x.o),{pay});if(b>th)return Object.assign(R('DIGITUNDER',.5+(b-50)/100+.2*w,x.u),{pay});return}
 case'rep':{if(n<x.lb)return;u=d.slice(0,x.lb);const c={};u.forEach(v=>c[v]=(c[v]||0)+1);let p=null,g=0;for(const[v,q]of Object.entries(c))if(q>=th&&q>g){p=+v;g=q}if(p===null)return;return R('DIGITDIFF',.5+g/x.lb*.3+.2*w,p)}
 case'clu':{if(n<x.n)return;u=d.slice(0,x.n);const e=u.filter(ev).length,o=x.n-e;if(e>=th)return R('DIGITODD',.5+(e/x.n*100-50)/100+.2*w);if(o>=th)return R('DIGITEVEN',.5+(o/x.n*100-50)/100+.2*w);return}
 case'osc':{if(n<th)return;u=d.slice(0,th);let m=0;for(let i=0;i<u.length-1;i++)if((u[i]>=5)!==(u[i+1]>=5))m++;if(m<th-1)return;const hi=u[0]>=5;return R(hi?'DIGITUNDER':'DIGITOVER',.5+m/th*.3+.2*w,hi?5:4)}}}
function sgLabel(s){return{DIGITEVEN:'Par',DIGITODD:'Ímpar',DIGITOVER:'Acima '+s.barrier,DIGITUNDER:'Abaixo '+s.barrier,DIGITDIFF:'Diferente de '+s.barrier,CALL:'Sobe',PUT:'Desce'}[s.type]}
function sgDigitSignals(sym,name){
 const d=(sg.d[sym]||[]).slice(0,100);if(d.length<10)return[];const out=[];
 sgPat.forEach(pt=>[3,4,5].forEach(ix=>{const[th,tier]=pt[ix],r=sgEval(d,pt,th,tier);if(r)out.push(r)}));
 out.sort((a,b)=>b.conf*sgPI[sgGI[b.tier]]-a.conf*sgPI[sgGI[a.tier]]);
 return out.slice(0,3).map(r=>({sym,name,type:r.rec,barrier:r.pred,conf:r.conf,acc:.75+.1*r.conf,payout:r.pay,tier:sgGI[r.tier],bought:false}))}
function sgFilter(all){
 const P=sgP[sg.prof],by={};
 all.filter(s=>P.tiers.includes(s.tier)&&s.payout>=P.mp&&s.conf>=P.min).forEach(s=>(by[s.sym]=by[s.sym]||[]).push(s));
 const ks=Object.keys(by);ks.forEach(k=>{by[k].sort((a,b)=>b.conf*b.acc*b.payout-a.conf*a.acc*a.payout);const seen={};by[k]=by[k].filter(s=>{const q=s.type+s.barrier;return seen[q]?false:(seen[q]=1)})});
 const out=[];for(let i=0;out.length<P.n;i++){let any=false;for(const k of ks){if(by[k][i]){out.push(by[k][i]);any=true;if(out.length>=P.n)break}}if(!any)break}
 return out}
/* Ticks: heurística própria (o motor de indicadores do site não foi portado) */
function sgTickSignals(sym,name){const p=sg.p[sym]||[];if(p.length<20)return[];const m=[];for(let i=1;i<p.length;i++)m.push(p[i]>p[i-1]?1:0);
 const sc=f=>{const a=m.slice(-20).filter(f).length/20,b=m.slice(-6).filter(f).length/6;return Math.min(.97,Math.max(.3,.5+((.6*a+.4*b)-.5)*2.2))};
 return[['CALL',1],['PUT',0]].map(([t,v])=>{const c=sc(x=>x===v);return{sym,name,type:t,barrier:null,conf:c,acc:.7,payout:1.85,tier:c>=.85?'green':c>=.72?'gold':c>=.6?'blue':'white',bought:false}})}

/* ---------- ciclo de sinais, loss virtual e operações ---------- */
function sgRound() {
  sg.cycStop = false; sg.cycL = 0;
  sgSub(); const all = [];
  SYMBOLS.forEach(S => { if (sg.syms[S.symbol]) { if (sg.type !== 'TICK') all.push(...sgDigitSignals(S.symbol, S.name)); if (sg.type !== 'DIGIT') all.push(...sgTickSignals(S.symbol, S.name)); } });
  sg.sigs = sgFilter(all).map(s => Object.assign(s, { label: sgLabel(s), id: ++sg.uid }));
  sg.gen = Date.now();
  setTimeout(() => { if (Date.now() - sg.gen >= 17900) sg.sigs = []; }, 18000);
  if (sg.auto) sgNext();
}
function sgLoop() {
  const now = Date.now(), key = Math.floor(now / 20000);
  if (key !== sg.key) { sg.key = key; sgRound(); }
}
function sgVCheck() { if (sg.vOn && !sg.vReal && sg.vc >= sg.vN) { sg.vReal = true; sgToast('Loss virtual ' + sg.vc + '/' + sg.vN + ' · próxima entrada REAL liberada'); } }
function sgVirt(s) {
  s.bought = true; s.v = true; s.st = 'v';
  const pp = sg.p[s.sym] || []; sg.vp.push({ sig: s, sym: s.sym, p0: pp.length ? pp[pp.length - 1] : null });
  return true;
}
function sgVRes(sym, digit, price) {
  if (!sg.vp.length) return;
  const rest = []; let any = false;
  sg.vp.forEach(v => {
    if (v.sym !== sym) { rest.push(v); return; }
    const s = v.sig, t = s.type, b = Number(s.barrier); let w;
    if (t === 'DIGITEVEN') w = digit % 2 === 0; else if (t === 'DIGITODD') w = digit % 2 === 1;
    else if (t === 'DIGITOVER') w = digit > b; else if (t === 'DIGITUNDER') w = digit < b; else if (t === 'DIGITDIFF') w = digit !== b;
    else if (t === 'CALL') w = v.p0 != null && price > v.p0; else if (t === 'PUT') w = v.p0 != null && price < v.p0; else w = false;
    s.st = w ? 'vwin' : 'vloss'; any = true; if (w) stz().vw++; else stz().vl++;
    if (!sg.vReal) { if (w) sg.vc = 0; else { sg.vc++; sgVCheck(); } }
  });
  sg.vp = rest;
  if (any && sg.auto) setTimeout(sgNext, 150);
}
function sgTick(sym, digit, price) {
  if (!sg.syms[sym]) return;
  (sg.d[sym] = sg.d[sym] || []).unshift(digit); if (sg.d[sym].length > 500) sg.d[sym].pop();
  (sg.p[sym] = sg.p[sym] || []).push(price); if (sg.p[sym].length > 40) sg.p[sym].shift();
  sgVRes(sym, digit, price);
}
function sgBuy(s) {
  if (!s || s.bought) return false;
  if (sg.vOn && !sg.vReal) return sgVirt(s);
  if (mx.pending || sn.pending) { sgToast('Outra estratégia está operando; aguarde'); return false; }
  if (!ws || ws.readyState !== 1 || !authorized) { sgToast('Sem conexão com a Deriv'); return false; }
  if (sg.pl <= -sg.stop) { sg.auto = false; sgSave(); sgToast('Stop Loss atingido'); return false; }
  if (sgPending) { s.bought = true; s.st = 'q'; sg.q.push(s); sgToast('Na fila: entra quando a operação atual terminar'); return true; }
  return sgGo(s);
}
function sgGo(s) {
  const stake = Math.max(.35, sgR(sg.stake)); s.bought = true;
  if (stake > balance) { s.st = 'err'; sgToast('Saldo insuficiente'); return false; }
  sgPending = true; owner = 'sg'; lastTrade = { stake, sym: s.sym, sig: s }; s.st = 'buy';
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: s.type, currency, duration: 1, duration_unit: 't', underlying_symbol: s.sym, passthrough: { sg: 1 } };
  if (s.barrier != null) req.barrier = String(s.barrier);
  try { ws.send(JSON.stringify(req)); } catch (e) { sgFail(s, 'Falha ao enviar a ordem'); return false; }
  clearTimeout(sg.to); sg.to = setTimeout(() => { if (sgPending && lastTrade && lastTrade.sig === s) sgFail(s, 'Sem resposta da Deriv'); }, 25000);
  return true;
}
function sgFail(s, msg) { sgPending = false; owner = null; clearTimeout(sg.to); if (s) s.st = 'err'; sgToast(msg); sgDrain(); }
function sgDrain() { setTimeout(() => { if (sgPending) return; let s; while ((s = sg.q.shift())) { if (sg.sigs.includes(s)) { sgGo(s); return; } } if (sg.auto) sgNext(); }, 300); }
function sgManual(id) { sgBuy(sg.sigs.find(x => x.id === id)); }
function sgNext() {
  if (sg.cycStop) return;
  if (sg.vOn && !sg.vReal && sg.vp.length) return;
  const s = sg.sigs.find(x => !x.bought); if (s && sg.auto && !sgPending) sgBuy(s);
}
function sgOnResult(won, profit, c) {
  sgPending = false; owner = null; clearTimeout(sg.to); profit = Number(profit) || 0; sg.pl = sgR(sg.pl + profit);
  const L = lastTrade || {}, s = L.sig;
  const paid = (c && Number(c.buy_price) > 0) ? Number(c.buy_price) : L.stake || sg.stake;
  if (s) { s.st = won ? 'win' : 'loss'; s.res = profit; }
  sg.h.unshift({ t: new Date().toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: process.env.TZ_PAINEL || 'America/Sao_Paulo' }), n: s ? s.name + ' · ' + s.label : (L.sym || ''), w: won, p: profit, k: paid });
  sg.h = sg.h.slice(0, 30);
  let capped = false;
  if (won) { stz().rw++; sg.mL = 0; sg.stake = sg.base; sg.vc = 0; sg.vReal = false; sg.cycStop = true; }
  else {
    stz().rl++; if (sg.autoMul) sg.stake = sgR(paid * sg.mart); sg.cycL++; if (sg.gOn && sg.cycL > sg.gN) sg.cycStop = true;
    sg.mL++; if (sg.mOn && sg.mL >= sg.mN) { sg.stake = sg.base; sg.mL = 0; capped = true; }   // limite de martingale: volta à entrada inicial
  }
  sgToast((won ? 'WIN +' : 'LOSS ') + profit.toFixed(2) + (capped ? ' · limite de martingale: entrada volta ao valor inicial' : ''));
  if (sg.pl <= -sg.stop) { sg.auto = false; sgToast('Stop Loss atingido · Auto-Trade desligado'); }
  sgSave(); sgDrain();
}

/* ---------- ações vindas do painel ---------- */
function sgIn(k, v) {
  v = parseFloat(String(v).replace(',', '.')); if (!isFinite(v)) return;
  sg[k] = k === 'base' ? Math.max(.35, sgR(v)) : k === 'mart' ? Math.max(1, sgR(v)) : k === 'vN' ? Math.max(1, Math.min(10, Math.round(v))) : k === 'gN' ? Math.max(0, Math.min(10, Math.round(v))) : k === 'mN' ? Math.max(1, Math.min(15, Math.round(v))) : Math.max(1, v);
  if (k === 'base') sg.stake = sg.base; if (k === 'vN') sgVCheck(); sgSave();
}
const NUM_KEYS = { base: 1, mart: 1, stop: 1, vN: 1, gN: 1, mN: 1 }, TOG_KEYS = { autoMul: 1, auto: 1, vOn: 1, gOn: 1, mOn: 1 };
function doAction(b) {
  switch (b.a) {
    case 'set':
      if (b.k === 'type' && ['DIGIT', 'TICK', 'BOTH'].includes(b.v)) { sg.type = b.v; sg.sigs = []; sgSave(); }
      else if (b.k === 'prof' && sgP[b.v]) { sg.prof = b.v; sg.sigs = []; sgSave(); }
      break;
    case 'tog':
      if (!TOG_KEYS[b.k]) break;
      sg[b.k] = !sg[b.k]; if (b.k === 'vOn') { sg.vc = 0; sg.vReal = false; } sgSave();
      if (b.k === 'auto' && sg.auto && mx.auto) { mx.auto = false; mxEv('info', 'Matrix parado: Auto-Trade dos Sinais ligado'); }
      if (b.k === 'auto' && sg.auto && sn.auto) { sn.auto = false; snEv('info', 'Sniper parado: Auto-Trade dos Sinais ligado'); }
      if (b.k === 'auto' && sg.auto) { if (sg.pl <= -sg.stop) { sg.auto = false; sgToast('Stop Loss atingido · limpe a sessão para religar'); } else sgNext(); }
      break;
    case 'in': if (NUM_KEYS[b.k]) sgIn(b.k, b.v); break;
    case 'step': if (NUM_KEYS[b.k] && isFinite(Number(b.d))) sgIn(b.k, (b.k === 'base' ? sg.base : sg[b.k]) + Number(b.d)); break;
    case 'reset': sg.stake = sg.base; sg.mL = 0; sg.vc = 0; sg.vReal = false; sgSave(); break;
    case 'mul': sg.stake = sgR(sg.stake * sg.mart); sgSave(); break;
    case 'zero': sg.pl = 0; sg.h = []; sgSave(); sgToast('Sessão limpa: lucro e operações zerados'); break;
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.s)) { sg.syms[b.s] = !sg.syms[b.s]; sgSave(); sgSub(); } break;
    case 'all': { const all = SYMBOLS.every(s => sg.syms[s.symbol]); SYMBOLS.forEach(s => sg.syms[s.symbol] = !all); sgSave(); sgSub(); break; }
    case 'manual': sgManual(Number(b.id)); break;
    case 'mx': mxAction(b); break;
    case 'sn': snAction(b); break;
    case 'zeroStats': sgStats[accType] = { rw: 0, rl: 0, vw: 0, vl: 0 }; sgSave(); sgToast('Contador de acertos zerado'); break;
    case 'acct': {
      if (b.v !== 'demo' && b.v !== 'real') break;
      if (b.v === accType) break;
      if (b.v === 'real' && b.ok !== true) break;                       // real exige confirmação explícita do painel
      if (sgPending || mx.pending || sn.pending) { sgToast('Aguarde a operação atual terminar para trocar de conta'); break; }
      accType = b.v; sg.auto = false; sn.auto = false; sn.stage = 0; sn.cum = 0; sn.target = 0; sn.lossSyms = []; sn.d = {}; sg.mL = 0; sg.stake = sg.base; sg.pl = 0; sg.vc = 0; sg.vReal = false; sg.cycStop = false; sg.cycL = 0;
      sg.sigs = []; sg.q = []; sg.vp = []; sg.d = {}; sg.p = {};
      acct = null; authorized = false; balance = 0; connErr = ''; reconnectTries = 0;
      sgSave(); sgToast('Trocando para a conta ' + accType.toUpperCase() + ' · Auto-Trade desligado'); connect(); break;
    }
  }
}
function snapshot() {
  const now = Date.now(), cfg = {}; Object.keys(sgDef).forEach(k => cfg[k] = sg[k]);
  return {
    now, cfg, remain: 20 - Math.floor((now % 20000) / 1000), pl: sg.pl, h: sg.h, symbols: SYMBOLS,
    mx: mxView(), sn: snView(), stats: stz(), mL: sg.mL, vc: sg.vc, vReal: sg.vReal, cycStop: sg.cycStop, cycL: sg.cycL, pending: sgPending,
    msg: sg.msg, sigs: sg.sigs.map(s => ({ id: s.id, name: s.name, label: s.label, payout: s.payout, tier: s.tier, st: s.st || '', res: s.res, bought: !!s.bought, v: !!s.v })),
    conn: { ok: authorized, err: connErr, balance, currency, acc: acct ? { type: acct.account_type, id: acct.account_id } : null, want: accType }
  };
}

/* ---------- MATRIX · Over 1 de alta chance + gale em OUTRA volatilidade (estratégia própria) ----------
   Entrada: DIGITOVER 1 (ganha em ~80% dos ticks, paga pouco). Gale: DIGITOVER 3, stake calculada p/ recuperar tudo + o lucro da entrada.
   Sinal: o robô vigia várias volatilidades ao mesmo tempo e só entra quando o mercado está "limpo" (poucos dígitos perigosos
   recentemente). Uma operação por vez. Após um loss, o gale só sai em sinal de outra volatilidade. */
const MX_PROF = {
  cons: { name: 'Conservador', f60: .70, f15: .40, safe: 2, cool: 10000 },
  bal: { name: 'Equilibrado', f60: .85, f15: .60, safe: 1, cool: 6000 },
  fast: { name: 'Rápido', f60: 1.0, f15: .80, safe: 1, cool: 3000 },
};
const MX_RATE = { 1: sgRT.O[1], 2: sgRT.O[2], 3: sgRT.O[3] };
const mxSaved = saved.mx || {};
const mx = {
  cfg: Object.assign({ prof: 'cons', stake: .35, gales: 1, tp: 3, sl: 15, pauseOn: false, pauseMin: 3, pauseFrom: 2, crit: 'seq', seqN: 40, seqLoss: 0, galeB: 3, syms: {} }, mxSaved.cfg || {}),
  pl: Number(mxSaved.pl) || 0, st: Object.assign({ sw: 0, sl: 0, ow: 0, ol: 0 }, mxSaved.st || {}),
  log: Array.isArray(mxSaved.log) ? mxSaved.log.slice(0, 60) : [], seq: Number(mxSaved.seq) || 0,
  auto: false, pending: false, stage: 0, cum: 0, target: 0, lossSyms: [], cur: null, lastOp: 0, halt: '', to: null, pauseUntil: 0,
  d: {}, ts: {}, bad: {}, rates: {}, ev: [], evId: 0,
};
if (!Object.values(mx.cfg.syms).some(Boolean)) SYMBOLS.forEach(s => mx.cfg.syms[s.symbol] = true);
const mxRate = b => mx.rates[b] || MX_RATE[b];
const mxGaleStake = (cum, target) => Math.max(.35, Math.ceil(((cum + target) / (mxRate(mx.cfg.galeB) - 1)) * 100 - 1e-9) / 100);
function mxPlan(stake0, gales) {
  const target = stake0 * (mxRate(1) - 1); let cum = stake0; const stakes = [stake0];
  for (let k = 1; k <= gales; k++) { const s = mxGaleStake(cum, target); stakes.push(s); cum = sgR(cum + s); }
  return { stakes, total: sgR(cum), target: sgR(target) };
}
function mxEv(type, text, extra) {
  mx.ev.push(Object.assign({ id: ++mx.evId, type, text, ts: Date.now() }, extra || {})); if (mx.ev.length > 12) mx.ev.shift();
  log('[matrix]', type, text);
}
function mxHalt(reason) { mx.auto = false; mx.halt = reason; mxEv('stop', reason); sgSave(); }
function mxTick(sym, digit) {
  if (!mx.cfg.syms[sym]) return;
  const a = mx.d[sym] || (mx.d[sym] = []); a.push(digit); if (a.length > 300) a.shift(); mx.ts[sym] = Date.now();
  if (mx.auto) mxScan();
}
/* "Sequências ganhas": simula, nos dígitos recentes do mercado, a estratégia (entrada Over 1 + até G gales) e conta
   quantas sequências teriam sido ganhas nas últimas N. É o mesmo tipo de contador do "40/40 sequências ganhas até X gales". */
function mxSeq(sym) {
  const d = mx.d[sym] || [], G = mx.cfg.gales, bg = mx.cfg.galeB, res = []; let i = 0;
  while (i < d.length) {
    if (d[i] > 1) { res.push(1); i++; continue; }
    let won = false, j = 1, incomplete = false;
    for (; j <= G; j++) { if (i + j >= d.length) { incomplete = true; break; } if (d[i + j] > bg) { won = true; break; } }
    if (incomplete) break;                                   // sequência ainda em andamento no fim da janela: ignora
    res.push(won ? 1 : 0); i += won ? j + 1 : G + 1;
  }
  const last = res.slice(-mx.cfg.seqN), w = last.reduce((a, x) => a + x, 0);
  return { n: last.length, w, lost: last.length - w };
}
/* avalia um mercado para o contrato Over b: critério de dígitos recentes e/ou de sequências ganhas */
function mxEval(sym, b) {
  const d = mx.d[sym] || []; if (d.length < 60) return null;
  const P = MX_PROF[mx.cfg.prof], dang = x => x <= b, p = (b + 1) / 10;
  const c60 = d.slice(-60).filter(dang).length, c15 = d.slice(-15).filter(dang).length;
  const lim60 = Math.floor(p * 60 * P.f60 + 1e-9), lim15 = Math.floor(p * 15 * P.f15 + 1e-9);
  const safeLast = d.slice(-P.safe).every(x => !dang(x));
  const digOk = c60 <= lim60 && c15 <= lim15 && safeLast;
  const sq = mxSeq(sym), seqOk = !!(sq && sq.n >= mx.cfg.seqN && sq.lost <= mx.cfg.seqLoss);
  const crit = mx.cfg.crit, ready = crit === 'dig' ? digOk : crit === 'seq' ? seqOk : (digOk && seqOk);
  return { c60, c15, lim60, lim15, ready, sw: sq.w, sn: sq.n, score: c60 / (p * 60) + c15 / (p * 15) };
}
function mxScan() {
  if (!mx.auto || mx.pending || sn.pending || sgPending || !authorized || !ws || ws.readyState !== 1 || mx.halt) return;
  const P = MX_PROF[mx.cfg.prof], now = Date.now();
  if (now < mx.pauseUntil) return;                                     // pausa depois de recuperar um gale
  if (now - mx.lastOp < (mx.stage > 0 ? 2000 : P.cool)) return;
  const b = mx.stage > 0 ? mx.cfg.galeB : 1;
  const en = SYMBOLS.filter(s => mx.cfg.syms[s.symbol]);
  if (mx.stage > 0 && en.length && en.every(s => mx.lossSyms.includes(s.symbol))) mx.lossSyms = [];   // só 1 mercado marcado (ou todos já perderam): libera
  let best = null;
  en.forEach(s => {
    if ((mx.bad[s.symbol] || 0) > now || now - (mx.ts[s.symbol] || 0) > 4000) return;
    if (mx.stage > 0 && mx.lossSyms.includes(s.symbol)) return;                                        // gale nunca na volatilidade que perdeu
    const e = mxEval(s.symbol, b); if (e && e.ready && (!best || e.score < best.score)) best = { s, score: e.score };
  });
  if (best) mxEnter(best.s, b);
}
function mxEnter(S, b) {
  const st = mx.stage;
  const stake = st === 0 ? sgR(Math.max(.35, mx.cfg.stake)) : mxGaleStake(mx.cum, mx.target);
  if (stake > balance) return mxHalt('Saldo insuficiente');
  if (mx.cfg.sl > 0 && mx.pl - stake < -mx.cfg.sl) return mxHalt(st === 0 ? 'Stop Loss: sem margem para nova entrada' : 'Stop Loss: o próximo gale passaria do limite');
  if (st === 0) { mx.target = sgR(stake * (mxRate(1) - 1)); mx.cum = 0; mx.seq++; }
  mx.pending = true; owner = 'mx'; mx.lastOp = Date.now();
  mx.cur = { sym: S.symbol, name: S.name, stake, stage: st, barrier: b, seq: mx.seq };
  mxEv(st === 0 ? 'signal' : 'gale', (st === 0 ? 'SINAL' : 'GALE ' + st) + ' · ' + S.name + ' · Over ' + b, { name: S.name, barrier: b, stake, stage: st });
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: 'DIGITOVER', currency, duration: 1, duration_unit: 't', underlying_symbol: S.symbol, barrier: String(b), passthrough: { mx: 1 } };
  try { ws.send(JSON.stringify(req)); } catch (e) { mxFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(mx.to); mx.to = setTimeout(() => { if (mx.pending) mxFail('Sem resposta da Deriv', true); }, 25000);
}
function mxFail(msg, hard) {
  clearTimeout(mx.to); const c = mx.cur; mx.pending = false; owner = null; mx.cur = null; mx.lastOp = Date.now();
  if (c) { mx.bad[c.sym] = Date.now() + 30000; if (c.stage === 0) mx.seq--; }
  if (hard) mxHalt(msg + ' · confira o saldo na Deriv'); else mxEv('info', msg + ' · tentando outra volatilidade');
}
function mxLearn(m) {
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price), b = Number(m.echo_req && m.echo_req.barrier);
  if (pr > 0 && ask > 0 && (b === 1 || b === 2 || b === 3)) { const r = pr / ask; if (r > 1.01 && r < 3) mx.rates[b] = r; }
}
/* pausa: se a sequência teve >= pauseFrom perdas seguidas (mesmo que depois recupere), espera pauseMin minutos antes da próxima entrada real */
function mxPauseCheck(losses, why) {
  if (!mx.cfg.pauseOn || losses < mx.cfg.pauseFrom) return;
  mx.pauseUntil = Date.now() + mx.cfg.pauseMin * 60000;
  mxEv('pause', why + ' · pausa de ' + mx.cfg.pauseMin + ' min antes da próxima entrada', { min: mx.cfg.pauseMin, losses });
}
function mxOnResult(won, profit, cc) {
  clearTimeout(mx.to); const cur = mx.cur || {}; mx.pending = false; owner = null; mx.lastOp = Date.now(); profit = Number(profit) || 0;
  const paid = (cc && Number(cc.buy_price) > 0) ? Number(cc.buy_price) : (cur.stake || 0);
  mx.pl = sgR(mx.pl + profit); mx.st[won ? 'ow' : 'ol']++;
  mx.log.unshift({ n: cur.seq, t: new Date().toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: process.env.TZ_PAINEL || 'America/Sao_Paulo' }), name: cur.name, k: cur.stage, stake: paid, p: profit });
  mx.log = mx.log.slice(0, 60);
  if (won) {
    mx.st.sw++; mxEv('win', 'GANHOU', { amt: profit, name: cur.name, stage: cur.stage });
    mx.stage = 0; mx.cum = 0; mx.lossSyms = [];
    mxPauseCheck(cur.stage, 'Perdeu ' + cur.stage + 'x e recuperou');
  } else {
    mx.cum = sgR(mx.cum + paid); if (cur.sym && !mx.lossSyms.includes(cur.sym)) mx.lossSyms.push(cur.sym);
    if (cur.stage >= mx.cfg.gales) { mx.st.sl++; mxEv('loss', 'PERDEU a sequência', { amt: -paid, final: true }); mx.stage = 0; mx.cum = 0; mx.lossSyms = []; mxPauseCheck(cur.stage + 1, 'Perdeu ' + (cur.stage + 1) + 'x seguidas'); }
    else { mx.stage++; mxEv('loss', 'PERDEU em ' + cur.name + ' · gale ' + mx.stage + ' no próximo sinal (outra volatilidade)', { amt: -paid }); }
  }
  mx.cur = null;
  if (mx.cfg.tp > 0 && mx.pl >= mx.cfg.tp) mxHalt('Take profit atingido');
  else if (mx.cfg.sl > 0 && mx.pl <= -mx.cfg.sl) mxHalt('Stop Loss atingido');
  sgSave();
}
function mxScanView() {
  const b = mx.stage > 0 ? mx.cfg.galeB : 1;
  return SYMBOLS.map(s => {
    const en = !!mx.cfg.syms[s.symbol], e = en ? mxEval(s.symbol, b) : null;
    return { symbol: s.symbol, name: s.name, en, c60: e ? e.c60 : null, c15: e ? e.c15 : null, lim60: e ? e.lim60 : null, ready: !!(e && e.ready), sw: e ? e.sw : null, sn: e ? e.sn : null, blocked: mx.stage > 0 && mx.lossSyms.includes(s.symbol), n: (mx.d[s.symbol] || []).length };
  });
}
function mxView() {
  return {
    cfg: mx.cfg, auto: mx.auto, pending: mx.pending, stage: mx.stage, cum: mx.cum, pl: mx.pl, st: mx.st, log: mx.log.slice(0, 40), ev: mx.ev.slice(-6),
    halt: mx.halt, pauseLeft: Math.max(0, Math.ceil((mx.pauseUntil - Date.now()) / 1000)), cur: mx.cur ? { name: mx.cur.name, stake: mx.cur.stake, stage: mx.cur.stage, barrier: mx.cur.barrier } : null,
    scan: mxScanView(), plan: mxPlan(mx.cfg.stake, mx.cfg.gales), nextStake: mx.stage > 0 ? mxGaleStake(mx.cum, mx.target) : mx.cfg.stake,
    profs: Object.keys(MX_PROF).map(k => ({ k, name: MX_PROF[k].name })), r1: mxRate(1), rg: mxRate(mx.cfg.galeB), bal: balance,
  };
}
function mxAction(b) {
  const c = mx.cfg, num = x => parseFloat(String(x).replace(',', '.'));
  switch (b.m) {
    case 'auto':
      if (mx.auto) { mx.auto = false; mxEv('info', 'Matrix parado'); break; }
      if (!authorized) { mxEv('info', 'Sem conexão com a Deriv'); break; }
      if (mx.pending || sn.pending || sgPending) { mxEv('info', 'Aguarde a operação atual terminar'); break; }
      if (sn.auto) { sn.auto = false; mxEv('info', 'Sniper desligado para o Matrix operar'); }
      if (sg.auto) { sg.auto = false; sgSave(); mxEv('info', 'Auto-Trade dos Sinais desligado para o Matrix operar'); }
      mx.halt = ''; mx.stage = 0; mx.cum = 0; mx.lossSyms = []; mx.bad = {}; mx.pauseUntil = 0; mx.auto = true; mx.lastOp = 0;
      mxEv('info', 'Matrix ligado · analisando o mercado'); sgSub(); mxScan(); break;
    case 'stake': { const v = num(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'gales': { const v = Math.round(num(b.v)); if (isFinite(v)) c.gales = Math.min(7, Math.max(0, v)); break; }
    case 'tp': { const v = num(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = num(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(1, sgR(v))); break; }
    case 'prof': if (MX_PROF[b.v]) c.prof = b.v; break;
    case 'crit': if (['dig', 'seq', 'both'].includes(b.v)) c.crit = b.v; break;
    case 'seqN': { const v = Math.round(num(b.v)); if (isFinite(v)) c.seqN = Math.min(150, Math.max(10, v)); break; }
    case 'seqLoss': { const v = Math.round(num(b.v)); if (isFinite(v)) c.seqLoss = Math.min(10, Math.max(0, v)); break; }
    case 'galeB': { const v = Math.round(num(b.v)); if (v >= 1 && v <= 3) c.galeB = v; break; }
    case 'pauseOn': c.pauseOn = !c.pauseOn; if (!c.pauseOn) mx.pauseUntil = 0; break;
    case 'pauseMin': { const v = Math.round(num(b.v)); if (isFinite(v)) c.pauseMin = Math.min(60, Math.max(1, v)); break; }
    case 'pauseFrom': { const v = Math.round(num(b.v)); if (isFinite(v)) c.pauseFrom = Math.min(7, Math.max(1, v)); break; }
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.s)) { c.syms[b.s] = !c.syms[b.s]; sgSub(); } break;
    case 'all': { const all = SYMBOLS.every(s => c.syms[s.symbol]); SYMBOLS.forEach(s => c.syms[s.symbol] = !all); sgSub(); break; }
    case 'new':
      if (mx.pending) { mxEv('info', 'Aguarde a operação atual terminar'); break; }
      mx.pl = 0; mx.st = { sw: 0, sl: 0, ow: 0, ol: 0 }; mx.log = []; mx.seq = 0; mx.stage = 0; mx.cum = 0; mx.lossSyms = []; mx.halt = ''; mx.pauseUntil = 0;
      mxEv('info', 'Nova sessão'); break;
  }
  sgSave();
}

/* ---------- SNIPER GOD-MODE · High Payout (Over 5/6/7 e Under 4/3/2) + Scanner nas 10 Volatilidades + Gale Cruzado ---------- */
const SN_TIERS = {
  5: { name: 'Fluxo (Over 5 / Under 4)', rate: 2.45, p: 0.40, z100: 1.45, z20: 1.15, streak: 3 },
  6: { name: 'Elite (Over 6 / Under 3)', rate: 3.26, p: 0.30, z100: 1.65, z20: 1.25, streak: 4 },
  7: { name: 'Deus (Over 7 / Under 2)',  rate: 4.90, p: 0.20, z100: 1.85, z20: 1.35, streak: 6 },
};
const SN_PROF = {
  god:  { name: 'Cirúrgico', mult: 1.15, cool: 4000 },
  bal:  { name: 'Equilibrado', mult: 1.00, cool: 2500 },
  fast: { name: 'Agressivo', mult: 0.80, cool: 1200 },
};
const snSaved = saved.sn || {};
const sn = {
  cfg: Object.assign({ tier: 6, prof: 'bal', stake: .35, gales: 5, tp: 5, sl: 12, syms: {} }, snSaved.cfg || {}),
  pl: Number(snSaved.pl) || 0, st: Object.assign({ sw: 0, sl: 0, ow: 0, ol: 0 }, snSaved.st || {}),
  log: Array.isArray(snSaved.log) ? snSaved.log.slice(0, 60) : [], seq: Number(snSaved.seq) || 0,
  auto: false, pending: false, stage: 0, cum: 0, target: 0, lossSyms: [], cur: null, lastOp: 0, halt: '', to: null, fails: 0,
  d: {}, ts: {}, bad: {}, rates: {}, ev: [], evId: 0,
};
if (!SN_TIERS[sn.cfg.tier]) sn.cfg.tier = 6;
if (!SN_PROF[sn.cfg.prof]) sn.cfg.prof = 'bal';
sn.cfg.gales = Math.min(8, Math.max(0, Math.round(Number(sn.cfg.gales)) || 0));
if (!Object.values(sn.cfg.syms).some(Boolean)) SYMBOLS.forEach(s => sn.cfg.syms[s.symbol] = true);

const snLbl = sig => (sig.type === 'DIGITOVER' ? 'Over ' : 'Under ') + sig.barrier;
function snEv(type, text, extra) {
  sn.ev.push(Object.assign({ id: ++sn.evId, type, text, ts: Date.now() }, extra || {})); if (sn.ev.length > 12) sn.ev.shift();
  log('[sniper]', type, text);
}
function snHalt(reason) { sn.auto = false; sn.halt = reason; snEv('stop', reason); sgSave(); }
function snRate(type, barrier) {
  if (type && barrier !== undefined && sn.rates[type + barrier]) return sn.rates[type + barrier];
  const t = sn.cfg.tier, rO = sn.rates['DIGITOVER' + t], rU = sn.rates['DIGITUNDER' + (9 - t)];
  return rO || rU || SN_TIERS[t].rate;
}
/* Calcula a stake exata para recuperar 100% do acumulado (cum) + o lucro alvo (target) */
function snGaleStake(cum, target, r) {
  const rate = r || snRate();
  return Math.max(.35, Math.ceil(((cum + target) / (rate - 1)) * 100 - 1e-9) / 100);
}
function snPlan() {
  const c = sn.cfg, r = snRate(), s0 = sgR(Math.max(.35, c.stake));
  const target = sgR(s0 * (r - 1));
  let cum = s0; const stakes = [s0];
  for (let k = 1; k <= c.gales; k++) { const sk = snGaleStake(cum, target, r); stakes.push(sk); cum = sgR(cum + sk); }
  return { stakes, total: sgR(cum), target };
}
function snTick(sym, digit) {
  if (!sn.cfg.syms[sym]) return;
  const a = sn.d[sym] || (sn.d[sym] = []); a.push(digit); if (a.length > 150) a.shift(); sn.ts[sym] = Date.now();
  if (sn.auto) snScan();
}
/* Motor Estatístico Z-Score Binomial + Exaustão de Sequência (avalia Over b e Under 9-b) */
function snEvalDir(d, type, barrier) {
  const T = SN_TIERS[sn.cfg.tier], P = SN_PROF[sn.cfg.prof], p = T.p;
  const isWin = type === 'DIGITOVER' ? (x => x > barrier) : (x => x < barrier);
  const w100 = d.slice(-100).filter(isWin).length;
  const w20 = d.slice(-20).filter(isWin).length;
  const z100 = (100 * p - w100) / Math.sqrt(100 * p * (1 - p));
  const z20 = (20 * p - w20) / Math.sqrt(20 * p * (1 - p));
  let streak = 0;
  for (let i = d.length - 1; i >= 0; i--) { if (!isWin(d[i])) streak++; else break; }
  const reqZ100 = T.z100 * P.mult, reqZ20 = T.z20 * P.mult, reqSt = Math.max(2, Math.round(T.streak * P.mult));
  const ready = z100 >= reqZ100 && z20 >= reqZ20 && streak >= reqSt;
  const score = (z100 / reqZ100) * 0.45 + (z20 / reqZ20) * 0.35 + (streak / reqSt) * 0.20;
  return { type, barrier, w100, w20, z100: Number(z100.toFixed(2)), streak, ready, score: Number(score.toFixed(2)) };
}
function snEvalSym(sym) {
  const d = sn.d[sym] || []; if (d.length < 100) return null;
  const b = sn.cfg.tier;
  const over = snEvalDir(d, 'DIGITOVER', b);
  const under = snEvalDir(d, 'DIGITUNDER', 9 - b);
  return over.score >= under.score ? over : under;
}
function snScan() {
  if (!sn.auto || sn.pending || mx.pending || sgPending || !authorized || !ws || ws.readyState !== 1 || sn.halt) return;
  const P = SN_PROF[sn.cfg.prof], now = Date.now();
  if (now - sn.lastOp < (sn.stage > 0 ? 1200 : P.cool)) return;
  const en = SYMBOLS.filter(s => sn.cfg.syms[s.symbol]);
  if (sn.stage > 0 && en.length && en.every(s => sn.lossSyms.includes(s.symbol))) sn.lossSyms = [];
  let best = null;
  en.forEach(s => {
    if ((sn.bad[s.symbol] || 0) > now || now - (sn.ts[s.symbol] || 0) > 4000) return;
    if (sn.stage > 0 && sn.lossSyms.includes(s.symbol)) return;
    const e = snEvalSym(s.symbol);
    if (e && e.ready && (!best || e.score > best.e.score)) best = { s, e };
  });
  if (best) snEnter(best.s, best.e);
}
function snEnter(S, sig) {
  const c = sn.cfg, st = sn.stage, r = snRate(sig.type, sig.barrier);
  if (st === 0) {
    const plan = snPlan();
    if (plan.total > balance) return snHalt('Saldo insuficiente para cobrir o ciclo completo ($' + plan.total.toFixed(2) + ')');
    if (c.sl > 0 && sn.pl - plan.total < -c.sl) return snHalt('Stop Loss: sem margem para iniciar novo ciclo');
    sn.target = sgR(Math.max(.35, c.stake) * (r - 1));
    sn.cum = 0; sn.seq++;
  }
  const stake = st === 0 ? sgR(Math.max(.35, c.stake)) : snGaleStake(sn.cum, sn.target, r);
  if (stake > balance) return snHalt('Saldo insuficiente para o Gale ' + st);
  if (c.sl > 0 && sn.pl - stake < -c.sl) return snHalt('Stop Loss: próximo gale passaria do limite');
  sn.pending = true; owner = 'sn'; sn.lastOp = Date.now();
  sn.cur = { sym: S.symbol, name: S.name, stake, stage: st, label: snLbl(sig), seq: sn.seq };
  snEv(st === 0 ? 'signal' : 'gale', (st === 0 ? 'SINAL' : 'GALE ' + st) + ' · ' + S.name + ' · ' + snLbl(sig), { name: S.name, label: snLbl(sig), stake, stage: st });
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: sig.type, currency, duration: 1, duration_unit: 't', underlying_symbol: S.symbol, barrier: String(sig.barrier), passthrough: { sn: 1 } };
  try { ws.send(JSON.stringify(req)); } catch (e) { snFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(sn.to); sn.to = setTimeout(() => { if (sn.pending) snFail('Sem resposta da Deriv', true); }, 25000);
}
function snFail(msg, hard) {
  clearTimeout(sn.to); const c = sn.cur; sn.pending = false; owner = null; sn.cur = null; sn.lastOp = Date.now();
  if (c) { sn.bad[c.sym] = Date.now() + 30000; if (c.stage === 0) sn.seq--; }
  sn.fails++;
  if (hard || sn.fails >= 4) snHalt(msg + (hard ? ' · confira o saldo na Deriv' : ' · 4 falhas seguidas'));
  else snEv('info', msg + ' · buscando outra volatilidade');
}
function snLearn(m) {
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price), e = m.echo_req || {};
  if (pr > 0 && ask > 0 && e.contract_type) { const r = pr / ask; if (r > 1.2 && r < 9) sn.rates[e.contract_type + e.barrier] = r; }
}
function snOnResult(won, profit, cc) {
  clearTimeout(sn.to); const cur = sn.cur || {}; sn.pending = false; owner = null; sn.lastOp = Date.now(); sn.fails = 0; profit = Number(profit) || 0;
  const paid = (cc && Number(cc.buy_price) > 0) ? Number(cc.buy_price) : (cur.stake || 0);
  sn.pl = sgR(sn.pl + profit); sn.st[won ? 'ow' : 'ol']++;
  sn.log.unshift({ n: cur.seq, t: new Date().toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: process.env.TZ_PAINEL || 'America/Sao_Paulo' }), name: cur.name + ' · ' + cur.label, k: cur.stage, stake: paid, p: profit });
  sn.log = sn.log.slice(0, 60);
  if (won) {
    sn.st.sw++; snEv('win', 'GANHOU', { amt: profit, name: cur.name, label: cur.label, stage: cur.stage });
    sn.stage = 0; sn.cum = 0; sn.lossSyms = [];
  } else {
    sn.cum = sgR(sn.cum + paid);
    if (cur.sym && !sn.lossSyms.includes(cur.sym)) sn.lossSyms.push(cur.sym);
    if (cur.stage >= sn.cfg.gales) {
      sn.st.sl++; snEv('loss', 'PERDEU a sequência', { amt: -paid, final: true });
      sn.stage = 0; sn.cum = 0; sn.lossSyms = [];
    } else {
      sn.stage++; snEv('loss', 'PERDEU em ' + cur.name + ' · gale ' + sn.stage + ' em outra volatilidade', { amt: -paid });
    }
  }
  sn.cur = null;
  if (sn.cfg.tp > 0 && sn.pl >= sn.cfg.tp) snHalt('Stop Win atingido');
  else if (sn.cfg.sl > 0 && sn.pl <= -sn.cfg.sl) snHalt('Stop Loss atingido');
  sgSave();
}
function snScanView() {
  return SYMBOLS.map(s => {
    const en = !!sn.cfg.syms[s.symbol], e = en ? snEvalSym(s.symbol) : null;
    return { symbol: s.symbol, name: s.name, en, z100: e ? e.z100 : null, streak: e ? e.streak : 0, label: e ? snLbl(e) : '', ready: !!(e && e.ready), score: e ? e.score : 0, blocked: sn.stage > 0 && sn.lossSyms.includes(s.symbol), n: (sn.d[s.symbol] || []).length };
  });
}
function snView() {
  const c = sn.cfg;
  return {
    cfg: c, auto: sn.auto, pending: sn.pending, stage: sn.stage, cum: sn.cum, pl: sn.pl, st: sn.st, log: sn.log.slice(0, 40), ev: sn.ev.slice(-6), halt: sn.halt,
    cur: sn.cur ? { name: sn.cur.name, label: sn.cur.label, stake: sn.cur.stake, stage: sn.cur.stage } : null,
    scan: snScanView(), plan: snPlan(), nextStake: sn.stage > 0 ? snGaleStake(sn.cum, sn.target) : c.stake,
    tiers: Object.keys(SN_TIERS).map(k => ({ k: Number(k), name: SN_TIERS[k].name })),
    profs: Object.keys(SN_PROF).map(k => ({ k, name: SN_PROF[k].name })),
    r: snRate(), bal: balance,
  };
}
function snAction(b) {
  const c = sn.cfg, num = x => parseFloat(String(x).replace(',', '.')), idle = !sn.pending && sn.stage === 0;
  switch (b.m) {
    case 'auto':
      if (sn.auto) { sn.auto = false; snEv('info', 'Sniper parado'); break; }
      if (!authorized) { snEv('info', 'Sem conexão com a Deriv'); break; }
      if (sn.pending || mx.pending || sgPending) { snEv('info', 'Aguarde a operação atual terminar'); break; }
      if (sg.auto) { sg.auto = false; sgSave(); snEv('info', 'Auto-Trade dos Sinais desligado para o Sniper operar'); }
      if (mx.auto) { mx.auto = false; snEv('info', 'Matrix desligado para o Sniper operar'); }
      sn.halt = ''; sn.stage = 0; sn.cum = 0; sn.lossSyms = []; sn.bad = {}; sn.fails = 0; sn.auto = true; sn.lastOp = 0;
      snEv('info', 'Sniper God-Mode ligado · escaneando 10 volatilidades'); sgSub(); snScan(); break;
    case 'stake': { const v = num(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'gales': { const v = Math.round(num(b.v)); if (isFinite(v)) c.gales = Math.min(8, Math.max(0, v)); break; }
    case 'tp': { const v = num(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = num(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(1, sgR(v))); break; }
    case 'tier': { const v = Number(b.v); if (!SN_TIERS[v]) break; if (!idle) { snEv('info', 'Troque o payout quando não houver ciclo em andamento'); break; } c.tier = v; break; }
    case 'prof': if (SN_PROF[b.v]) c.prof = b.v; break;
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.s)) { c.syms[b.s] = !c.syms[b.s]; sgSub(); } break;
    case 'all': { const all = SYMBOLS.every(s => c.syms[s.symbol]); SYMBOLS.forEach(s => c.syms[s.symbol] = !all); sgSub(); break; }
    case 'new':
      if (sn.pending) { snEv('info', 'Aguarde a operação atual terminar'); break; }
      sn.pl = 0; sn.st = { sw: 0, sl: 0, ow: 0, ol: 0 }; sn.log = []; sn.seq = 0; sn.stage = 0; sn.cum = 0; sn.lossSyms = []; sn.halt = '';
      snEv('info', 'Nova sessão'); break;
  }
  sgSave();
}

/* ---------- conexão com a Deriv (REST -> OTP -> WebSocket) ---------- */
let ws = null, authorized = false, balance = 0, currency = 'USD', acct = null, connectId = 0, reconnectTries = 0, reconnectTimer = null, connErr = '';
function scheduleReconnect() { clearTimeout(reconnectTimer); const d = Math.min(30000, 3000 * (++reconnectTries)); reconnectTimer = setTimeout(connect, d); }
async function connect() {
  if (!TOKEN || !APP_ID) { connErr = 'Defina DERIV_TOKEN e DERIV_APP_ID'; return; }
  const my = ++connectId; clearTimeout(reconnectTimer);
  if (ws) { ws.__manual = true; try { ws.close(); } catch (e) {} }
  authorized = false;
  const headers = { Authorization: 'Bearer ' + TOKEN, 'Deriv-App-ID': APP_ID };
  try {
    const r = await fetch(API_BASE + '/trading/v1/options/accounts', { headers });
    const j = await r.json().catch(() => ({}));
    if (!r.ok) throw new Error((j.errors && j.errors[0] && j.errors[0].message) || ('Erro ' + r.status + ' ao listar contas'));
    const list = Array.isArray(j.data) ? j.data : (j.data ? [j.data] : []);
    const acc = list.find(a => a.account_type === accType && a.status !== 'inactive');
    if (!acc) throw new Error('Nenhuma conta ' + accType + ' ativa encontrada para este token');
    const o = await fetch(`${API_BASE}/trading/v1/options/accounts/${acc.account_id}/otp`, { method: 'POST', headers });
    const oj = await o.json().catch(() => ({}));
    if (!o.ok || !oj.data || !oj.data.url) throw new Error((oj.errors && oj.errors[0] && oj.errors[0].message) || ('Erro ' + o.status + ' ao obter OTP'));
    if (my !== connectId) return;
    openSocket(oj.data.url, acc);
  } catch (e) {
    if (my !== connectId) return;
    connErr = e.message; log('Falha ao conectar:', e.message); scheduleReconnect();
  }
}
function openSocket(url, acc) {
  const sock = ws = new WebSocket(url);
  sock.on('open', () => {
    authorized = true; reconnectTries = 0; connErr = ''; acct = acc; currency = acc.currency || 'USD'; balance = Number(acc.balance) || 0;
    sock.__subs = new Set(); sock.__hist = new Set(); sock.__histMx = new Set(); sock.__histSn = new Set(); sg.d = {}; sg.p = {}; mx.d = {}; mx.ts = {}; sn.d = {};
    sock.__ping = setInterval(() => { if (sock.readyState === 1) sock.send(JSON.stringify({ ping: 1 })); }, 20000);
    log('Conectado na Deriv · conta', acc.account_type, acc.account_id);
    sock.send(JSON.stringify({ balance: 1, subscribe: 1 }));
    sgSub();
  });
  sock.on('message', d => { if (sock === ws) onMsg(sock, d.toString()); });
  sock.on('error', e => log('Erro no WebSocket:', e.message));
  sock.on('close', () => {
    clearInterval(sock.__ping);
    if (sock.__manual || ws !== sock) return;
    authorized = false; log('Conexão com a Deriv caiu; reconectando');
    if (sgPending) sgFail(lastTrade && lastTrade.sig, 'Conexão caiu durante a operação');
    if (mx.pending) mxFail('Conexão caiu durante a operação', true);
    if (sn.pending) snFail('Conexão caiu durante a operação', true);
    scheduleReconnect();
  });
}
function sgSub() {
  if (!ws || ws.readyState !== 1 || !authorized) return;
  SYMBOLS.forEach(s => {
    const a = sg.syms[s.symbol], m = mx.cfg.syms[s.symbol], n = sn.cfg.syms[s.symbol];
    if (!a && !m && !n) return;
    if (!ws.__subs.has(s.symbol)) { ws.__subs.add(s.symbol); ws.send(JSON.stringify({ ticks: s.symbol, subscribe: 1 })); }
    if (a && !ws.__hist.has(s.symbol)) { ws.__hist.add(s.symbol); ws.send(JSON.stringify({ ticks_history: s.symbol, count: 300, end: 'latest', style: 'ticks', passthrough: { sg: 1 } })); }
    if (m && !ws.__histMx.has(s.symbol)) { ws.__histMx.add(s.symbol); ws.send(JSON.stringify({ ticks_history: s.symbol, count: 300, end: 'latest', style: 'ticks', passthrough: { mx: 1 } })); }
    if (n && !ws.__histSn.has(s.symbol)) { ws.__histSn.add(s.symbol); ws.send(JSON.stringify({ ticks_history: s.symbol, count: 120, end: 'latest', style: 'ticks', passthrough: { sn: 1 } })); }
  });
}
function onMsg(sock, raw) {
  let m; try { m = JSON.parse(raw); } catch (e) { return; }
  if (m.error) {
    if ((m.msg_type === 'proposal' || m.msg_type === 'buy') && owner === 'sn' && sn.pending) snFail(m.error.message || 'Erro na ordem', false);
    else if ((m.msg_type === 'proposal' || m.msg_type === 'buy') && owner === 'mx' && mx.pending) mxFail(m.error.message || 'Erro na ordem', false);
    else if ((m.msg_type === 'proposal' || m.msg_type === 'buy') && sgPending) sgFail(lastTrade && lastTrade.sig, m.error.message || 'Erro na ordem');
    else log('Deriv:', m.msg_type || '', m.error.message || ''); return;
  }
  switch (m.msg_type) {
    case 'tick': {
      const t = m.tick; if (!t) break;
      const sym = t.symbol || t.underlying_symbol, q = Number(t.quote), pip = t.pip_size !== undefined ? t.pip_size : 2;
      const dg = Number(q.toFixed(pip).slice(-1)); sgTick(sym, dg, q); mxTick(sym, dg); snTick(sym, dg); break;
    }
    case 'balance': if (m.balance && m.balance.balance !== undefined) { balance = Number(m.balance.balance); if (m.balance.currency) currency = m.balance.currency; } break;
    case 'history': {
      const pt = m.echo_req && m.echo_req.passthrough; if (!pt || !m.history) break;
      const sym = m.echo_req.ticks_history, pip = m.pip_size || 2, pr = m.history.prices.map(Number);
      if (pt.sg) {
        sg.d[sym] = (sg.d[sym] || []).concat(pr.map(q => Number(q.toFixed(pip).slice(-1))).reverse()).slice(0, 500);
        sg.p[sym] = pr.slice(-40).concat(sg.p[sym] || []).slice(-40);
      }
      if (pt.sn) sn.d[sym] = pr.map(q => Number(q.toFixed(pip).slice(-1))).concat(sn.d[sym] || []).slice(-150);
      if (pt.mx) mx.d[sym] = pr.map(q => Number(q.toFixed(pip).slice(-1))).concat(mx.d[sym] || []).slice(-300);
      break;
    }
    case 'proposal':
      if (m.proposal) {
        if (owner === 'sn' && sn.pending) { snLearn(m); sock.send(JSON.stringify({ buy: m.proposal.id, price: m.proposal.ask_price, subscribe: 1 })); }
        else if (owner === 'mx' && mx.pending) { mxLearn(m); sock.send(JSON.stringify({ buy: m.proposal.id, price: m.proposal.ask_price, subscribe: 1 })); }
        else if (sgPending) sock.send(JSON.stringify({ buy: m.proposal.id, price: m.proposal.ask_price, subscribe: 1 }));
      } break;
    case 'proposal_open_contract': {
      const c = m.proposal_open_contract;
      if (c && (c.status === 'sold' || c.is_sold)) {
        if (owner === 'sn' && sn.pending) snOnResult(Number(c.profit) > 0, c.profit, c);
        else if (owner === 'mx' && mx.pending) mxOnResult(Number(c.profit) > 0, c.profit, c);
        else if (sgPending) sgOnResult(Number(c.profit) > 0, c.profit, c);
      } break;
    }
  }
}

/* ---------- servidor HTTP (painel + API com senha) ---------- */
const sha = x => crypto.createHash('sha256').update(String(x)).digest();
const sessions = new Set(), fails = new Map();
const ipOf = req => String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
function readBody(req) { return new Promise((res, rej) => { let b = ''; req.on('data', d => { b += d; if (b.length > 10000) { rej(new Error('big')); req.destroy(); } }); req.on('end', () => { try { res(b ? JSON.parse(b) : {}); } catch (e) { res({}); } }); }); }
const send = (res, code, obj) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(obj)); };
const authed = req => sessions.has(String(req.headers['x-token'] || ''));
const PANEL = fs.readFileSync(path.join(__dirname, 'painel.html'));
http.createServer(async (req, res) => {
  try {
    const url = (req.url || '/').split('?')[0];
    if (req.method === 'GET' && (url === '/' || url === '/index.html')) { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }); return res.end(PANEL); }
    if (req.method === 'GET' && url === '/health') { res.writeHead(200); return res.end('ok'); }
    if (req.method === 'POST' && url === '/api/login') {
      const ip = ipOf(req), f = fails.get(ip) || { n: 0, until: 0 };
      if (f.until > Date.now()) return send(res, 429, { error: 'Muitas tentativas. Aguarde alguns minutos.' });
      const b = await readBody(req);
      if (crypto.timingSafeEqual(sha(b.senha || ''), sha(SENHA))) {
        fails.delete(ip); const t = crypto.randomBytes(24).toString('hex'); sessions.add(t);
        if (sessions.size > 20) sessions.delete(sessions.values().next().value);
        return send(res, 200, { token: t });
      }
      f.n++; if (f.n >= 5) { f.until = Date.now() + 10 * 60 * 1000; f.n = 0; } fails.set(ip, f);
      return send(res, 401, { error: 'Senha incorreta' });
    }
    if (url === '/api/state' && req.method === 'GET') { if (!authed(req)) return send(res, 401, { error: 'login' }); return send(res, 200, snapshot()); }
    if (url === '/api/do' && req.method === 'POST') {
      if (!authed(req)) return send(res, 401, { error: 'login' });
      doAction(await readBody(req)); return send(res, 200, snapshot());
    }
    res.writeHead(404); res.end('not found');
  } catch (e) { log('Erro HTTP:', e.message); try { send(res, 500, { error: 'erro' }); } catch (x) {} }
}).listen(PORT, () => log('Painel ouvindo na porta', PORT, '· conta', accType));

setInterval(sgLoop, 1000);
connect();
process.on('unhandledRejection', e => log('unhandledRejection', e && e.message));
process.on('uncaughtException', e => log('uncaughtException', e && e.message));

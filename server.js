'use strict';
/* TurboTrade AI · Sinais na nuvem
   Roda 24h num servidor: conecta na Deriv, gera sinais e opera (Sinais, Matrix, Rainha dos Dígitos e Preferido dos Traders).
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

/* ---------- SNIPER · laboratório estatístico (somente observação, sem ordens) ---------- */
const SNIPER_FILE = path.join(DATA_DIR, 'sniper-lab.json');
let sniperSaved = {};
try { sniperSaved = JSON.parse(fs.readFileSync(SNIPER_FILE, 'utf8')); } catch (e) {}
const sniper = {
  enabled: sniperSaved.enabled !== false,
  startedAt: Number(sniperSaved.startedAt) || Date.now(),
  data: {},
  stats: (sniperSaved.stats && typeof sniperSaved.stats === 'object') ? sniperSaved.stats : {},
  lastSave: 0,
  tradeEnabled: false, pending: false, cur: null, lastOp: 0, to: null,
  pl: Number(sniperSaved.trade && sniperSaved.trade.pl) || 0,
  wins: Number(sniperSaved.trade && sniperSaved.trade.wins) || 0,
  losses: Number(sniperSaved.trade && sniperSaved.trade.losses) || 0,
  log: Array.isArray(sniperSaved.trade && sniperSaved.trade.log) ? sniperSaved.trade.log.slice(0,30) : [],
  hourStart: Date.now(), hourCount: 0, halt: '', fails: 0, bad: {},
  cfg: { stake: 0.35, virtualLoss: 2.00, stopLoss: 5.00, takeProfit: 5.00, maxHour: 6, duration: 1, minSamples: 120, minLowerEV: 0.01, ...(sniperSaved.cfg || {}) },
  phase: 'AGUARDANDO MERCADO', activity: 'Conecte-se à Deriv para iniciar a leitura dos ticks.', market: '', lastTickAt: 0, ticks: 0, signal: null,
};
const SNIPER_METHODS = [
  { id: 'even_majority', name: 'Dígitos · Par/Ímpar por maioria', family: 'DIGITS' },
  { id: 'over1_base', name: 'Dígitos · Over 1 (referência)', family: 'DIGITS' },
  { id: 'under8_base', name: 'Dígitos · Under 8 (referência)', family: 'DIGITS' },
  { id: 'match_mode', name: 'Dígitos · Matches (dígito modal)', family: 'DIGITS' },
  { id: 'diff_mode', name: 'Dígitos · Differs (dígito modal)', family: 'DIGITS' },
  { id: 'rise_momentum', name: 'Rise/Fall · Momentum 5 ticks', family: 'RISE_FALL' },
  { id: 'rise_reversal', name: 'Rise/Fall · Reversão 5 ticks', family: 'RISE_FALL' },
];
function sniperStat(sym, id) {
  const key = sym + ':' + id;
  return sniper.stats[key] || (sniper.stats[key] = { n: 0, w: 0, l: 0, flat: 0 });
}
function sniperRecord(sym, id, won, flat = false) {
  const st = sniperStat(sym, id);
  if (flat) { st.flat++; return; }
  st.n++; if (won) st.w++; else st.l++;
}
function sniperTick(sym, quote, pip) {
  if (!sniper.enabled || !Number.isFinite(quote)) return;
  const a = sniper.data[sym] || (sniper.data[sym] = []);
  if (a.length >= 30) {
    const prev = a[a.length - 1], dg = Number(quote.toFixed(pip).slice(-1));
    const recent = a.slice(-50), even = recent.filter(x => x.d % 2 === 0).length;
    const modeCounts = Array(10).fill(0); recent.forEach(x => modeCounts[x.d]++);
    let mode = 0; for (let i = 1; i < 10; i++) if (modeCounts[i] > modeCounts[mode]) mode = i;
    const parityPickEven = even >= recent.length / 2;
    sniperRecord(sym, 'even_majority', (dg % 2 === 0) === parityPickEven);
    sniperRecord(sym, 'over1_base', dg > 1);
    sniperRecord(sym, 'under8_base', dg < 8);
    sniperRecord(sym, 'match_mode', dg === mode);
    sniperRecord(sym, 'diff_mode', dg !== mode);
    const changes = a.slice(-6).map((x, i, z) => i ? Math.sign(x.q - z[i - 1].q) : 0).filter(x => x !== 0);
    if (changes.length >= 3) {
      const up = changes.filter(x => x > 0).length, down = changes.length - up;
      const momentumUp = up >= down;
      const move = Math.sign(quote - prev.q);
      if (!move) { sniperRecord(sym, 'rise_momentum', false, true); sniperRecord(sym, 'rise_reversal', false, true); }
      else {
        sniperRecord(sym, 'rise_momentum', (move > 0) === momentumUp);
        sniperRecord(sym, 'rise_reversal', (move > 0) !== momentumUp);
      }
    }
  }
  a.push({ q: quote, d: Number(quote.toFixed(pip).slice(-1)) });
  if (a.length > 600) a.shift();
  if(sniper.tradeEnabled)sniperScan();
}
function sniperPersist() {
  const now = Date.now(); if (now - sniper.lastSave < 30000) return;
  sniper.lastSave = now;
  try { fs.mkdirSync(DATA_DIR, { recursive: true }); fs.writeFileSync(SNIPER_FILE, JSON.stringify({ enabled: sniper.enabled, startedAt: sniper.startedAt, stats: sniper.stats, trade: { pl: sniper.pl, wins: sniper.wins, losses: sniper.losses, log: sniper.log }, cfg: sniper.cfg })); }
  catch (e) { log('[sniper] falha ao salvar laboratório:', e.message); }
}
function sniperView() {
  const rows = [];
  SYMBOLS.forEach(s => SNIPER_METHODS.forEach(m => {
    const st = sniperStat(s.symbol, m.id);
    rows.push({ symbol: s.symbol, name: s.name, method: m.id, label: m.name, family: m.family, n: st.n, w: st.w, l: st.l, flat: st.flat, hit: st.n ? st.w / st.n : null });
  }));
  const totals = { n: 0, w: 0, l: 0, flat: 0 };
  rows.forEach(r => { totals.n += r.n; totals.w += r.w; totals.l += r.l; totals.flat += r.flat; });
  const ranking = SNIPER_METHODS.map(m => {
    const z = rows.filter(r => r.method === m.id), n = z.reduce((a, x) => a + x.n, 0), w = z.reduce((a, x) => a + x.w, 0), l = z.reduce((a, x) => a + x.l, 0), flat = z.reduce((a, x) => a + x.flat, 0);
    return { id: m.id, label: m.name, family: m.family, n, w, l, flat, hit: n ? w / n : null, ready: n >= 500 && (w / Math.max(1, n)) > .5 };
  }).sort((a, b) => (b.hit || 0) - (a.hit || 0));
  return { enabled: sniper.enabled, startedAt: sniper.startedAt, totals, ranking, rows: rows.filter(r => r.n || r.flat).sort((a, b) => (b.hit || 0) - (a.hit || 0)).slice(0, 24), minSample: 500, mode: 'DEMO_COM_VALIDACAO', phase:sniper.phase, activity:sniper.activity, market:sniper.market, lastTickAt:sniper.lastTickAt, ticks:sniper.ticks, signal:sniper.signal, cfg:sniper.cfg, trade: { enabled:sniper.tradeEnabled, pending:sniper.pending, pl:sniper.pl, wins:sniper.wins, losses:sniper.losses, halt:sniper.halt, stake:sniper.cfg.stake, virtualLoss:sniper.cfg.virtualLoss, stopLoss:sniper.cfg.stopLoss, takeProfit:sniper.cfg.takeProfit, maxHour:sniper.cfg.maxHour, duration:sniper.cfg.duration, log:sniper.log.slice(0,18), account:accType } };
}


/* ---------- SNIPER OPERATOR · configurações próprias, sem martingale ---------- */
function sniperWilson(st, z=1.645) {
  const n=st.n||0; if(n<120)return 0;
  const p=st.w/n, z2=z*z, den=1+z2/n;
  return Math.max(0,(p+z2/(2*n)-z*Math.sqrt((p*(1-p)+z2/(4*n))/n))/den);
}
function sniperPrediction(sym) {
  const a=sniper.data[sym]||[]; if(a.length<50)return null;
  const recent=a.slice(-50), even=recent.filter(x=>x.d%2===0).length;
  const counts=Array(10).fill(0); recent.forEach(x=>counts[x.d]++);
  let mode=0; for(let i=1;i<10;i++)if(counts[i]>counts[mode])mode=i;
  const changes=a.slice(-6).map((x,i,z)=>i?Math.sign(x.q-z[i-1].q):0).filter(Boolean);
  const ups=changes.filter(x=>x>0).length, downs=changes.length-ups;
  const momentumUp=ups>=downs;
  const choices=[
    {id:'even_majority',type:even>=25?'DIGITEVEN':'DIGITODD',label:even>=25?'Even':'Odd',barrier:null},
    {id:'over1_base',type:'DIGITOVER',label:'Over 1',barrier:'1'},
    {id:'under8_base',type:'DIGITUNDER',label:'Under 8',barrier:'8'},
    {id:'match_mode',type:'DIGITMATCH',label:'Matches '+mode,barrier:String(mode)},
    {id:'diff_mode',type:'DIGITDIFF',label:'Differs '+mode,barrier:String(mode)},
  ];
  if(changes.length>=3){choices.push({id:'rise_momentum',type:momentumUp?'CALL':'PUT',label:momentumUp?'Rise':'Fall',barrier:null});choices.push({id:'rise_reversal',type:momentumUp?'PUT':'CALL',label:momentumUp?'Fall (reversão)':'Rise (reversão)',barrier:null});}
  const scored=choices.map(c=>{const st=sniperStat(sym,c.id);return {...c,n:st.n,w:st.w,hit:st.n?st.w/st.n:0,lb:sniperWilson(st)};})
    .filter(c=>c.n>=120 && c.lb>0 && (sniper.bad[sym+':'+c.id]||0)<=Date.now()).sort((a,b)=>b.lb-a.lb);
  return scored[0]||null;
}
function sniperLog(type,msg,extra={}) {
  sniper.log.unshift({t:nowT(),type,msg,...extra}); sniper.log=sniper.log.slice(0,30);
  log('[sniper]',type,msg);
}
function sniperRelease(cool=15000) {
  clearTimeout(sniper.to); sniper.pending=false; sniper.cur=null; owner=null; sniper.lastOp=Date.now();
  if(cool)sniper.lastOp=Date.now()+Math.max(0,cool-15000);
}
function sniperHalt(reason) {
  sniper.tradeEnabled=false; sniper.halt=reason; sniper.phase='PAUSADO POR PROTEÇÃO'; sniper.activity=reason; sniperLog('stop',reason); sniperPersist();
}
function sniperScan() {
  if(!sniper.enabled||!sniper.tradeEnabled||sniper.pending||anyPending()||!authorized||!ws||ws.readyState!==1)return;
  if(accType!=='demo'||!acct||acct.account_type!=='demo'){sniperHalt('Bloqueado: Sniper só pode operar na conta DEMO.');return;}
  const now=Date.now();
  if(now-sniper.hourStart>=3600000){sniper.hourStart=now;sniper.hourCount=0;}
  const cfg=sniper.cfg;
  if(sniper.pl<=-Math.min(Number(cfg.stopLoss)||999999,Number(cfg.virtualLoss)||999999)){sniperHalt('Loss virtual / Stop Loss da sessão atingido.');return;}
  if(Number(cfg.takeProfit)>0 && sniper.pl>=Number(cfg.takeProfit)){sniperHalt('Stop Win da sessão atingido (+$'+Number(cfg.takeProfit).toFixed(2)+').');return;}
  if(sniper.hourCount>=Number(cfg.maxHour)){if(!sniper.halt)sniper.halt='Limite de '+cfg.maxHour+' entradas por hora atingido.';sniper.phase='LIMITE DE ENTRADAS';sniper.activity=sniper.halt;return;}
  if(now-sniper.lastOp<20000)return;
  if(balance<Number(cfg.stake)){sniperHalt('Saldo demo insuficiente para a entrada configurada.');return;}
  let best=null;
  for(const S of SYMBOLS){
    const c=sniperPrediction(S.symbol); if(!c)continue;
    if(!best||c.lb>best.c.lb)best={S,c};
  }
  if(!best){sniper.phase='SEM SINAL VALIDADO';sniper.activity='Comparando as hipóteses com amostra mínima e limite estatístico. Nenhuma passou os filtros neste tick.';return;}
  const {S,c}=best;
  sniper.phase='VALIDANDO PROPOSTA'; sniper.market=S.symbol; sniper.signal={symbol:S.symbol,name:S.name,method:c.id,label:c.label,hit:c.hit,lower:c.lb,n:c.n}; sniper.activity='Sinal candidato: '+S.name+' · '+c.label+'. Solicitando preço e payout à Deriv antes de decidir a compra.';
  sniper.pending=true; owner='sn';
  const req={proposal:1,amount:Number(cfg.stake),basis:'stake',contract_type:c.type,currency,duration:Number(cfg.duration),duration_unit:'t',underlying_symbol:S.symbol,passthrough:{sn:1}};
  if(c.barrier!==null)req.barrier=c.barrier;
  sniper.cur={sym:S.symbol,name:S.name,method:c.id,label:c.label,lb:c.lb,n:c.n,stake:Number(cfg.stake),req,bought:false};
  sniper.phase='PEDINDO PROPOSTA'; sniper.activity='Enviando consulta de preço/payout. Ainda não é uma compra.';
  sniperLog('scan',S.name+' · '+c.label+' · amostra '+c.n+' · limite inferior 90% '+(c.lb*100).toFixed(1)+'% · pedindo payout à Deriv.');
  try{ws.send(JSON.stringify(req));}catch(e){sniperFail('Falha ao pedir proposta à Deriv.');return;}
  clearTimeout(sniper.to);sniper.to=setTimeout(()=>{if(sniper.pending)sniperFail('Tempo esgotado aguardando proposta/compra.');},12000);
}
function sniperProposal(m) {
  const c=sniper.cur;if(!c||!sniper.pending)return false;
  if(!sniper.tradeEnabled||accType!=='demo'||!acct||acct.account_type!=='demo'){sniperFail('Compra cancelada: conta não está em DEMO ou Sniper foi desligado.');return false;}
  const ask=Number(m.proposal.ask_price),payout=Number(m.proposal.payout),ratio=ask>0?payout/ask:0,ev=c.hit*ratio-1,lowerEv=c.lb*ratio-1;
  if(!(ask>0)||ask>Number(sniper.cfg.stake)+0.001||ask>balance||!Number.isFinite(lowerEv)||lowerEv<Number(sniper.cfg.minLowerEV)){
    sniper.phase='SINAL REJEITADO'; sniper.activity='A proposta não passou no filtro de payout/valor esperado conservador. Continuando a análise.';
    sniperLog('skip',c.name+' · '+c.label+' recusado · EV conservador '+(Number.isFinite(lowerEv)?(lowerEv*100).toFixed(1):'--')+'% · payout x'+(ratio||0).toFixed(2));
    sniper.bad[c.sym+':'+c.method]=Date.now()+120000;
    sniperRelease(15000);return false;
  }
  c.ask=ask;c.payout=payout;c.ratio=ratio;c.ev=ev;c.lowerEv=lowerEv;
  sniper.phase='ENVIANDO COMPRA'; sniper.activity='Payout validado. Enviando ordem de compra à Deriv DEMO.';
  sniperLog('buy',c.name+' · '+c.label+' · $'+ask.toFixed(2)+' · EV histórico '+(ev*100).toFixed(1)+'% · limite inferior '+(lowerEv*100).toFixed(1)+'%');
  return true;
}
function sniperBought(m) {
  const c=sniper.cur;if(!c||!sniper.pending)return;
  c.bought=true;sniper.phase='CONTRATO ABERTO';sniper.activity='Contrato confirmado pela Deriv. Aguardando liquidação e resultado.';c.cid=m.buy.contract_id;c.paid=Number(m.buy.buy_price)||c.ask;sniper.hourCount++;
  clearTimeout(sniper.to);sniper.to=setTimeout(()=>{if(sniper.pending&&sniper.cur&&sniper.cur.bought)sniperHalt('Contrato comprado, mas resultado não chegou. Verifique o histórico da Deriv.');},90000);
  sniperLog('open','COMPRA DEMO CONFIRMADA #'+c.cid+' · '+c.name+' · '+c.label+' · $'+c.paid.toFixed(2));
}
function sniperOnResult(c) {
  const cur=sniper.cur;if(!cur||!cur.bought)return;
  clearTimeout(sniper.to);const profit=Number(c.profit)||0,won=profit>0;
  sniper.pl=sgR(sniper.pl+profit);sniper[won?'wins':'losses']++;
  sniperLog(won?'win':'loss',(won?'WIN':'LOSS')+' · '+cur.name+' · '+cur.label+' · resultado '+(profit>=0?'+':'')+'$'+profit.toFixed(2),{profit,symbol:cur.sym,method:cur.method});
  sniper.pending=false;sniper.cur=null;owner=null;sniper.lastOp=Date.now();sniper.fails=0;sniper.phase=won?'RESULTADO POSITIVO':'RESULTADO NEGATIVO';sniper.activity='Contrato liquidado. Resultado '+(won?'positivo':'negativo')+' de '+(profit>=0?'+':'')+'$'+profit.toFixed(2)+'. Voltando à análise ao vivo.';
  if(sniper.pl<=-Math.min(Number(sniper.cfg.stopLoss)||999999,Number(sniper.cfg.virtualLoss)||999999))sniperHalt('Loss virtual / Stop Loss da sessão atingido.');
  else if(Number(sniper.cfg.takeProfit)>0 && sniper.pl>=Number(sniper.cfg.takeProfit))sniperHalt('Stop Win da sessão atingido.');
  sniperPersist();
}
function sniperFail(msg) {
  const bought=!!(sniper.cur&&sniper.cur.bought);sniperLog('error',msg);sniperRelease(30000);sniper.fails++;
  sniper.phase='ERRO / RECUPERAÇÃO';sniper.activity=msg+' Verificando a conexão antes de retomar.';if(bought||sniper.fails>=3)sniperHalt(msg+' · entradas pausadas por segurança.');
}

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
let sgPending = false, lastTrade = null, owner = null;   // owner: quem tem a operação em andamento ('sg', 'mx', 'rn', 'pt' ou 'ai')
const sgR = n => Math.round(n * 100) / 100;
let saveT = null;
function sgSave() {
  clearTimeout(saveT);
  saveT = setTimeout(() => {
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const cfg = {}; Object.keys(sgDef).forEach(k => cfg[k] = sg[k]);
      fs.writeFileSync(STATE_FILE, JSON.stringify({ cfg, pl: sg.pl, h: sg.h, acct: accType, stats: sgStats, mx: { cfg: mx.cfg, pl: mx.pl, st: mx.st, log: mx.log, seq: mx.seq }, rn: engSave(rn), pt: engSave(pt), ai: engSave(ai), nn: engSave(nn), pc: engSave(pc) }));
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
  if (mx.pending || rn.pending || pt.pending || ai.pending) { sgToast('Outra estratégia está operando; aguarde'); return false; }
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
      if (b.k === 'auto' && sg.auto) stopOthers('sg');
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
    case 'rn': rnAction(b); break;
    case 'pt': ptAction(b); break;
    case 'ai': aiAction(b); break;
    case 'nn': nnAction(b); break;
    case 'pc': pcAction(b); break;
    case 'sniper':
      if (b.m === 'toggle') { sniper.enabled = !sniper.enabled; if (!sniper.enabled && sniper.tradeEnabled) { sniper.tradeEnabled=false; sniper.halt='Coleta pausada.'; } if (sniper.enabled) { sniper.startedAt = Date.now(); sgSub(); } sniper.lastSave = 0; sniperPersist(); }
      else if (b.m === 'cfg') { const k=String(b.k||''); const limits={stake:[0.35,100],virtualLoss:[0.35,10000],stopLoss:[0.35,10000],takeProfit:[0,10000],maxHour:[1,60],duration:[1,10]}; if(limits[k]){const v=Number(b.v),[lo,hi]=limits[k];if(Number.isFinite(v)&&v>=lo&&v<=hi){sniper.cfg[k]=k==='maxHour'||k==='duration'?Math.round(v):Math.round(v*100)/100;sniper.lastSave=0;sniperPersist();sniper.activity='Configuração atualizada: '+k+' = '+sniper.cfg[k]+'.';}} }
      else if (b.m === 'trade') { if (b.v === true && sniper.enabled && accType === 'demo' && authorized && !anyPending()) { stopOthers('sniper'); sniper.tradeEnabled=true; sniper.halt=''; sniper.fails=0; sniper.lastOp=Date.now()-20000; sniper.hourStart=Date.now(); sniper.hourCount=0; sniper.phase='OPERADOR ATIVO';sniper.activity='Iniciando varredura dos índices habilitados e buscando sinal estatisticamente validado.';sniperLog('start','Entradas automáticas DEMO ativadas · stake $'+sniper.cfg.stake+' · sem martingale.'); } else if (b.v === false) { sniper.tradeEnabled=false; sniper.halt='Entradas pausadas pelo usuário.';sniper.phase='PAUSADO PELO USUÁRIO';sniper.activity=sniper.halt; sniperLog('stop',sniper.halt); } }
      else if (b.m === 'reset' && b.ok === true && !sniper.pending) { sniper.stats = {}; sniper.startedAt = Date.now(); sniper.lastSave = 0; sniperPersist(); }
      break;
    case 'zeroStats': sgStats[accType] = { rw: 0, rl: 0, vw: 0, vl: 0 }; sgSave(); sgToast('Contador de acertos zerado'); break;
    case 'acct': {
      if (b.v !== 'demo' && b.v !== 'real') break;
      if (b.v === accType) break;
      if (b.v === 'real' && b.ok !== true) break;                       // real exige confirmação explícita do painel
      if (anyPending()) { sgToast('Aguarde a operação atual terminar para trocar de conta'); break; }
      accType = b.v; sg.auto = false; mx.auto = false; mx.stage = 0; mx.cum = 0; mx.lossSyms = []; mx.halt = ''; rnReset(); ptReset(); aiReset(); nnReset(); pcReset(); sg.mL = 0; sg.stake = sg.base; sg.pl = 0; sg.vc = 0; sg.vReal = false; sg.cycStop = false; sg.cycL = 0;
      sg.sigs = []; sg.q = []; sg.vp = []; sg.d = {}; sg.p = {};
      acct = null; authorized = false; balance = 0; connErr = ''; reconnectTries = 0;
      sgSave(); sgToast('Trocando para a conta ' + accType.toUpperCase() + ' · Auto-Trade desligado'); connect(); break;
    }
  }
}
function snapshot(withR) {
  const now = Date.now(), cfg = {}; Object.keys(sgDef).forEach(k => cfg[k] = sg[k]);
  return {
    now, cfg, remain: 20 - Math.floor((now % 20000) / 1000), pl: sg.pl, h: sg.h, symbols: SYMBOLS,
    mx: mxView(), rn: rnView(), pt: ptView(), ai: aiView(), nn: nnView(), pc: pcView(), ...(withR ? { pcr: pcResearch() } : {}), sniper: sniperView(), stats: stz(), mL: sg.mL, vc: sg.vc, vReal: sg.vReal, cycStop: sg.cycStop, cycL: sg.cycL, pending: sgPending,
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
  if (!mx.auto || mx.pending || rn.pending || pt.pending || ai.pending || sgPending || !authorized || !ws || ws.readyState !== 1 || mx.halt) return;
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
      if (anyPending()) { mxEv('info', 'Aguarde a operação atual terminar'); break; }
      stopOthers('mx');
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

/* ---------- RAINHA DOS DÍGITOS e PREFERIDO DOS TRADERS · duas estratégias independentes ----------
   Regras comuns: uma operação por vez no total (owner), anti-deadlock (erro/payout fora da faixa → pending=false, owner=null,
   clearTimeout e cooldown de 15 s no ativo) e persistência em data/state.json (cfg, pl, st, seq, log).
   RAINHA: DIGITOVER 7 / DIGITUNDER 2 (1 tick, ~390%), scanner multi-volatilidade, Z-Score binomial (100 e 20 ticks) + streak,
           loss virtual (vN) e gale matemático em OUTRA volatilidade.
   PREFERIDO: CALL/PUT 5 ticks com barreira deslocada (mult × Δ médio), EMA 9/21/50 + RSI + rompimento de 15 ticks,
              só compra com retorno entre 1.90 e 4.50, mão fixa ou 1 gale, pausa após 3 sequências perdidas. */
const nowT = () => new Date().toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit', second: '2-digit', timeZone: process.env.TZ_PAINEL || 'America/Sao_Paulo' });
const anyPending = () => sgPending || mx.pending || rn.pending || pt.pending || ai.pending || nn.pending || pc.pending || sniper.pending;
const engSave = b => ({ cfg: b.cfg, pl: b.pl, st: b.st, log: b.log, seq: b.seq, ...(b.eval ? { eval: b.eval } : {}) });
const engGale = (cum, target, rate) => Math.max(.35, Math.ceil(((cum + target) / (rate - 1)) * 100 - 1e-9) / 100);
function engMk(key, defCfg, defSyms) {
  const sv = saved[key] || {}, b = {
    key, cfg: Object.assign({}, defCfg, sv.cfg || {}), pl: Number(sv.pl) || 0, st: Object.assign({ w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0 }, sv.st || {}),
    log: Array.isArray(sv.log) ? sv.log.slice(0, 60) : [], seq: Number(sv.seq) || 0,
    auto: false, pending: false, stage: 0, cum: 0, target: 0, lossSyms: [], cur: null, lastOp: 0, halt: '', to: null, fails: 0, bad: {}, ts: {}, ev: [], evId: 0,
  };
  b.cfg.syms = Object.assign({}, b.cfg.syms); if (!Object.values(b.cfg.syms).some(Boolean)) defSyms.forEach(s => b.cfg.syms[s] = true);
  return b;
}
function engEv(b, tag, type, text, extra) {
  b.ev.push(Object.assign({ id: ++b.evId, type, text, ts: Date.now() }, extra || {})); if (b.ev.length > 12) b.ev.shift();
  log('[' + tag + ']', type, text);
}
function engHalt(b, tag, reason) { b.auto = false; b.halt = reason; engEv(b, tag, 'stop', reason); sgSave(); }
/* Bloqueio mútuo: ao ligar uma estratégia, desliga o automático das outras */
function stopOthers(me) {
  if (me !== 'sniper' && sniper.tradeEnabled) { sniper.tradeEnabled=false; sniper.halt='Desligado porque outro módulo foi ativado.'; sniperLog('stop',sniper.halt); }
  if (me !== 'sg' && sg.auto) { sg.auto = false; sgToast('Auto-Trade dos Sinais desligado'); }
  if (me !== 'mx' && mx.auto) { mx.auto = false; mxEv('info', 'Matrix desligado'); }
  if (me !== 'rn' && rn.auto) { rn.auto = false; rnEv('info', 'Rainha dos Dígitos desligada'); }
  if (me !== 'pt' && pt.auto) { pt.auto = false; ptEv('info', 'Caçador de Probabilidade desligado'); }
  if (me !== 'ai' && ai.auto) { ai.auto = false; ai.thinking = false; aiEv('info', 'IA operadora desligada'); }
  if (me !== 'nn' && nn.auto) { nn.auto = false; nnEv('info', 'Neural desligada'); }
  if (me !== 'pc' && pc.auto) { pc.auto = false; pcEv('info', 'Precisão desligada'); }
  if (me === 'sniper') { pc.auto=false; sg.auto=false; mx.auto=false; rn.auto=false; pt.auto=false; ai.auto=false; ai.thinking=false; nn.auto=false; }
  sgSave();
}
const engNum = x => parseFloat(String(x).replace(',', '.'));

/* =====================  RAINHA DOS DÍGITOS  ===================== */
const RN_RIG = {
  surg: { name: 'Cirúrgico', w100: 71, w20: 70, minLoss: 2 },
  bal: { name: 'Equilibrado', w100: 68, w20: 65, minLoss: 1 },
  agr: { name: 'Agressivo', w100: 65, w20: 60, minLoss: 1 },
};
const RN_SD = {
  O: { type: 'DIGITOVER', bar: '2', lbl: 'Over 2', zone: '3 a 9', win: d => d > 2 },
  U: { type: 'DIGITUNDER', bar: '7', lbl: 'Under 7', zone: '0 a 6', win: d => d < 7 },
};
const rn = Object.assign(engMk('rn', { stake: .35, vN: 1, gales: 3, rig: 'bal', tp: 3, sl: 15, syms: {} }, SYMBOLS.map(s => s.symbol)), { vc: 0, vReal: false, vp: [], d: {}, rates: {} });
if (!rn.cfg.v2) { if (rn.cfg.gales > 4) rn.cfg.gales = 3; if (rn.cfg.vN > 2) rn.cfg.vN = 1; rn.cfg.v2 = true; }   // migra state.json da versão Over 7 / Under 2
const rnEv = (t, x, e) => engEv(rn, 'rainha', t, x, e), rnHalt = r => engHalt(rn, 'rainha', r);
const rnRate = t => rn.rates[t] || 1.40;
const rnReal = () => rn.cfg.vN === 0 || rn.vReal || rn.stage > 0;
function rnReset() { rn.auto = false; rn.pending = false; owner = owner === 'rn' ? null : owner; clearTimeout(rn.to); rn.cur = null; rn.stage = 0; rn.cum = 0; rn.target = 0; rn.lossSyms = []; rn.vc = 0; rn.vReal = false; rn.vp = []; rn.d = {}; rn.ts = {}; rn.bad = {}; rn.fails = 0; rn.halt = ''; rn.pl = 0; }
function rnPlan(stake0, gales) {
  const r = rnRate('DIGITOVER'), target = stake0 * (r - 1); let cum = stake0; const stakes = [stake0];
  for (let k = 1; k <= gales; k++) { const s = engGale(cum, target, r); stakes.push(s); cum = sgR(cum + s); }
  return { stakes, total: sgR(cum), target: sgR(target) };
}
const rnZ = (k, n, p) => (k - n * p) / Math.sqrt(n * p * (1 - p));
/* d: dígitos em ordem cronológica (mais antigo → mais recente). Zona vencedora = 20% dos dígitos (p = 0.2) */
function rnEval(sym) {
  const d = rn.d[sym] || []; if (d.length < 100) return null;
  const R = RN_RIG[rn.cfg.rig] || RN_RIG.bal, w100 = d.slice(-100), w20 = d.slice(-20); let best = null;
  ['O', 'U'].forEach(k => {
    const S = RN_SD[k], z100 = w100.filter(S.win).length, z20 = Math.round(w20.filter(S.win).length / w20.length * 100);   // taxa de acerto da zona (%)
    let streak = 0; for (let i = d.length - 1; i >= 0 && !S.win(d[i]); i--) streak++;                                   // dígitos perdedores seguidos que acabaram de sair
    const e = { side: k, z100, z20, streak, score: z100 + z20 + Math.min(streak, 3), ready: z100 >= R.w100 && z20 >= R.w20 && streak >= R.minLoss };
    const c = x => Math.max(0, Math.min(1, x)); e.pg = Math.round((c(z100 / R.w100) + c(z20 / R.w20) + c(streak / R.minLoss)) / 3 * 100);
    if (!best || (e.ready && !best.ready) || (e.ready === best.ready && e.score > best.score)) best = e;
  });
  return best;
}
function rnTick(sym, digit) {
  if (!rn.cfg.syms[sym]) return;
  if (rn.vp.length) {                                   // resolve entradas virtuais no tick seguinte daquela volatilidade
    const rest = [];
    rn.vp.forEach(v => {
      if (v.sym !== sym) { rest.push(v); return; }
      if (rn.vReal) return;
      const w = RN_SD[v.side].win(digit); rn.st[w ? 'vw' : 'vl']++;
      if (w) rn.vc = 0;
      else { rn.vc++; if (rn.vc >= rn.cfg.vN) { rn.vReal = true; rnEv('info', 'Loss virtual ' + rn.vc + '/' + rn.cfg.vN + ' · próxima entrada REAL liberada'); } }
    });
    rn.vp = rest;
  }
  const a = rn.d[sym] || (rn.d[sym] = []); a.push(digit); if (a.length > 120) a.shift(); rn.ts[sym] = Date.now();
  if (rn.auto) rnScan();
}
function rnScan() {
  if (!rn.auto || rn.halt || rn.pending || sgPending || mx.pending || pt.pending || ai.pending || !authorized || !ws || ws.readyState !== 1) return;
  const now = Date.now(), real = rnReal();
  if (real && now - rn.lastOp < (rn.stage > 0 ? 1500 : 3000)) return;
  if (!real && rn.vp.length) return;                    // uma simulação por vez
  const en = SYMBOLS.filter(s => rn.cfg.syms[s.symbol]);
  if (rn.stage > 0 && en.length && en.every(s => rn.lossSyms.includes(s.symbol))) rn.lossSyms = [];   // todas já perderam: libera
  let best = null;
  en.forEach(s => {
    const y = s.symbol; if ((rn.bad[y] || 0) > now || now - (rn.ts[y] || 0) > 4000) return;
    if (rn.stage > 0 && rn.lossSyms.includes(y)) return;                       // gale nunca na volatilidade que perdeu
    const e = rnEval(y); if (e && e.ready && (!best || e.score > best.e.score)) best = { s, e };
  });
  if (!best) return;
  if (!real) { rn.vp.push({ sym: best.s.symbol, side: best.e.side }); return; }
  rnEnter(best.s, best.e);
}
function rnEnter(S, e) {
  const st = rn.stage, sd = RN_SD[e.side], rate = rnRate(sd.type);
  const stake = st === 0 ? sgR(Math.max(.35, rn.cfg.stake)) : engGale(rn.cum, rn.target, rate);
  if (stake > balance) return rnHalt('Saldo insuficiente ($' + stake.toFixed(2) + ')');
  if (rn.cfg.sl > 0 && rn.pl - stake < -rn.cfg.sl) return rnHalt(st === 0 ? 'Stop Loss: sem margem para nova entrada' : 'Stop Loss: o próximo gale passaria do limite');
  if (st === 0) { rn.target = sgR(stake * (rate - 1)); rn.cum = 0; rn.seq++; }
  rn.pending = true; owner = 'rn'; rn.lastOp = Date.now();
  rn.cur = { sym: S.symbol, name: S.name, stake, stage: st, side: e.side, lbl: sd.lbl, seq: rn.seq, bought: false };
  rnEv(st === 0 ? 'signal' : 'gale', (st === 0 ? 'ENTRADA' : 'GALE ' + st) + ' · ' + S.name + ' · ' + sd.lbl, { name: S.name, lbl: sd.lbl, stake, stage: st });
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: sd.type, currency, duration: 1, duration_unit: 't', underlying_symbol: S.symbol, barrier: sd.bar, passthrough: { rn: 1 } };
  try { ws.send(JSON.stringify(req)); } catch (x) { rnFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(rn.to); rn.to = setTimeout(() => { if (rn.pending) rnFail('Sem resposta da Deriv', false); }, 25000);
}
/* trava anti-deadlock: sempre libera pending/owner/timeout e põe o ativo em cooldown de 15 s */
function rnFail(msg, hard) {
  clearTimeout(rn.to); const c = rn.cur, bought = !!(c && c.bought);
  rn.pending = false; owner = null; rn.cur = null; rn.lastOp = Date.now(); rn.fails++;
  if (c) { rn.bad[c.sym] = Date.now() + 15000; if (c.stage === 0 && !bought) rn.seq--; }
  if (hard || bought || rn.fails >= 4) rnHalt(msg + (hard || bought ? ' · confira a operação e o saldo na Deriv' : ' · 4 falhas seguidas'));
  else rnEv('info', msg + ' · tentando outra volatilidade');
}
function rnProposal(m) {
  const c = rn.cur; if (!c) return false;
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price);
  if (pr > 0 && ask > 0) { const r = pr / ask; if (r > 1.2 && r < 2.2) rn.rates[RN_SD[c.side].type] = r; }   // aprende o retorno real
  return true;
}
function rnBought() { const c = rn.cur; if (!rn.pending || !c) return; c.bought = true; rn.fails = 0; clearTimeout(rn.to); rn.to = setTimeout(() => { if (rn.pending) rnFail('Sem resultado do contrato', true); }, 90000); }
function rnOnResult(won, profit, cc) {
  clearTimeout(rn.to); const cur = rn.cur || {}; rn.pending = false; owner = null; rn.lastOp = Date.now(); rn.fails = 0; profit = Number(profit) || 0;
  const paid = (cc && Number(cc.buy_price) > 0) ? Number(cc.buy_price) : (cur.stake || 0);
  rn.pl = sgR(rn.pl + profit); rn.st[won ? 'w' : 'l']++;
  rn.log.unshift({ n: cur.seq, t: nowT(), name: (cur.name || '') + ' · ' + (cur.lbl || ''), k: cur.stage, stake: paid, p: profit }); rn.log = rn.log.slice(0, 60);
  if (won) {
    rn.st.sw++; rnEv('win', 'GANHOU', { amt: profit, name: cur.name, lbl: cur.lbl, stage: cur.stage });
    rn.stage = 0; rn.cum = 0; rn.lossSyms = []; rn.vc = 0; rn.vReal = false;               // ciclo fechado com WIN: volta ao modo virtual
  } else {
    rn.cum = sgR(rn.cum + paid); if (cur.sym && !rn.lossSyms.includes(cur.sym)) rn.lossSyms.push(cur.sym);
    if (cur.stage >= rn.cfg.gales) { rn.st.sl++; rnEv('loss', 'PERDEU a sequência', { amt: -paid, final: true }); rn.stage = 0; rn.cum = 0; rn.lossSyms = []; }
    else { rn.stage++; rnEv('loss', 'PERDEU em ' + cur.name + ' · gale ' + rn.stage + ' em OUTRA volatilidade', { amt: -paid }); }
  }
  rn.cur = null;
  if (rn.cfg.tp > 0 && rn.pl >= rn.cfg.tp) rnHalt('Stop Win atingido');
  else if (rn.cfg.sl > 0 && rn.pl <= -rn.cfg.sl) rnHalt('Stop Loss atingido');
  sgSave();
}
function rnFocus() {
  let best = null;
  SYMBOLS.forEach(s => { if (!rn.cfg.syms[s.symbol]) return; const e = rnEval(s.symbol); if (e && (!best || (e.ready && !best.e.ready) || (e.ready === best.e.ready && e.score > best.e.score))) best = { s, e }; });
  if (!best) return null;
  const d = (rn.d[best.s.symbol] || []).slice(-100), freq = new Array(10).fill(0); d.forEach(x => freq[x]++);
  return { name: best.s.name, side: best.e.side, lbl: RN_SD[best.e.side].lbl, zone: RN_SD[best.e.side].zone, freq, n: d.length, ready: best.e.ready };
}
function rnView() {
  const c = rn.cfg, now = Date.now();
  return {
    cfg: c, auto: rn.auto, pending: rn.pending, busy: !rn.pending && (sgPending || mx.pending || pt.pending || ai.pending), stage: rn.stage, cum: rn.cum, pl: rn.pl, st: rn.st, log: rn.log.slice(0, 40), ev: rn.ev.slice(-6), halt: rn.halt,
    cur: rn.cur ? { name: rn.cur.name, lbl: rn.cur.lbl, stake: rn.cur.stake, stage: rn.cur.stage } : null, vc: rn.vc, vReal: rnReal(), vp: rn.vp.length,
    scan: SYMBOLS.map(s => {
      const y = s.symbol, en = !!c.syms[y], e = en ? rnEval(y) : null;
      return { symbol: y, name: s.name, en, n: (rn.d[y] || []).length, blocked: rn.stage > 0 && rn.lossSyms.includes(y), cool: (rn.bad[y] || 0) > now,
        e: e ? { lbl: RN_SD[e.side].lbl, z100: Number(e.z100.toFixed(2)), z20: Number(e.z20.toFixed(2)), streak: e.streak, pg: e.pg, ready: e.ready } : null };
    }),
    focus: rnFocus(), plan: rnPlan(c.stake, c.gales), nextStake: rn.stage > 0 ? engGale(rn.cum, rn.target, rnRate('DIGITOVER')) : c.stake,
    rate: rnRate('DIGITOVER'), bal: balance, rigs: Object.keys(RN_RIG).map(k => ({ k, name: RN_RIG[k].name })),
  };
}
function rnAction(b) {
  const c = rn.cfg;
  switch (b.m) {
    case 'auto':
      if (rn.auto) { rn.auto = false; rn.vp = []; rnEv('info', 'Rainha dos Dígitos parada'); break; }
      if (!authorized) { rnEv('info', 'Sem conexão com a Deriv'); break; }
      if (anyPending()) { rnEv('info', 'Aguarde a operação atual terminar'); break; }
      stopOthers('rn');
      rn.halt = ''; rn.stage = 0; rn.cum = 0; rn.lossSyms = []; rn.bad = {}; rn.fails = 0; rn.vc = 0; rn.vReal = false; rn.vp = []; rn.auto = true; rn.lastOp = 0;
      rnEv('info', 'Rainha dos Dígitos ligada · escaneando as volatilidades'); sgSub(); rnScan(); break;
    case 'stake': { const v = engNum(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'vN': { const v = Math.round(engNum(b.v)); if (isFinite(v)) { c.vN = Math.min(8, Math.max(0, v)); if (rn.stage === 0) { rn.vc = 0; rn.vReal = false; } } break; }
    case 'gales': c.gales = 0; break;
    case 'minChance': { const v = engNum(b.v); if (Number.isFinite(v)) c.minChance = Math.min(.90, Math.max(.55, v)); break; }
    case 'rig': if (RN_RIG[b.v]) c.rig = b.v; break;
    case 'tp': { const v = engNum(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = engNum(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(1, sgR(v))); break; }
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.s)) { c.syms[b.s] = !c.syms[b.s]; sgSub(); } break;
    case 'all': { const all = SYMBOLS.every(s => c.syms[s.symbol]); SYMBOLS.forEach(s => c.syms[s.symbol] = !all); sgSub(); break; }
    case 'new':
      if (rn.pending) { rnEv('info', 'Aguarde a operação atual terminar'); break; }
      rn.pl = 0; rn.st = { w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0 }; rn.log = []; rn.seq = 0; rn.stage = 0; rn.cum = 0; rn.lossSyms = []; rn.vc = 0; rn.vReal = false; rn.vp = []; rn.halt = '';
      rnEv('info', 'Nova sessão'); break;
  }
  sgSave();
}

/* =====================  PREFERIDO DOS TRADERS  ===================== */
function ixEma(a, n) {                       // série EMA (semente = SMA dos n primeiros)
  const k = 2 / (n + 1), o = new Array(a.length).fill(NaN); if (a.length < n) return o;
  let e = 0; for (let i = 0; i < n; i++) e += a[i]; e /= n; o[n - 1] = e;
  for (let i = n; i < a.length; i++) { e = a[i] * k + e * (1 - k); o[i] = e; } return o;
}
function ixRsi(a, n = 14) {                  // RSI de Wilder (último valor)
  if (a.length < n + 1) return NaN; let g = 0, l = 0;
  for (let i = 1; i <= n; i++) { const d = a[i] - a[i - 1]; if (d > 0) g += d; else l -= d; }
  g /= n; l /= n;
  for (let i = n + 1; i < a.length; i++) { const d = a[i] - a[i - 1]; g = (g * (n - 1) + Math.max(d, 0)) / n; l = (l * (n - 1) + Math.max(-d, 0)) / n; }
  return l === 0 ? 100 : 100 - 100 / (1 + g / l);
}
const ixDm = (p, n) => { const a = p.slice(-(n + 1)); let s = 0; for (let i = 1; i < a.length; i++) s += Math.abs(a[i] - a[i - 1]); return a.length > 1 ? s / (a.length - 1) : 0; };
/* =====================  CAÇADOR DE PROBABILIDADE  ===================== */
const PT_RATE0 = { DIGITOVER: 1.23, DIGITUNDER: 1.23, DIGITEVEN: 1.95, DIGITODD: 1.95 };
const PT_LBL = { DIGITOVER: 'Over 1', DIGITUNDER: 'Under 8', DIGITEVEN: 'Even', DIGITODD: 'Odd' };
const pt = Object.assign(engMk('pt', { stake: .35, gales: 2, eoVirt: 4, tp: 2, sl: 5, syms: {} }, SYMBOLS.map(s => s.symbol)), { lossRow: 0, d: {}, rates: {} });
if (!pt.cfg.v3) {   // migra state.json da versão Preferido dos Traders
  Object.assign(pt.cfg, { stake: .35, gales: 2, eoVirt: 4, tp: 2, sl: 5, v3: true }); delete pt.cfg.mult;
  SYMBOLS.forEach(s => pt.cfg.syms[s.symbol] = true);
  pt.pl = 0; pt.log = []; pt.seq = 0; pt.st = { w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0 };
}
if (pt.cfg.vloss === undefined) { pt.cfg.vloss = true; pt.cfg.vneed = 1; }
pt.vt = null; pt.vl = 0; pt.armed = false;
const ptEv = (t, x, e) => engEv(pt, 'cacador', t, x, e), ptHalt = r => engHalt(pt, 'cacador', r);
const ptRate = t => pt.rates[t] || PT_RATE0[t] || 1.23;
const breakEvenStake = (cum, rate) => Math.max(0.35, Math.ceil((cum / (rate - 1)) * 100 - 1e-9) / 100);
function ptReset() { pt.auto = false; pt.pending = false; owner = owner === 'pt' ? null : owner; clearTimeout(pt.to); pt.cur = null; pt.stage = 0; pt.cum = 0; pt.lossSyms = []; pt.lossRow = 0; pt.vt = null; pt.vl = 0; pt.armed = false; pt.d = {}; pt.ts = {}; pt.bad = {}; pt.fails = 0; pt.halt = ''; pt.pl = 0; }
function ptEval(sym) {
  const d = pt.d[sym] || []; if (d.length < 12) return null;
  const c = pt.cfg, n = d.length; let run = 0;
  const par = d[n - 1] % 2;
  for (let i = n - 1; i >= 0 && d[i] % 2 === par; i--) run++;
  const eo = { run: Math.min(run, c.eoVirt), raw: run, ready: run >= c.eoVirt, type: par === 0 ? 'DIGITODD' : 'DIGITEVEN', par: par === 0 ? 'Par' : 'Ímpar' };
  return { eo, ready: eo.ready };
}
/* Loss virtual: simula a entrada Even/Odd no próximo tick; só entra real depois de N perdas virtuais */
function ptVirtStart(S, sig) {
  pt.vt = { sym: S.symbol, name: S.name, type: sig.type, lbl: PT_LBL[sig.type], t: Date.now() };
  ptEv('info', 'VIRTUAL · ' + S.name + ' · ' + PT_LBL[sig.type] + ' · simulando (sem dinheiro)');
}
function ptVirtResolve(dg) {
  const v = pt.vt; pt.vt = null;
  const won = v.type === 'DIGITEVEN' ? dg % 2 === 0 : dg % 2 === 1;
  if (won) { pt.st.vw++; pt.vl = 0; ptEv('info', 'Virtual ganhou em ' + v.name + ' (dígito ' + dg + ') · não entra · aguardando novo sinal'); }
  else {
    pt.st.vl++; pt.vl++;
    if (pt.vl >= pt.cfg.vneed) { pt.armed = true; ptEv('info', 'LOSS VIRTUAL em ' + v.name + ' (dígito ' + dg + ') · próximo sinal entra REAL'); }
    else ptEv('info', 'Loss virtual ' + pt.vl + '/' + pt.cfg.vneed + ' em ' + v.name + ' · simulando de novo');
  }
}
function ptTick(sym, dg) {
  if (!pt.cfg.syms[sym]) return;
  if (pt.vt && pt.vt.sym === sym && pt.auto) ptVirtResolve(dg);
  const a = pt.d[sym] || (pt.d[sym] = []); a.push(dg); if (a.length > 120) a.shift(); pt.ts[sym] = Date.now();
  if (pt.auto) ptScan();
}
function ptScan() {
  if (!pt.auto || pt.halt || pt.pending || rn.pending || mx.pending || ai.pending || sgPending || !authorized || !ws || ws.readyState !== 1) return;
  const now = Date.now(); if (now - pt.lastOp < 2000) return;
  const c = pt.cfg, st = pt.stage; let best = null;
  if (pt.vt && now - pt.vt.t > 15000) pt.vt = null;
  SYMBOLS.forEach(s => {
    const y = s.symbol; if (!c.syms[y] || (pt.bad[y] || 0) > now || now - (pt.ts[y] || 0) > 5000) return;
    const e = ptEval(y); if (!e || !e.ready) return;
    const other = !pt.lossSyms.includes(y);
    [e.eo].forEach(g => {
      if (!g.ready) return;
      const isEo = g === e.eo;
      if (st > 0) { const need = breakEvenStake(pt.cum, ptRate(g.type)); if (need > balance || (c.sl > 0 && pt.pl - need < -c.sl)) return; }   // gale caro demais p/ este tipo: espera outro sinal
      const score = (isEo ? 0 : 2) + (st > 0 && !other ? 1 : 0), str = isEo ? g.raw : g.n;                                                      // prioridade: Even/Odd (~95%) e, no gale, OUTRA volatilidade
      if (!best || score < best.score || (score === best.score && str > best.str)) best = { s, score, str, sig: { type: g.type, bar: isEo ? null : g.bar } };
    });
  });
  if (!best) return;
  if (st === 0 && c.vloss && !pt.armed) { if (!pt.vt) ptVirtStart(best.s, best.sig); return; }   // só entra real depois do loss virtual
  if (st === 0) { pt.armed = false; pt.vl = 0; }
  ptEnter(best.s, best.sig);
}
function ptEnter(S, sig) {
  const c = pt.cfg, st = pt.stage;
  const stake = st === 0 ? sgR(Math.max(.35, c.stake)) : breakEvenStake(pt.cum, ptRate(sig.type));
  if (stake > balance) return ptHalt('Saldo insuficiente ($' + stake.toFixed(2) + ')');
  if (c.sl > 0 && pt.pl - stake < -c.sl) return ptHalt('Stop Loss: a próxima entrada passaria do limite');
  const lbl = PT_LBL[sig.type];
  pt.pending = true; owner = 'pt'; pt.lastOp = Date.now(); if (!st) pt.seq++;
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: sig.type, currency, duration: 1, duration_unit: 't', underlying_symbol: S.symbol, passthrough: { pt: 1 } };
  if (sig.bar) req.barrier = sig.bar;
  log('[cacador] enviando proposta:', JSON.stringify(req));
  pt.cur = { sym: S.symbol, name: S.name, stake, stage: st, lbl, type: sig.type, seq: pt.seq, bought: false, req, re: false };
  try { ws.send(JSON.stringify(req)); } catch (x) { ptFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(pt.to); pt.to = setTimeout(() => { if (pt.pending) ptFail('Sem resposta da Deriv', false); }, 6000);
}
/* libera sem operar (erro da API): mantém o stage atual e põe o ativo em cooldown */
function ptRelease(cd) {
  clearTimeout(pt.to); const c = pt.cur; pt.pending = false; owner = null; pt.cur = null; pt.lastOp = Date.now();
  if (c) { pt.bad[c.sym] = Date.now() + cd; if (!c.stage && !c.bought) pt.seq--; }
}
function ptFail(msg, hard) {
  const bought = !!(pt.cur && pt.cur.bought); ptRelease(10000); pt.fails++;
  if (hard || bought || pt.fails >= 4) ptHalt(msg + (hard || bought ? ' · confira a operação e o saldo na Deriv' : ' · 4 falhas seguidas'));
  else ptEv('info', msg + ' · buscando outro sinal');
}
/* proposta recebida: true = pode comprar */
function ptProposal(m) {
  const cur = pt.cur; if (!cur) return false;
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price), r = ask > 0 ? Math.round(pr / ask * 1000) / 1000 : 0;
  log('[cacador] proposta:', cur.sym, cur.lbl, 'rate:', r, 'ask:', ask, 'payout:', pr);
  if (!(r > 1)) { ptEv('info', 'Payout inválido em ' + cur.name + ' · ignorando'); ptRelease(10000); return false; }
  pt.rates[cur.type] = r;                                                      // aprende o retorno real do tipo de contrato
  if (cur.stage > 0 && !cur.re) {                                              // gale Break-Even: recupera só o acumulado perdido
    const need = breakEvenStake(pt.cum, r);
    if (Math.abs(need - cur.stake) >= .02) {
      cur.re = true; cur.stake = need;
      if (need > balance) { ptRelease(10000); ptHalt('Saldo insuficiente ($' + need.toFixed(2) + ')'); return false; }
      if (pt.cfg.sl > 0 && pt.pl - need < -pt.cfg.sl) { ptRelease(10000); ptHalt('Stop Loss: o gale passaria do limite'); return false; }
      try { ws.send(JSON.stringify(Object.assign({}, cur.req, { amount: need }))); } catch (x) { ptFail('Falha ao enviar a ordem', false); return false; }
      clearTimeout(pt.to); pt.to = setTimeout(() => { if (pt.pending) ptFail('Sem resposta da Deriv', false); }, 6000);
      return false;
    }
  }
  cur.net = Math.round((r - 1) * 100);
  ptEv(cur.stage ? 'gale' : 'signal', (cur.stage ? 'GALE' : 'ENTRADA') + ' · ' + cur.name + ' · ' + cur.lbl, { name: cur.name, lbl: cur.lbl + ' · +' + cur.net + '%', stake: cur.stake, stage: cur.stage });
  return true;
}
function ptBought() { const c = pt.cur; if (!pt.pending || !c) return; c.bought = true; pt.fails = 0; clearTimeout(pt.to); pt.to = setTimeout(() => { if (pt.pending) ptFail('Sem resultado do contrato', true); }, 90000); }
function ptOnResult(won, profit, cc) {
  clearTimeout(pt.to); const cur = pt.cur || {}; pt.pending = false; owner = null; pt.lastOp = Date.now(); pt.fails = 0; pt.vl = 0; pt.armed = false; profit = Number(profit) || 0;
  const paid = (cc && Number(cc.buy_price) > 0) ? Number(cc.buy_price) : (cur.stake || 0);
  pt.pl = sgR(pt.pl + profit); pt.st[won ? 'w' : 'l']++;
  pt.log.unshift({ n: cur.seq, t: nowT(), name: (cur.name || '') + ' · ' + (cur.lbl || ''), k: cur.stage, stake: paid, p: profit }); pt.log = pt.log.slice(0, 60);
  if (cur.sym) pt.bad[cur.sym] = Date.now() + 10000;
  if (won) { pt.st.sw++; pt.lossRow = 0; pt.stage = 0; pt.cum = 0; pt.lossSyms = []; ptEv('win', 'GANHOU', { amt: profit, name: cur.name, lbl: cur.lbl, stage: cur.stage }); }
  else {
    pt.cum = sgR(pt.cum + paid); if (cur.sym && !pt.lossSyms.includes(cur.sym)) pt.lossSyms.push(cur.sym);
    if (cur.stage < pt.cfg.gales) { pt.stage = cur.stage + 1; ptEv('loss', 'PERDEU em ' + cur.name + ' · gale ' + pt.stage + ' no próximo sinal', { amt: -paid }); }
    else { pt.st.sl++; pt.lossRow++; pt.stage = 0; pt.cum = 0; pt.lossSyms = []; ptEv('loss', 'PERDEU a sequência', { amt: -paid, final: true }); }
  }
  pt.cur = null;
  if (pt.cfg.tp > 0 && pt.pl >= pt.cfg.tp) ptHalt('Stop Win atingido');
  else if (pt.cfg.sl > 0 && pt.pl <= -pt.cfg.sl) ptHalt('Stop Loss atingido');
  else if (pt.lossRow >= 3) ptHalt('Pausa de segurança: 3 sequências perdidas seguidas');
  sgSave();
}
function ptFocus() {
  const c = pt.cfg; let best = null;
  SYMBOLS.forEach(s => {
    if (!c.syms[s.symbol]) return; const e = ptEval(s.symbol); if (!e) return;
    const sc = (e.ready ? 100 : 0) + (e.eo.run / c.eoVirt) * 10;
    if (!best || sc > best.sc) best = { s, e, sc };
  });
  if (!best) return null;
  const d = pt.d[best.s.symbol].slice(-100), n = d.length, ev = d.filter(v => v % 2 === 0).length, ext = d.filter(v => v <= 1 || v >= 8).length;
  const evP = Math.round(ev / n * 100), exP = Math.round(ext / n * 100);
  return { name: best.s.name, n, last: d.slice(-12), run: Math.min(12, best.e.eo.raw), even: evP, odd: 100 - evP, ext: exP, safe: 100 - exP, ready: best.e.ready };
}
function ptPlan() {
  const c = pt.cfg, rE = ptRate('DIGITEVEN');
  const seq = r => { let cum = c.stake; const gs = []; for (let i = 0; i < c.gales; i++) { const s = breakEvenStake(cum, r); gs.push(s); cum = sgR(cum + s); } return { gs, total: sgR(cum) }; };
  return { rE, eo: seq(rE) };
}
function ptView() {
  const c = pt.cfg, P = ptPlan();
  return {
    cfg: c, auto: pt.auto, pending: pt.pending, busy: !pt.pending && (sgPending || mx.pending || rn.pending || ai.pending), stage: pt.stage, cum: pt.cum, pl: pt.pl, st: pt.st, lossRow: pt.lossRow, log: pt.log.slice(0, 40), ev: pt.ev.slice(-6), halt: pt.halt,
    cur: pt.cur ? { name: pt.cur.name, lbl: pt.cur.lbl, stake: pt.cur.stake, stage: pt.cur.stage } : null,
    scan: SYMBOLS.map(s => {
      const y = s.symbol, en = !!c.syms[y], e = en ? ptEval(y) : null;
      return { symbol: y, name: s.name, en, nd: (pt.d[y] || []).length, blocked: pt.stage > 0 && pt.lossSyms.includes(y), cool: (pt.bad[y] || 0) > Date.now(), e };
    }),
    virt: { on: !!c.vloss, need: c.vneed, vl: pt.vl, armed: pt.armed, vt: pt.vt ? { name: pt.vt.name, lbl: pt.vt.lbl } : null },
    focus: ptFocus(), plan: P, rate: P.rE, nextStake: pt.stage > 0 ? breakEvenStake(pt.cum, P.rE) : c.stake, bal: balance,
  };
}
function ptAction(b) {
  const c = pt.cfg;
  switch (b.m) {
    case 'auto':
      if (pt.auto) { pt.auto = false; ptEv('info', 'Caçador de Probabilidade parado'); break; }
      if (!authorized) { ptEv('info', 'Sem conexão com a Deriv'); break; }
      if (anyPending()) { ptEv('info', 'Aguarde a operação atual terminar'); break; }
      stopOthers('pt');
      pt.halt = ''; pt.stage = 0; pt.cum = 0; pt.lossSyms = []; pt.lossRow = 0; pt.bad = {}; pt.fails = 0; pt.vt = null; pt.vl = 0; pt.armed = false; pt.auto = true; pt.lastOp = 0;
      ptEv('info', 'Caçador de Probabilidade ligado · escaneando as volatilidades'); sgSub(); ptScan(); break;
    case 'stake': { const v = engNum(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'gales': { const v = Math.round(engNum(b.v)); if (v >= 0 && v <= 4) c.gales = v; break; }
    case 'virt': { const v = Math.round(engNum(b.v)); if (v >= 3 && v <= 6) c.eoVirt = v; break; }
    case 'vneed': { const v = Math.round(engNum(b.v)); if (v >= 1 && v <= 3) { c.vneed = v; c.vloss = true; pt.vl = 0; pt.armed = false; pt.vt = null; } break; }
    case 'voff': c.vloss = false; pt.vl = 0; pt.armed = false; pt.vt = null; break;
    case 'tp': { const v = engNum(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = engNum(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(1, sgR(v))); break; }
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.s)) { c.syms[b.s] = !c.syms[b.s]; sgSub(); } break;
    case 'all': { const all = SYMBOLS.every(s => c.syms[s.symbol]); SYMBOLS.forEach(s => c.syms[s.symbol] = !all); sgSub(); break; }
    case 'new':
      if (pt.pending) { ptEv('info', 'Aguarde a operação atual terminar'); break; }
      pt.pl = 0; pt.st = { w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0 }; pt.log = []; pt.seq = 0; pt.stage = 0; pt.cum = 0; pt.lossSyms = []; pt.lossRow = 0; pt.halt = ''; pt.vt = null; pt.vl = 0; pt.armed = false;
      ptEv('info', 'Nova sessão'); break;
  }
  sgSave();
}

/* =====================  IA OPERADORA 4.3 · aprendizado contínuo com validação  =====================
   Roda inteira no servidor, sem API externa. Uma rede neural (MLP 214→64→2×10, ~15 mil pesos) aprende a cada tick de TODAS as volatilidades marcadas
   (treino online após cada novo tick; histórico apenas como contexto) e prevê a distribuição do próximo dígito (1 tick) e do dígito 2 ticks à frente. Dessas duas
   distribuições saem as chances de TODOS os contratos de dígitos: Over/Under (qualquer barreira), Par/Ímpar e Matches/Differs.
   A cada ciclo ela escolhe sozinha o contrato, a duração e a volatilidade de maior vantagem (chance × retorno real − 1).
   Operação sem gale por padrão: stake fixa pequena, payout REAL conferido antes da compra e stops de sessão. A confiança no modelo é medida em tempo real (ganho de log-loss sobre o acaso, antes de treinar em
   cada amostra) e, fora do modo Livre, as previsões são encolhidas para o acaso quando a rede ainda não provou que bate o acaso.
   Sem permissão por entrada: quem limita são o Stop Win/Loss, o saldo e a checagem do ciclo completo antes de começar. */
const AI_BRAIN = path.join(DATA_DIR, 'ai-brain.json');
const NI = 214, NH = 80, NO = 20, LN10 = Math.LN10;
const brain = { W1: new Float64Array(NH * NI), b1: new Float64Array(NH), W2: new Float64Array(NO * NH), b2: new Float64Array(NO), n: [0, 0], g: [0, 0], dirty: false, lr: .01, wd: 1e-4 };
function brainInit() {
  const s1 = 1.7 * Math.sqrt(1 / NI), s2 = .3 * Math.sqrt(1 / NH);
  for (let i = 0; i < brain.W1.length; i++) brain.W1[i] = (Math.random() * 2 - 1) * s1;
  for (let i = 0; i < brain.W2.length; i++) brain.W2[i] = (Math.random() * 2 - 1) * s2;
  brain.b1.fill(0); brain.b2.fill(0); brain.n = [0, 0]; brain.g = [0, 0]; brain.dirty = true;
}
function brainLoad() {
  try {
    const j = JSON.parse(fs.readFileSync(AI_BRAIN, 'utf8'));
    if (j && j.v === 2 && j.W1.length === NH * NI && j.W2.length === NO * NH && j.b1.length === NH && j.b2.length === NO) {
      brain.W1.set(j.W1); brain.b1.set(j.b1); brain.W2.set(j.W2); brain.b2.set(j.b2); brain.n = [Number(j.n[0]) || 0, Number(j.n[1]) || 0]; brain.g = [Number(j.g[0]) || 0, Number(j.g[1]) || 0]; return;
    }
  } catch (e) { /* sem cérebro salvo */ }
  brainInit();
}
function brainSave() {
  if (!brain.dirty) return; brain.dirty = false;
  const r = a => Array.from(a, v => Math.round(v * 1e6) / 1e6);
  try { fs.mkdirSync(DATA_DIR, { recursive: true }); fs.writeFileSync(AI_BRAIN, JSON.stringify({ v: 2, W1: r(brain.W1), b1: r(brain.b1), W2: r(brain.W2), b2: r(brain.b2), n: brain.n, g: brain.g })); } catch (e) { log('[ia] não consegui salvar o cérebro:', e.message); }
}
brainLoad(); setInterval(() => { brainSave(); if (typeof ai !== 'undefined') sgSave(); }, 60000).unref(); process.on('SIGTERM', () => { brainSave(); process.exit(0); });

/* contratos candidatos: cada um é um conjunto de dígitos vencedores */
const AI_C = (() => {
  const L = [], add = (fam, type, b, lbl, f) => { const w = []; for (let x = 0; x < 10; x++) w.push(!!f(x)); L.push({ fam, type, b, lbl, w, prior: w.filter(Boolean).length / 10, key: type + (b === undefined ? '' : b) }); };
  for (let b = 0; b <= 8; b++) add('ou', 'DIGITOVER', b, 'Over ' + b, x => x > b);
  for (let b = 1; b <= 9; b++) add('ou', 'DIGITUNDER', b, 'Under ' + b, x => x < b);
  add('eo', 'DIGITEVEN', undefined, 'Par', x => x % 2 === 0); add('eo', 'DIGITODD', undefined, 'Ímpar', x => x % 2 === 1);
  for (let b = 0; b <= 9; b++) add('md', 'DIGITMATCH', b, 'Matches ' + b, x => x === b);
  for (let b = 0; b <= 9; b++) add('md', 'DIGITDIFF', b, 'Differs ' + b, x => x !== b);
  return L;
})();
const AI_MODES = { rig: { name: 'Seletiva', min: .02 }, nor: { name: 'Equilibrada', min: .005 }, free: { name: 'Flexível positiva', min: .002 } };
const AI_FAMN = { ou: 'Over/Under', eo: 'Par/Ímpar', md: 'Matches/Differs' };
const ai = Object.assign(engMk('ai', { stake: .35, gales: 0, mode: 'nor', minProfit: 0, minChance: .70, explore: true, galeMode: 'be', fam: { ou: true, eo: true, md: true }, dur: { t1: true, t2: true }, cool: 4, tp: 3, sl: 5, syms: {} }, SYMBOLS.map(s => s.symbol)),
  { d: {}, rates: {}, avoid: {}, eval: Object.assign({}, (saved.ai && saved.ai.eval) || {}), thinking: false, lastScan: 0, lastWait: 0, diary: [], hist: [], stage: 0, cum: 0, target: 0, lossSyms: [], skips: 0 });
// Migração IA 4.1: cérebro novo, validação reiniciada e limites DEMO conservadores.
if (!ai.cfg.v4) {
  ai.eval = {}; // a rede 80-neurônios é nova: não reutiliza validação do cérebro antigo
  ai.cfg.mode = 'nor'; ai.cfg.gales = 0; ai.cfg.minProfit = 0; ai.cfg.minChance = .55; ai.cfg.explore = true; ai.cfg.galeMode = 'be'; ai.cfg.sl = 5; ai.cfg.cool = 4;
  SYMBOLS.forEach(s => { ai.cfg.syms[s.symbol] = true; });
  ai.cfg.v2 = true; ai.cfg.v4 = true;
}
if (!AI_MODES[ai.cfg.mode]) ai.cfg.mode = 'nor';
ai.cfg.minChance = .55; // compatibilidade: corte fixo removido; decisão usa EV relativo ao payout
ai.cfg.gales = 0; ai.cfg.galeMode = 'be';
if (ai.cfg.galeMode !== 'be') ai.cfg.galeMode = 'full';
ai.cfg.gales = 0;
ai.cfg.fam = Object.assign({ ou: true, eo: true, md: true }, ai.cfg.fam); ai.cfg.dur = Object.assign({ t1: true, t2: true }, ai.cfg.dur);
ai.st.ew = Number(ai.st.ew) || 0; ai.st.lossRun = Math.max(0, Number(ai.st.lossRun) || 0); if (!ai.st.cs || typeof ai.st.cs !== 'object') ai.st.cs = {};
const aiEv = (t, x, e) => engEv(ai, 'ia', t, x, e), aiHalt = r => engHalt(ai, 'ia', r);
const aiRate = k => ai.rates[k.key] || Math.round(0.965 / k.prior * 100) / 100;               // retorno aprendido da Deriv (ou estimado)
const aiGale = (cum, target, r) => Math.max(.35, Math.ceil(((cum + (ai.cfg.galeMode === 'be' ? 0 : target)) / (r - 1)) * 100 - 1e-9) / 100);   // 'be' = só recupera a perda, sem lucro
const aiSkill = () => brain.g[0] / LN10 * 100;                                                             // ganho da rede sobre o acaso, em %
const aiSi = sym => Math.max(0, SYMBOLS.findIndex(s => s.symbol === sym));
function aiDiary(k, x, sym) { ai.diary.unshift({ t: nowT(), k, x: String(x).slice(0, 220), s: sym || '' }); ai.diary = ai.diary.slice(0, 14); }
function aiReset() { ai.auto = false; ai.pending = false; owner = owner === 'ai' ? null : owner; clearTimeout(ai.to); ai.cur = null; ai.thinking = false; ai.d = {}; ai.ts = {}; ai.bad = {}; ai.fails = 0; ai.halt = ''; ai.pl = 0; ai.hist = []; ai.diary = []; ai.stage = 0; ai.cum = 0; ai.target = 0; ai.lossSyms = []; }

/* ---- rede neural ---- */
function aiFeat(d, end, si) {                       // usa só d[0..end-1]: 16 últimos dígitos + frequências (100/50/20/10) + sequências + volatilidade
  const x = new Float64Array(NI);
  for (let k = 1; k <= 16; k++) { const v = d[end - k]; if (v !== undefined) x[(k - 1) * 10 + v] = 1; }
  const f = (o, n) => { const a = d.slice(Math.max(0, end - n), end); for (let i = 0; i < 10; i++) x[o + i] = -.1; a.forEach(v => x[o + v] += 1 / a.length); };
  f(160, 100); f(170, 50); f(180, 20); f(190, 10);
  const l = d[end - 1]; let rp = 0, rs = 0, rd = 0;
  for (let i = end - 1; i >= 0 && d[i] % 2 === l % 2; i--) rp++;
  for (let i = end - 1; i >= 0 && (d[i] >= 5) === (l >= 5); i--) rs++;
  for (let i = end - 1; i >= 0 && d[i] === l; i--) rd++;
  x[200] = l % 2 ? 1 : -1; x[201] = Math.min(rp, 8) / 8; x[202] = (l >= 5 ? 1 : -1) * Math.min(rs, 8) / 8; x[203] = Math.min(rd, 5) / 5;
  x[204 + si] = 1; return x;
}
function brainFwd(x, head) {
  const h = new Float64Array(NH), p = new Float64Array(10), off = head * 10;
  for (let j = 0; j < NH; j++) { let s = brain.b1[j]; const r = j * NI; for (let i = 0; i < NI; i++) s += brain.W1[r + i] * x[i]; h[j] = Math.tanh(s); }
  let mx = -1e9; for (let k = 0; k < 10; k++) { let s = brain.b2[off + k]; const r = (off + k) * NH; for (let j = 0; j < NH; j++) s += brain.W2[r + j] * h[j]; p[k] = s; if (s > mx) mx = s; }
  let z = 0; for (let k = 0; k < 10; k++) { p[k] = Math.exp(p[k] - mx); z += p[k]; } for (let k = 0; k < 10; k++) p[k] /= z;
  return { h, p };
}
function brainStep(x, head, y) {                   // mede o acerto ANTES de treinar (avaliação honesta) e então treina 1 passo
  const { h, p } = brainFwd(x, head), off = head * 10, lr = Math.max(.004, brain.lr / Math.sqrt(1 + brain.n[head] / 30000)), wd = brain.wd;
  const gain = LN10 + Math.log(Math.max(p[y], 1e-9)), n = ++brain.n[head], a = n < 500 ? 1 / n : .002;
  brain.g[head] += a * (gain - brain.g[head]);
  const dz = Float64Array.from(p); dz[y] -= 1; const dh = new Float64Array(NH);
  for (let k = 0; k < 10; k++) { const r = (off + k) * NH; for (let j = 0; j < NH; j++) { dh[j] += brain.W2[r + j] * dz[k]; brain.W2[r + j] -= lr * (dz[k] * h[j] + wd * brain.W2[r + j]); } brain.b2[off + k] -= lr * dz[k]; }
  for (let j = 0; j < NH; j++) { const g = dh[j] * (1 - h[j] * h[j]), r = j * NI; for (let i = 0; i < NI; i++) { if (x[i] !== 0) brain.W1[r + i] -= lr * (g * x[i] + wd * brain.W1[r + i]); } brain.b1[j] -= lr * g; }
  brain.dirty = true;
}
function aiEvalStep(sym, head, x, y) {
  // Avaliação prequential: pontua antes do treino, por mercado e horizonte.
  // A janela móvel evita que um bom passado esconda uma degradação recente.
  const p = brainFwd(x, head).p[y], gain = LN10 + Math.log(Math.max(p, 1e-9));
  const ev = ai.eval[sym] || (ai.eval[sym] = { h1: { n: 0, mean: 0, m2: 0 }, h2: { n: 0, mean: 0, m2: 0 } });
  const a = ev[head === 0 ? 'h1' : 'h2'];
  a.n = Number(a.n) || 0; a.mean = Number(a.mean) || 0; a.m2 = Number(a.m2) || 0;
  if (!Array.isArray(a.recent)) a.recent = [];
  a.n++; const delta = gain - a.mean; a.mean += delta / a.n; a.m2 += delta * (gain - a.mean);
  a.recent.push(gain); if (a.recent.length > 500) a.recent.shift();
  // Mudança forte: janela antiga positiva e últimos 100 resultados negativos.
  // Exige nova validação após o alerta, sem apagar o histórico de auditoria.
  if (a.recent.length === 500 && a.n - (Number(a.driftAt) || 0) > 500) {
    const oldMean = a.recent.slice(0, 400).reduce((v, z) => v + z, 0) / 400;
    const newMean = a.recent.slice(400).reduce((v, z) => v + z, 0) / 100;
    if (oldMean > .02 && newMean < 0 && oldMean - newMean > .05) {
      a.driftAt = a.n;
      aiDiary('info', sym + ' · mudança de comportamento detectada; confiança suspensa para revalidação');
    }
  }
}
function aiLearn(sym) {
  const d = ai.d[sym] || [], n = d.length; if (n < 22) return; const si = aiSi(sym), y = d[n - 1];
  const x1 = aiFeat(d, n - 1, si), x2 = aiFeat(d, n - 2, si);
  aiEvalStep(sym, 0, x1, y); aiEvalStep(sym, 1, x2, y);
  brainStep(x1, 0, y); brainStep(x2, 1, y);
}
function aiStatPredict(d, horizon = 1) {
  // Baseline estatístico com suavização Bayesiana: frequência recente + transições
  // condicionais. Sem amostra suficiente, retorna próximo de uniforme (não inventa padrão).
  const n = d.length, q = new Float64Array(10); if (n < 30) { q.fill(.1); return q; }
  const start = Math.max(0, n - 250), counts = new Float64Array(10); let total = 0;
  for (let i = start; i < n; i++) { counts[d[i]]++; total++; }
  const global = new Float64Array(10); for (let k = 0; k < 10; k++) global[k] = (counts[k] + 2) / (total + 20);
  const last = d[n - 1], trans = new Float64Array(10); let support = 0;
  // horizon=2 uses two-step observed transitions; horizon=1 uses adjacent transitions.
  const lag = horizon === 2 ? 2 : 1;
  for (let i = start; i + lag < n; i++) if (d[i] === last) { trans[d[i + lag]]++; support++; }
  const cond = new Float64Array(10); for (let k = 0; k < 10; k++) cond[k] = (trans[k] + 8 * global[k]) / (support + 8);
  // Conditional signal is deliberately shrunk unless it has meaningful support.
  const w = Math.min(.35, support / (support + 80));
  let z = 0; for (let k = 0; k < 10; k++) { q[k] = (1 - w) * global[k] + w * cond[k]; z += q[k]; }
  for (let k = 0; k < 10; k++) q[k] /= z;
  return q;
}
function aiPredict(sym) {
  const d = ai.d[sym] || []; if (d.length < 30) return null;
  const x = aiFeat(d, d.length, aiSi(sym));
  const n1 = brainFwd(x, 0).p, n2 = brainFwd(x, 1).p;
  const s1 = aiStatPredict(d, 1), s2 = aiStatPredict(d, 2);
  // Ensemble: rede + estatística. Antes de demonstrar habilidade, reduz o peso da rede.
  const t1 = aiTrust(sym, 0), t2 = aiTrust(sym, 1);
  const w1 = .15 + .55 * t1, w2 = .15 + .55 * t2;
  const blend = (a, b, w) => { const o = new Float64Array(10); let z = 0; for (let k=0;k<10;k++){o[k]=w*a[k]+(1-w)*b[k];z+=o[k];} for(let k=0;k<10;k++)o[k]/=z; return o; };
  return { q1: blend(n1, s1, w1), q2: blend(n2, s2, w2), neural1:n1, neural2:n2, stat1:s1, stat2:s2 };
}
function aiTrust(sym, head = 0) {
  const ev = ai.eval[sym], a = ev && ev[head === 0 ? 'h1' : 'h2'];
  if (!a || !Array.isArray(a.recent) || a.recent.length < 120) return 0;
  if (Number(a.driftAt) > 0 && a.n - a.driftAt < 120) return 0;
  const v = a.recent, mean = v.reduce((z, x) => z + x, 0) / v.length;
  let ss = 0; for (const x of v) ss += (x - mean) * (x - mean);
  const variance = ss / Math.max(1, v.length - 1), se = Math.sqrt(Math.max(variance, 1e-12) / v.length), t = mean / se;
  if (mean <= 0 || t <= 1.25) return 0;
  return Math.max(0, Math.min(1, (t - 1.25) / 3));
}
function aiBest(sym) {
  const pr = aiPredict(sym); if (!pr) return null;
  const c = ai.cfg; let best = null;
  for (const dur of [1, 2]) {
    if (!c.dur['t' + dur]) continue;
    let tr = aiTrust(sym, dur === 1 ? 0 : 1), explore = false;
    if (tr <= 0) {
      const ev = ai.eval[sym] || {}, va = ev[dur === 1 ? 'h1' : 'h2'];
      const seen = va && Array.isArray(va.recent) ? va.recent.length : 0;
      // Exploração DEMO: após 120 previsões prévias, usa mistura moderada
      // com 50% do sinal neural enquanto ainda não há evidência estatística forte.
      if (!c.explore || accType === 'real' || seen < 120) continue;
      tr = .50; explore = true;
    }
    const q = dur === 1 ? pr.q1 : pr.q2;
    for (const k of AI_C) {
      if (!c.fam[k.fam] || (ai.avoid[k.key] || 0) > Date.now()) continue; const rate = aiRate(k); if ((rate - 1) * 100 < c.minProfit) continue;
      let pn = 0; for (let x = 0; x < 10; x++) if (k.w[x]) pn += q[x]; pn = Math.min(.995, Math.max(.005, pn));
      const p = k.prior + tr * (pn - k.prior), edge = p * rate - 1, score = edge;
      // Não exige 65–80% fixos: cada contrato tem uma taxa-base e payout diferentes.
      // A seleção compara diretamente a probabilidade estimada com o break-even do payout estimado.
      if (!best || score > best.score) best = { k, dur, p, pn, rate, edge, score, trust: tr, explore };
    }
  }
  return best;
}
function aiTick(sym, dg) {
  if (!ai.cfg.syms[sym]) return;
  const a = ai.d[sym] || (ai.d[sym] = []); a.push(dg); if (a.length > 150) a.shift(); ai.ts[sym] = Date.now();
  aiLearn(sym);
  if (ai.auto) aiScan();
}
/* ---- operação ---- */
function aiPlan(rate) {
  const c = ai.cfg, s0 = sgR(Math.max(.35, c.stake)), target = sgR(s0 * (rate - 1)); let cum = s0; const stakes = [s0];
  for (let k = 1; k <= c.gales; k++) { const sk = aiGale(cum, target, rate); stakes.push(sk); cum = sgR(cum + sk); }
  return { stakes, total: sgR(cum), target };
}
function aiScan() {
  if (!ai.auto || ai.halt || anyPending() || !authorized || !ws || ws.readyState !== 1) return;
  const now = Date.now(), c = ai.cfg; if (now - ai.lastOp < (ai.stage > 0 ? 1500 : c.cool * 1000) || now - ai.lastScan < 800) return; ai.lastScan = now;
  const en = SYMBOLS.filter(s => c.syms[s.symbol]); if (ai.stage > 0 && en.length && en.every(s => ai.lossSyms.includes(s.symbol))) ai.lossSyms = [];
  let best = null;
  en.forEach(s => {
    if ((ai.bad[s.symbol] || 0) > now || now - (ai.ts[s.symbol] || 0) > 6000 || (ai.stage > 0 && ai.lossSyms.includes(s.symbol))) return;
    const b = aiBest(s.symbol); if (b && (!best || b.score > best.b.score)) best = { S: s, b };
  });
  if (!best) {
    if (now - ai.lastWait > 60000) {
      ai.lastWait = now;
      const fresh = en.filter(s => now - (ai.ts[s.symbol] || 0) <= 6000);
      const withData = fresh.filter(s => (ai.d[s.symbol] || []).length >= 30).length;
      const explored = fresh.filter(s => { const e = ai.eval[s.symbol] || {}; return ['h1','h2'].some(h => e[h] && Array.isArray(e[h].recent) && e[h].recent.length >= 40); }).length;
      const validated = fresh.filter(s => aiTrust(s.symbol, 0) > 0 || aiTrust(s.symbol, 1) > 0).length;
      aiDiary('wait', 'Sem candidato dentro do limite de EV. Fluxo ativo: ' + fresh.length + '/' + en.length + ' mercados · dados suficientes: ' + withData + ' · elegíveis para exploração: ' + explored + ' · validação positiva: ' + validated + '. A IA continua analisando.');
    }
    return;
  }
  const need = best.b.explore ? -0.025 : 0.005; // DEMO experimental: perda esperada estimada limitada a 2,5%; validado exige EV positivo
  if (best.b.edge < need) {
    if (now - ai.lastWait > 60000) { ai.lastWait = now; aiDiary('wait', 'Melhor opção: ' + best.b.k.lbl + ' · ' + best.b.dur + 't · ' + best.S.name + ' · vantagem ' + (best.b.edge * 100).toFixed(1) + '% (exigido ' + (need * 100).toFixed(0) + '%) · aguardando'); }
    return;
  }
  aiEnter(best.S, best.b);
}
function aiEnter(S, b) {
  const c = ai.cfg, st = ai.stage, k = b.k;
  if (st === 0) {
    const plan = aiPlan(b.rate);
    if (plan.total > balance) return aiHalt('Saldo insuficiente para cobrir o ciclo completo ($' + plan.total.toFixed(2) + ')');
    if (c.sl > 0 && ai.pl - plan.total < -c.sl) return aiHalt('Stop Loss: sem margem para um ciclo completo ($' + plan.total.toFixed(2) + ')');
    ai.cum = 0; ai.target = sgR(Math.max(.35, c.stake) * (b.rate - 1)); ai.seq++;
  }
  const stake = st === 0 ? sgR(Math.max(.35, b.explore ? .35 : c.stake)) : aiGale(ai.cum, ai.target, b.rate);
  if (stake > balance) return aiHalt('Saldo insuficiente para o gale ' + st);
  if (c.sl > 0 && ai.pl - stake < -c.sl) return aiHalt('Stop Loss: o próximo gale passaria do limite');
  const lbl = k.lbl + ' · ' + b.dur + (b.dur > 1 ? ' ticks' : ' tick');
  ai.pending = true; owner = 'ai'; ai.lastOp = Date.now();
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: k.type, currency, duration: b.dur, duration_unit: 't', underlying_symbol: S.symbol, passthrough: { ai: 1 } };
  if (k.b !== undefined) req.barrier = String(k.b);
  ai.cur = { sym: S.symbol, name: S.name, stake, stage: st, lbl, key: k.key, lblk: k.lbl, prior: k.prior, p: b.p, edge: b.edge, rate: b.rate, explore: !!b.explore, req, seq: ai.seq, bought: false, rt: false };
  aiDiary('enter', (b.explore ? 'EXPERIMENTAL DEMO · ' : '') + S.name + ' · ' + lbl + ' · $' + stake.toFixed(2) + ' · chance estimada (modelo, não garantia) ' + (b.p * 100).toFixed(1) + '% · retorno estimado x' + b.rate.toFixed(2) + ' · EV ' + (b.edge * 100).toFixed(1) + '%', S.symbol);
  try { ws.send(JSON.stringify(req)); } catch (x) { aiFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(ai.to); ai.to = setTimeout(() => { if (ai.pending) aiFail('Sem resposta da Deriv', false); }, 25000);
}
function aiRelease(cd) {                              // anti-deadlock: libera, mantém o estágio e esfria a volatilidade
  clearTimeout(ai.to); const c = ai.cur; ai.pending = false; owner = null; ai.cur = null; ai.lastOp = Date.now();
  if (c) { ai.bad[c.sym] = Date.now() + cd; if (c.stage === 0 && !c.bought) ai.seq--; }
}
function aiFail(msg, hard) {
  const bought = !!(ai.cur && ai.cur.bought); aiRelease(15000); ai.fails++;
  if (hard || bought || ai.fails >= 4) aiHalt(msg + (hard || bought ? ' · confira a operação e o saldo na Deriv' : ' · 4 falhas seguidas'));
  else aiEv('info', msg + ' · a IA tenta outra opção');
}
function aiProposal(m) {
  const c = ai.cur; if (!c) return false;
  if (!ai.auto) { aiDiary('skip', 'Compra cancelada: operação automática foi desligada antes da execução', c.sym); aiRelease(0); return false; }
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price), r = ask > 0 ? pr / ask : 0;
  if (!(r > 1.01 && r < 15)) { aiRelease(15000); return false; }
  if (!(ask > 0) || ask > balance || (ai.cfg.sl > 0 && ai.pl - ask < -ai.cfg.sl)) { aiDiary('skip', 'Proposta recusada: preço real excede saldo ou Stop Loss', c.sym); aiRelease(15000); return false; }
  ai.rates[c.key] = Math.round(r * 100) / 100;
  if ((r - 1) * 100 < ai.cfg.minProfit - 1) { aiDiary('skip', c.name + ' · ' + c.lbl + ' paga só +' + Math.round((r - 1) * 100) + '% · pulado'); aiRelease(15000); return false; }
  const realEdge = Number(c.p) * r - 1, requiredEdge = c.explore && accType === 'demo' ? -.035 : AI_MODES[ai.cfg.mode].min;
  if (!Number.isFinite(realEdge) || realEdge < requiredEdge) {
    aiDiary('skip', c.name + ' · ' + c.lbl + ' · EV pelo payout REAL ' + (realEdge * 100).toFixed(1) + '%; mínimo ' + (requiredEdge * 100).toFixed(1) + '% · pulado');
    aiRelease(15000); return false;
  }
  c.edge = realEdge;
  if (ai.stage === 0) { if (!c.rt) ai.target = sgR(c.stake * (r - 1)); }
  else {                                              // gale pelo payout REAL: se o retorno real exigir stake maior, corrige e repede a proposta
    const need = aiGale(ai.cum, ai.target, r);
    if (need > c.stake + .004 && !c.rt) {
      if (need > balance || (ai.cfg.sl > 0 && ai.pl - need < -ai.cfg.sl)) { aiRelease(15000); aiHalt('Gale pelo retorno real passaria do saldo/Stop Loss'); return false; }
      c.rt = true; c.stake = need; c.req.amount = need; aiDiary('info', 'Gale ajustado ao retorno real x' + r.toFixed(2) + ' → $' + need.toFixed(2), c.sym);
      try { ws.send(JSON.stringify(c.req)); } catch (e) { aiFail('Falha ao reenviar a proposta', false); } return false;
    }
  }
  c.rate = r; aiEv(c.stage ? 'gale' : 'signal', (c.stage ? 'GALE ' + c.stage : 'ENTRADA') + ' · ' + c.name + ' · ' + c.lbl, { name: c.name, lbl: c.lbl, stake: c.stake, stage: c.stage });
  return true;
}
function aiBought() { const c = ai.cur; if (!ai.pending || !c) return; c.bought = true; ai.fails = 0; clearTimeout(ai.to); ai.to = setTimeout(() => { if (ai.pending) aiFail('Sem resultado do contrato', true); }, 90000); }
function aiOnResult(won, profit, cc) {
  clearTimeout(ai.to); const cur = ai.cur || {}; ai.pending = false; owner = null; ai.lastOp = Date.now(); ai.fails = 0; profit = Number(profit) || 0;
  const paid = (cc && Number(cc.buy_price) > 0) ? Number(cc.buy_price) : (cur.stake || 0);
  ai.pl = sgR(ai.pl + profit); ai.st[won ? 'w' : 'l']++;
  if (cur.lblk) { const cs = ai.st.cs[cur.lblk] || (ai.st.cs[cur.lblk] = { n: 0, w: 0, ew: 0 }); cs.n++; if (won) cs.w++; cs.ew = Math.round((cs.ew + cur.prior) * 1000) / 1000; cs.vr = Math.round(((cs.vr || 0) + cur.prior * (1 - cur.prior)) * 1000) / 1000;
    const zc = cs.n >= 20 && cs.vr > 0 ? (cs.w - cs.ew) / Math.sqrt(cs.vr) : 0;      // aprende com a perda: contrato muito abaixo do acaso fica 10 min de molho
    if (zc < -2) { ai.avoid[cur.key] = Date.now() + 600000; aiDiary('info', cur.lblk + ' está ' + zc.toFixed(1) + ' desvios abaixo do acaso (' + cs.w + '/' + cs.n + ') · evitado por 10 min'); }
    ai.st.ew = Math.round((ai.st.ew + cur.prior) * 1000) / 1000; }
  ai.hist.unshift({ simbolo: cur.sym, contrato: cur.lbl, stake: paid, ganhou: won, lucro: profit }); ai.hist = ai.hist.slice(0, 30);
  ai.log.unshift({ n: cur.seq, t: nowT(), name: (cur.name || '') + ' · ' + (cur.lbl || ''), k: cur.stage || 0, stake: paid, p: profit }); ai.log = ai.log.slice(0, 60);
  if (won) { ai.st.lossRun = 0; ai.st.sw++; aiEv('win', 'GANHOU', { amt: profit, name: cur.name, lbl: cur.lbl, stage: cur.stage }); ai.stage = 0; ai.cum = 0; ai.lossSyms = []; }
  else {
    ai.cum = sgR(ai.cum + paid); if (cur.sym && !ai.lossSyms.includes(cur.sym)) ai.lossSyms.push(cur.sym);
    if (cur.stage >= ai.cfg.gales) { ai.st.sl++; ai.st.lossRun = (Number(ai.st.lossRun) || 0) + 1; aiEv('loss', 'PERDEU a sequência', { amt: -paid, final: true }); ai.stage = 0; ai.cum = 0; ai.lossSyms = []; }
    else { ai.stage++; aiEv('loss', 'PERDEU em ' + cur.name + ' · gale ' + ai.stage + ' em outra volatilidade', { amt: -paid }); }
  }
  ai.cur = null;
  if (ai.cfg.tp > 0 && ai.pl >= ai.cfg.tp) aiHalt('Stop Win atingido');
  else if (ai.cfg.sl > 0 && ai.pl <= -ai.cfg.sl) aiHalt('Stop Loss atingido');
  // Sequência de perdas permanece apenas como métrica; não desliga mais o Auto-Trade.
  brainSave(); sgSave();
}
function aiView() {
  const c = ai.cfg, n = ai.st.w + ai.st.l, now = Date.now();
  const scan = SYMBOLS.map(s => {
    const en = !!c.syms[s.symbol], b = en ? aiBest(s.symbol) : null;
    const ev = ai.eval[s.symbol] || {}, v1 = ev.h1 || {}, v2 = ev.h2 || {}; return { symbol: s.symbol, name: s.name, en, n: (ai.d[s.symbol] || []).length, valid1: Array.isArray(v1.recent) ? v1.recent.length : 0, valid2: Array.isArray(v2.recent) ? v2.recent.length : 0, trust1: aiTrust(s.symbol, 0), trust2: aiTrust(s.symbol, 1), drift: !!((v1.driftAt && v1.n - v1.driftAt < 500) || (v2.driftAt && v2.n - v2.driftAt < 500)), lbl: b ? b.k.lbl + ' · ' + b.dur + 't' : '', p: b ? b.p : 0, edge: b ? b.edge : null, rate: b ? b.rate : 0, explore: b ? !!b.explore : false, blocked: ai.stage > 0 && ai.lossSyms.includes(s.symbol), cool: (ai.bad[s.symbol] || 0) > now };
  });
  const top = scan.filter(x => x.en && x.edge !== null).sort((a, b) => b.edge - a.edge)[0];
  const fs = (ai.cur && ai.cur.sym) || (top && top.symbol) || (SYMBOLS.find(s => c.syms[s.symbol]) || SYMBOLS[0]).symbol, pr = aiPredict(fs), fd = ai.d[fs] || [];
  const fe = ai.eval[fs] || {}, fh1 = fe.h1 || { n: 0, mean: 0 }, fh2 = fe.h2 || { n: 0, mean: 0 }, tr = aiTrust(fs, 0), tr2 = aiTrust(fs, 1);
  const mode = AI_MODES[c.mode], r0 = (top && top.rate) || 1.95;
  return {
    cfg: c, auto: ai.auto, pending: ai.pending, busy: !ai.pending && (sgPending || mx.pending || rn.pending || pt.pending), think: false, stage: ai.stage, cum: ai.cum, pl: ai.pl, st: ai.st,
    log: ai.log.slice(0, 40), ev: ai.ev.slice(-6), halt: ai.halt, cur: ai.cur ? { name: ai.cur.name, lbl: ai.cur.lbl, stake: ai.cur.stake, stage: ai.cur.stage } : null,
    diary: ai.diary, avoid: SYMBOLS.length ? AI_C.filter(k => (ai.avoid[k.key] || 0) > now).map(k => k.lbl) : [], scan, nextStake: ai.stage > 0 ? aiGale(ai.cum, ai.target, r0) : c.stake, plan: aiPlan(r0), r: r0, bal: balance, n, exp: ai.st.ew,
    ready: scan.filter(x => x.en && x.lbl).length, real: accType === 'real',
    modes: Object.keys(AI_MODES).map(k => ({ k, name: AI_MODES[k].name })), famN: AI_FAMN, need: .005, minChance: c.minChance,
    brain: { neurons: NH, inputs: NI, outputs: NO, n1: fh1.n || 0, n2: fh2.n || 0, window1: Array.isArray(fh1.recent) ? fh1.recent.length : 0, window2: Array.isArray(fh2.recent) ? fh2.recent.length : 0, g1: Number((fh1.mean || 0).toFixed(5)), g2: Number((fh2.mean || 0).toFixed(5)), trust: Number(tr.toFixed(2)), trust2: Number(tr2.toFixed(2)), skill: Number((((fh1.recent || []).reduce((z, x) => z + x, 0) / Math.max(1, (fh1.recent || []).length)) * 100).toFixed(2)), lossRun: ai.st.lossRun || 0 },
    focus: { name: (SYMBOLS.find(s => s.symbol === fs) || {}).name || fs, q1: pr ? Array.from(pr.q1, v => Math.round(v * 1000) / 10) : null, q2: pr ? Array.from(pr.q2, v => Math.round(v * 1000) / 10) : null, last: fd.slice(-24) },
  };
}
function aiAction(b) {
  const c = ai.cfg;
  switch (b.m) {
    case 'auto':
      if (ai.auto) { ai.auto = false; aiEv('info', 'IA parada'); break; }
      if (!authorized) { aiEv('info', 'Sem conexão com a Deriv'); break; }
      if (accType === 'real') { aiEv('err', 'A IA 4.1 está bloqueada em conta REAL. Conecte uma conta DEMO.'); break; }
      if (anyPending()) { aiEv('info', 'Aguarde a operação atual terminar'); break; }
      stopOthers('ai');
      ai.halt = ''; ai.bad = {}; ai.fails = 0; ai.lastOp = 0; ai.lastScan = 0; ai.stage = 0; ai.cum = 0; ai.lossSyms = []; ai.auto = true;
      aiEv('info', 'IA operadora 4.3 ligada · modo ' + AI_MODES[c.mode].name); sgSub(); aiScan(); break;
    case 'stake': { const v = engNum(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'gales': c.gales = 0; break;
    case 'minChance': { const v = engNum(b.v); if (Number.isFinite(v)) c.minChance = Math.min(.90, Math.max(.55, v)); break; }
    case 'minProfit': { const v = Math.round(engNum(b.v)); if (isFinite(v)) c.minProfit = Math.min(900, Math.max(0, v)); break; }
    case 'cool': { const v = Math.round(engNum(b.v)); if ([2, 4, 8, 15].includes(v)) c.cool = v; break; }
    case 'mode': if (AI_MODES[b.v]) c.mode = b.v; break;
    case 'galeMode': if (b.v === 'full' || b.v === 'be') c.galeMode = b.v; break;
    case 'fam': if (AI_FAMN[b.v]) { const on = Object.values(c.fam).filter(Boolean).length; if (!(c.fam[b.v] && on === 1)) c.fam[b.v] = !c.fam[b.v]; } break;
    case 'dur': if (b.v === 1 || b.v === 2) { const k = 't' + b.v, o = b.v === 1 ? 't2' : 't1'; if (!(c.dur[k] && !c.dur[o])) c.dur[k] = !c.dur[k]; } break;
    case 'tp': { const v = engNum(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = engNum(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(1, sgR(v))); break; }
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.s)) { c.syms[b.s] = !c.syms[b.s]; sgSub(); } break;
    case 'all': { const all = SYMBOLS.every(s => c.syms[s.symbol]); SYMBOLS.forEach(s => c.syms[s.symbol] = !all); sgSub(); break; }
    case 'brainreset': if (!ai.pending) { brainInit(); ai.eval = {}; brainSave(); sgSave(); aiEv('info', 'Cérebro e validação zerados · a rede recomeça a aprender do zero'); } break;
    case 'new':
      if (ai.pending) { aiEv('info', 'Aguarde a operação atual terminar'); break; }
      ai.pl = 0; ai.st = { w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0, ew: 0, cs: {}, lossRun: 0 }; ai.log = []; ai.seq = 0; ai.hist = []; ai.diary = []; ai.halt = ''; ai.stage = 0; ai.cum = 0; ai.lossSyms = []; ai.avoid = {};
      aiEv('info', 'Nova sessão'); break;
  }
  sgSave();
}

/* =====================  NEURAL · ADAPTATIVO  =====================
   Porte da aba Neural do site para rodar 24h no servidor: uma volatilidade, estratégias Over/Under, Par/Ímpar e Q-Learning
   (bandit UCB com 4 táticas), loss virtual (0 a 10) e gale: auto-recuperação (payout) / auto-recuperação só recupera / multiplicador fixo.
   Mesmas regras dos outros módulos: uma operação por vez (owner), anti-deadlock e persistência em data/state.json. */
const NN_STRATS = [['asym80', 'Over 1 / Under 8 (80%)'], ['asym70', 'Over 2 / Under 7 (70%)'], ['qlearning', 'Q-Learning (4 táticas ao vivo)'], ['par_fluxo', 'Par/Ímpar · Seguir fluxo'], ['par_rev', 'Par/Ímpar · Reversão de sequência'], ['par_fixo', 'Só PAR'], ['impar_fixo', 'Só ÍMPAR']];
const nn = Object.assign(engMk('nn', { stake: .35, sym: '1HZ10V', strat: 'qlearning', vN: 1, galeMode: 'auto', mult: 2.1, gales: 10, seqN: 3, tp: 5, sl: 15 }, []),
  { hist: [], plan: null, disp: null, vloss: 0, since: 99, level: 0, accLoss: 0, lastStake: .35, payout: {}, arms: null, status: 'Escolha a estratégia e clique em Ligar.' });
if (!SYMBOLS.some(s => s.symbol === nn.cfg.sym)) nn.cfg.sym = '1HZ10V';
if (!NN_STRATS.some(s => s[0] === nn.cfg.strat)) nn.cfg.strat = 'qlearning';
if (!['auto', 'auto0', 'fixed'].includes(nn.cfg.galeMode)) nn.cfg.galeMode = 'auto';
nn.cfg.gales = Math.min(10, Math.max(0, Math.round(Number(nn.cfg.gales)) || 0)); nn.cfg.vN = Math.min(10, Math.max(0, Math.round(Number(nn.cfg.vN)) || 0));
function nnNewArms() {
  return {
    OVER2: { label: 'OVER 2', score: .5, tries: 1, pred: null, payout: .39 }, UNDER7: { label: 'UNDER 7', score: .5, tries: 1, pred: null, payout: .39 },
    FLOW: { label: 'FLUXO', score: .5, tries: 1, pred: null, payout: .95 }, REV: { label: 'REVERSÃO', score: .5, tries: 1, pred: null, payout: .95 },
  };
}
nn.arms = nnNewArms();
const nnEv = (t, x, e) => engEv(nn, 'neural', t, x, e);
function nnHalt(r) { nn.status = r; engHalt(nn, 'neural', r); }
const nnKey = p => p.type + (p.barrier != null ? p.barrier : '');
const nnPay = p => nn.payout[nnKey(p)] || p.payout;
const nnBase = () => Math.max(.35, nn.cfg.stake);
function nnWonPred(pred, d) {
  if (pred === 'OVER2') return d > 2; if (pred === 'UNDER7') return d < 7;
  if (pred === 'EVEN') return d % 2 === 0; if (pred === 'ODD') return d % 2 !== 0; return false;
}
function nnUpdateArms(digit) {               // Q-Learning (bandit): pontua cada tática com o dígito que acabou de sair e define a próxima previsão
  const h = nn.hist;
  Object.values(nn.arms).forEach(arm => { if (arm.pred) { const rw = nnWonPred(arm.pred, digit) ? arm.payout : -1; arm.score = arm.score * .85 + rw * .15; arm.tries++; } });
  nn.arms.OVER2.pred = 'OVER2'; nn.arms.UNDER7.pred = 'UNDER7';
  if (h.length < 5) return;
  const evens = h.slice(-5).filter(x => x.digit % 2 === 0).length;
  nn.arms.FLOW.pred = evens >= 3 ? 'EVEN' : 'ODD';
  const p1 = h[h.length - 1].digit % 2, p2 = h[h.length - 2].digit % 2;
  nn.arms.REV.pred = (p1 === p2) ? (p1 === 0 ? 'ODD' : 'EVEN') : (p1 === 0 ? 'EVEN' : 'ODD');
}
function nnMkPlan(strategy) {
  const recent = nn.hist.slice(-20);
  const mk = (type, barrier, label, prob, payout, isLoss) => ({ type, barrier, label, prob, payout, isLoss, ready: true });
  const wait = label => ({ type: null, barrier: null, label, prob: '—', payout: .95, isLoss: () => false, ready: false });
  const evenLoss = d => d % 2 !== 0, oddLoss = d => d % 2 === 0;
  const mkParity = (even, label) => mk(even ? 'DIGITEVEN' : 'DIGITODD', null, label, '50%', .95, even ? evenLoss : oddLoss);
  if (strategy === 'asym80') {
    const c01 = recent.filter(x => x.digit <= 1).length, c89 = recent.filter(x => x.digit >= 8).length;
    if (c01 > c89) return mk('DIGITUNDER', '8', 'UNDER 8', '80%', .22, d => d >= 8);
    return mk('DIGITOVER', '1', 'OVER 1', '80%', .22, d => d <= 1);
  }
  if (strategy === 'asym70') {
    const cLow = recent.filter(x => x.digit <= 2).length, cHigh = recent.filter(x => x.digit >= 7).length;
    if (cLow > cHigh) return mk('DIGITUNDER', '7', 'UNDER 7', '70%', .39, d => d >= 7);
    return mk('DIGITOVER', '2', 'OVER 2', '70%', .39, d => d <= 2);
  }
  if (strategy === 'qlearning') {
    const total = Object.values(nn.arms).reduce((s, a) => s + a.tries, 0);
    let bestKey = 'OVER2', bestUcb = -Infinity;
    for (const [k, arm] of Object.entries(nn.arms)) { const ucb = arm.score + .12 * Math.sqrt(Math.log(Math.max(2, total)) / arm.tries); if (ucb > bestUcb) { bestUcb = ucb; bestKey = k; } }
    const pred = nn.arms[bestKey].pred || 'OVER2';
    if (pred === 'OVER2') return mk('DIGITOVER', '2', 'Q-BOT · OVER 2', '70%', .39, d => d <= 2);
    if (pred === 'UNDER7') return mk('DIGITUNDER', '7', 'Q-BOT · UNDER 7', '70%', .39, d => d >= 7);
    return mkParity(pred === 'EVEN', 'Q-BOT · ' + (pred === 'EVEN' ? 'PAR' : 'ÍMPAR'));
  }
  if (strategy === 'par_fluxo') {              // segue o lado que mais saiu nos últimos 10 ticks (precisa de 6+ de 10)
    const last10 = nn.hist.slice(-10); if (last10.length < 10) return wait('Coletando ticks…');
    const evens = last10.filter(x => x.digit % 2 === 0).length;
    if (evens >= 6) return mkParity(true, 'FLUXO · PAR (' + evens + '/10)');
    if (10 - evens >= 6) return mkParity(false, 'FLUXO · ÍMPAR (' + (10 - evens) + '/10)');
    return wait('Fluxo equilibrado · aguardando');
  }
  if (strategy === 'par_rev') {                // entra CONTRA uma sequência de N dígitos com a mesma paridade
    const n = Math.max(2, Math.min(10, Math.floor(nn.cfg.seqN))), lastN = nn.hist.slice(-n);
    if (lastN.length < n) return wait('Coletando ticks…');
    const p = lastN[0].digit % 2;
    if (lastN.every(x => x.digit % 2 === p)) return mkParity(p !== 0, 'REVERSÃO · ' + (p === 0 ? 'ÍMPAR' : 'PAR') + ' (seq ' + n + ')');
    return wait('Aguardando sequência de ' + n);
  }
  if (strategy === 'par_fixo') return mkParity(true, 'PAR');
  if (strategy === 'impar_fixo') return mkParity(false, 'ÍMPAR');
  return wait('Estratégia inválida');
}
/* stake do próximo trade: auto = recupera tudo + lucro de uma entrada base · auto0 = recupera só o prejuízo (sem lucro) · fixed = último × fator */
function nnStakeNext(plan) {
  const base = nnBase(); if (nn.level === 0) return sgR(base);
  let s; const pay = Math.max(.05, plan ? nnPay(plan) : .22);
  if (nn.cfg.galeMode === 'fixed') s = nn.lastStake * Math.max(1, nn.cfg.mult);
  else if (nn.cfg.galeMode === 'auto0') s = Math.ceil(nn.accLoss / pay * 100 - 1e-9) / 100;
  else s = nn.accLoss / pay + base;
  return Math.max(.35, sgR(s));
}
function nnTick(sym, digit) {
  if (sym !== nn.cfg.sym) return;
  nn.hist.push({ digit }); if (nn.hist.length > 30) nn.hist.shift();
  nnUpdateArms(digit); nn.since++;
  const prev = nn.plan, plan = nnMkPlan(nn.cfg.strat);          // prev = o "palpite" do tick anterior
  nn.plan = plan.ready ? plan : null; nn.disp = plan;
  if (!nn.auto || nn.pending || nn.halt) return;
  if (anyPending() || !authorized || !ws || ws.readyState !== 1) return;
  if (nn.hist.length < 10) { nn.status = 'Coletando ticks (' + nn.hist.length + '/10)…'; return; }
  if (!plan.ready) { nn.vloss = 0; nn.status = plan.label; return; }
  const vt = nn.cfg.vN;
  if (nn.level === 0 && vt > 0) {
    if (prev && prev.isLoss(digit)) { nn.vloss++; nn.st.vl++; } else { nn.vloss = 0; if (prev) nn.st.vw++; }   // loss virtual = o palpite anterior teria perdido com o dígito que acabou de sair
    if (nn.vloss < vt) { nn.status = 'Monitorando ' + plan.label + ' · aguardando ' + (vt - nn.vloss) + ' loss virtual (último dígito: ' + digit + ')'; return; }
  } else if (nn.level === 0 && nn.since < 2) return;
  nn.vloss = 0; nnEnter(plan);
}
function nnEnter(plan) {
  const c = nn.cfg;
  if (c.tp > 0 && nn.pl >= c.tp) return nnHalt('Meta atingida: +$' + nn.pl.toFixed(2));
  if (c.sl > 0 && nn.pl <= -c.sl) return nnHalt('Stop loss atingido: $' + nn.pl.toFixed(2));
  const stake = nnStakeNext(plan);
  if (c.sl > 0 && nn.pl - stake < -c.sl) return nnHalt('Parado: o próximo stake ($' + stake.toFixed(2) + ') ultrapassaria o stop loss');
  if (stake > balance) return nnHalt('Saldo insuficiente ($' + stake.toFixed(2) + ')');
  if (nn.level === 0) nn.seq++;
  nn.pending = true; owner = 'nn'; nn.lastOp = Date.now();
  nn.cur = { sym: c.sym, stake, level: nn.level, plan: { type: plan.type, barrier: plan.barrier, label: plan.label }, seq: nn.seq, bought: false, prevLast: nn.lastStake };
  nn.lastStake = stake;
  nn.status = 'Entrando: ' + plan.label + ' · $' + stake.toFixed(2) + (nn.level ? ' · Gale ' + nn.level : '');
  nnEv(nn.level === 0 ? 'signal' : 'gale', (nn.level === 0 ? 'ENTRADA' : 'GALE ' + nn.level) + ' · ' + plan.label, { name: 'Neural', lbl: plan.label, stake, stage: nn.level });
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: plan.type, currency, duration: 1, duration_unit: 't', underlying_symbol: c.sym, passthrough: { nn: 1 } };
  if (plan.barrier != null) req.barrier = String(plan.barrier);
  try { ws.send(JSON.stringify(req)); } catch (x) { nnFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(nn.to); nn.to = setTimeout(() => { if (nn.pending) nnFail('Sem resposta da Deriv', false); }, 25000);
}
/* trava anti-deadlock: sempre libera pending/owner/timeout; o gale e o stake voltam ao que eram antes da tentativa */
function nnFail(msg, hard) {
  clearTimeout(nn.to); const c = nn.cur, bought = !!(c && c.bought);
  nn.pending = false; owner = null; nn.cur = null; nn.lastOp = Date.now(); nn.fails++;
  if (c && !bought) { if (c.level === 0) nn.seq--; nn.lastStake = c.prevLast; }
  nn.status = msg;
  if (hard || bought || nn.fails >= 4) nnHalt(msg + (hard || bought ? ' · confira a operação e o saldo na Deriv' : ' · 4 falhas seguidas'));
  else nnEv('info', msg + ' · tentando de novo no próximo tick');
}
function nnProposal(m) {
  const c = nn.cur; if (!c) return false;
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price);
  if (pr > 0 && ask > 0) { const r = pr / ask - 1; if (r > .01 && r < 5) nn.payout[nnKey(c.plan)] = r; }   // aprende o payout real (usado no gale)
  return true;
}
function nnBought() { const c = nn.cur; if (!nn.pending || !c) return; c.bought = true; nn.fails = 0; clearTimeout(nn.to); nn.to = setTimeout(() => { if (nn.pending) nnFail('Sem resultado do contrato', true); }, 90000); }
function nnOnResult(won, profit, cc) {
  clearTimeout(nn.to); const cur = nn.cur || {}; nn.pending = false; owner = null; nn.lastOp = Date.now(); nn.fails = 0; profit = Number(profit) || 0;
  const paid = (cc && Number(cc.buy_price) > 0) ? Number(cc.buy_price) : (cur.stake || nn.lastStake);
  const lbl = ((cur.plan && cur.plan.label) || '?') + (cur.level ? ' · G' + cur.level : '');
  nn.pl = sgR(nn.pl + profit); nn.since = 0; nn.vloss = 0;
  nn.log.unshift({ n: cur.seq, t: nowT(), name: lbl, k: 0, stake: paid, p: profit }); nn.log = nn.log.slice(0, 60);
  if (won) {
    nn.st.w++; nn.st.sw++; nn.level = 0; nn.accLoss = 0; nn.lastStake = nnBase();
    nnEv('win', 'GANHOU', { amt: profit, name: 'Neural', lbl: (cur.plan && cur.plan.label) || '', stage: cur.level || 0 });
  } else {
    nn.st.l++; nn.accLoss = sgR(nn.accLoss + paid); nn.level++;
    if (nn.level > nn.cfg.gales) { nn.st.sl++; nnEv('loss', 'PERDEU a sequência · volta ao stake base', { amt: -paid, final: true }); nn.level = 0; nn.accLoss = 0; nn.lastStake = nnBase(); }
    else nnEv('loss', 'PERDEU · gale ' + nn.level + ' na próxima', { amt: -paid });
  }
  nn.cur = null; nn.status = (won ? 'WIN +' : 'LOSS ') + profit.toFixed(2) + ' · ' + (nn.level ? 'Gale ' + nn.level + ' na próxima' : 'aguardando próximo sinal');
  if (nn.cfg.tp > 0 && nn.pl >= nn.cfg.tp) nnHalt('Meta atingida: +$' + nn.pl.toFixed(2));
  else if (nn.cfg.sl > 0 && nn.pl <= -nn.cfg.sl) nnHalt('Stop loss atingido: $' + nn.pl.toFixed(2));
  sgSave();
}
function nnReset() { nn.auto = false; nn.pending = false; owner = owner === 'nn' ? null : owner; clearTimeout(nn.to); nn.cur = null; nn.level = 0; nn.accLoss = 0; nn.vloss = 0; nn.since = 0; nn.fails = 0; nn.halt = ''; nn.pl = 0; nn.lastStake = nnBase(); }
function nnView() {
  const c = nn.cfg, p = nn.disp, ready = !!(p && p.ready);
  return {
    cfg: c, auto: nn.auto, pending: nn.pending, busy: !nn.pending && anyPending(), halt: nn.halt, status: nn.status, ev: nn.ev.slice(-6), pl: nn.pl, st: nn.st, log: nn.log.slice(0, 40),
    level: nn.level, accLoss: nn.accLoss, vloss: nn.vloss, plan: p ? { label: p.label, prob: p.prob, ready } : null, nextStake: nnStakeNext(ready ? p : null),
    digits: nn.hist.slice(-20).map(x => ({ d: x.digit, l: ready ? !!p.isLoss(x.digit) : null })), n: nn.hist.length,
    arms: Object.values(nn.arms).map(a => ({ label: a.label, score: Number(a.score.toFixed(2)), tries: a.tries })),
    cur: nn.cur ? { label: nn.cur.plan.label, stake: nn.cur.stake, level: nn.cur.level } : null, bal: balance, strats: NN_STRATS,
  };
}
function nnAction(b) {
  const c = nn.cfg;
  switch (b.m) {
    case 'auto':
      if (nn.auto) { nn.auto = false; nn.status = 'Parado pelo usuário.'; nnEv('info', 'Neural parada'); break; }
      if (!authorized) { nnEv('info', 'Sem conexão com a Deriv'); break; }
      if (anyPending()) { nnEv('info', 'Aguarde a operação atual terminar'); break; }
      stopOthers('nn');
      nn.halt = ''; nn.level = 0; nn.accLoss = 0; nn.vloss = 0; nn.since = 0; nn.fails = 0; nn.lastStake = nnBase(); nn.auto = true;
      nn.status = 'Neural ligada em ' + c.sym + '. Coletando ticks…'; nnEv('info', 'Neural ligada · ' + c.sym); sgSub(); break;
    case 'stake': { const v = engNum(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'vN': { const v = Math.round(engNum(b.v)); if (isFinite(v)) { c.vN = Math.min(10, Math.max(0, v)); nn.vloss = 0; } break; }
    case 'gales': { const v = Math.round(engNum(b.v)); if (isFinite(v)) c.gales = Math.min(10, Math.max(0, v)); break; }
    case 'mult': { const v = engNum(b.v); if (isFinite(v)) c.mult = Math.min(10, Math.max(1, Math.round(v * 10) / 10)); break; }
    case 'seqN': { const v = Math.round(engNum(b.v)); if (isFinite(v)) c.seqN = Math.min(10, Math.max(2, v)); break; }
    case 'galeMode': if (['auto', 'auto0', 'fixed'].includes(b.v)) c.galeMode = b.v; break;
    case 'strat': if (NN_STRATS.some(s => s[0] === b.v)) { c.strat = b.v; nn.vloss = 0; nn.plan = null; nn.disp = null; } break;
    case 'sym': if (SYMBOLS.some(s => s.symbol === b.v)) { c.sym = b.v; nn.hist = []; nn.plan = null; nn.disp = null; nn.vloss = 0; nn.since = 0; nn.arms = nnNewArms(); sgSub(); } break;
    case 'tp': { const v = engNum(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = engNum(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'new':
      if (nn.pending) { nnEv('info', 'Aguarde a operação atual terminar'); break; }
      nn.pl = 0; nn.st = { w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0 }; nn.log = []; nn.seq = 0; nn.level = 0; nn.accLoss = 0; nn.vloss = 0; nn.halt = ''; nn.arms = nnNewArms(); nn.lastStake = nnBase();
      nn.status = 'Sessão zerada.'; nnEv('info', 'Nova sessão'); break;
  }
  sgSave();
}

/* =====================  PRECISÃO · PAR/ÍMPAR  =====================
   Prevê PAR ou ÍMPAR do último dígito do PRÓXIMO tick, com até 2 gales (DIGITEVEN / DIGITODD, 1 tick).
   - Analisa as 10 volatilidades ao mesmo tempo; cada uma roda ~86 estratégias/padrões em paralelo.
   - Cada estratégia é avaliada contra o dígito que realmente saiu (histórico de 500 ticks no início + ao vivo), por volatilidade.
   - Aba PESQUISA: ranking por volatilidade, com acerto total, recente, valor-p (corrigido p/ múltiplos testes) e
     acerto "pós-seleção" (amostra fora da amostra, a única medida que não sofre de viés de escolha).
   - Conta DEMO ou REAL (troca pelo mesmo mecanismo do painel). Uma operação por vez (owner 'pc'), anti-deadlock, stop/meta. */
const PC_FILE = path.join(DATA_DIR, 'precisao-lab.json');
let pcSaved = {}; try { pcSaved = JSON.parse(fs.readFileSync(PC_FILE, 'utf8')); } catch (e) {}
const PC_ST = [], pcAdd = (id, name, fam, f) => PC_ST.push({ id, name, fam, f });
const pcPar = x => (x % 2 === 0 ? 1 : 0);                       // 1 = PAR, 0 = ÍMPAR
const pcRunOf = (c, k) => { if (c.i < k - 1) return -1; const p = c.E(0); for (let j = 1; j < k; j++) if (c.E(j) !== p) return -1; return p; };
const pcZig = (c, k) => { if (c.i < k - 1) return false; for (let j = 0; j < k - 1; j++) if (c.E(j) === c.E(j + 1)) return false; return true; };
/* 1 · Frequência (janela) */
[5, 10, 20, 30, 50, 100].forEach(N => {
  pcAdd('maj' + N, 'Seguir maioria · últimos ' + N, 'Frequência', c => { if (c.i < N) return null; const e = c.ev(N); return e * 2 > N ? 1 : e * 2 < N ? 0 : null; });
  pcAdd('min' + N, 'Contra a maioria · últimos ' + N, 'Frequência', c => { if (c.i < N) return null; const e = c.ev(N); return e * 2 > N ? 0 : e * 2 < N ? 1 : null; });
});
/* 2 · Sequências */
[2, 3, 4, 5, 6, 7].forEach(k => pcAdd('rev' + k, 'Reversão após ' + k + ' iguais', 'Sequência', c => { const p = pcRunOf(c, k); return p < 0 ? null : 1 - p; }));
[2, 3, 4, 5].forEach(k => pcAdd('cont' + k, 'Continuação após ' + k + ' iguais', 'Sequência', c => { const p = pcRunOf(c, k); return p < 0 ? null : p; }));
/* 3 · Alternância */
[3, 4, 5, 6].forEach(k => pcAdd('zig' + k, 'Zigue-zague ' + k + ' · segue a alternância', 'Alternância', c => (pcZig(c, k) ? 1 - c.E(0) : null)));
[3, 4, 5].forEach(k => pcAdd('zigb' + k, 'Zigue-zague ' + k + ' · quebra a alternância', 'Alternância', c => (pcZig(c, k) ? c.E(0) : null)));
/* 4 · Último dígito e ciclos */
pcAdd('last_same', 'Repete a paridade do último', 'Ciclo', c => (c.i < 0 ? null : c.E(0)));
pcAdd('last_opp', 'Inverte a paridade do último', 'Ciclo', c => (c.i < 0 ? null : 1 - c.E(0)));
[2, 3, 4, 5, 7, 10].forEach(k => pcAdd('lag' + k, 'Mesma paridade de ' + k + ' ticks atrás', 'Ciclo', c => (c.i < k - 1 ? null : c.E(k - 1))));
[2, 3, 5].forEach(k => pcAdd('lagx' + k, 'Paridade oposta de ' + k + ' ticks atrás', 'Ciclo', c => (c.i < k - 1 ? null : 1 - c.E(k - 1))));
/* 5 · Desequilíbrio estatístico (z-score) */
[50, 100].forEach(N => [1, 1.5, 2].forEach(th => {
  const z = c => (c.ev(N) - N / 2) / Math.sqrt(N / 4), t = Math.round(th * 10);
  pcAdd('zrev' + N + '_' + t, 'Desequilíbrio ' + N + ' (≥' + th + 'σ) · reverte', 'Estatística', c => { if (c.i < N) return null; const v = z(c); return v >= th ? 0 : v <= -th ? 1 : null; });
  pcAdd('zfol' + N + '_' + t, 'Desequilíbrio ' + N + ' (≥' + th + 'σ) · segue', 'Estatística', c => { if (c.i < N) return null; const v = z(c); return v >= th ? 1 : v <= -th ? 0 : null; });
}));
/* 6 · Markov (aprende na própria volatilidade) */
[1, 2, 3, 4, 5, 6].forEach(k => pcAdd('mk' + k, 'Markov ordem ' + k + ' (aprende a sequência)', 'Markov', c => {
  if (c.i < k - 1) return null; let code = 0; for (let j = 0; j < k; j++) code |= c.E(j) << j;
  const t = c.mk['o' + k], a = t[code * 2], b = t[code * 2 + 1]; if (a + b < 12 || a === b) return null; return b > a ? 1 : 0;
}));
pcAdd('dg1', 'Dígito → paridade seguinte (ordem 1)', 'Markov', c => { if (c.i < 0) return null; const t = c.mk.d1, k = c.D(0) * 2, a = t[k], b = t[k + 1]; return a + b < 15 || a === b ? null : b > a ? 1 : 0; });
pcAdd('dg2', 'Par de dígitos → paridade seguinte (ordem 2)', 'Markov', c => { if (c.i < 1) return null; const t = c.mk.d2, k = (c.D(0) * 10 + c.D(1)) * 2, a = t[k], b = t[k + 1]; return a + b < 8 || a === b ? null : b > a ? 1 : 0; });
/* 7 · Aritmética dos últimos dígitos */
pcAdd('sum2', 'Paridade da soma dos 2 últimos', 'Aritmética', c => (c.i < 1 ? null : pcPar(c.D(0) + c.D(1))));
pcAdd('sum2x', 'Oposto da soma dos 2 últimos', 'Aritmética', c => (c.i < 1 ? null : 1 - pcPar(c.D(0) + c.D(1))));
pcAdd('sum3', 'Paridade da soma dos 3 últimos', 'Aritmética', c => (c.i < 2 ? null : pcPar(c.D(0) + c.D(1) + c.D(2))));
pcAdd('sum3x', 'Oposto da soma dos 3 últimos', 'Aritmética', c => (c.i < 2 ? null : 1 - pcPar(c.D(0) + c.D(1) + c.D(2))));
pcAdd('prod2', 'Paridade do produto dos 2 últimos', 'Aritmética', c => (c.i < 1 ? null : pcPar(c.D(0) * c.D(1))));
pcAdd('prod2x', 'Oposto do produto dos 2 últimos', 'Aritmética', c => (c.i < 1 ? null : 1 - pcPar(c.D(0) * c.D(1))));
/* 8 · Dígitos (frequência por dígito, atraso, padrões) */
[50, 100].forEach(N => {
  pcAdd('modo' + N, 'Paridade do dígito mais frequente · ' + N, 'Dígitos', c => { if (c.i < N) return null; const f = c.dig(N); let m = 0; for (let d = 1; d < 10; d++) if (f[d] > f[m]) m = d; return pcPar(m); });
  pcAdd('raro' + N, 'Paridade do dígito menos frequente · ' + N, 'Dígitos', c => { if (c.i < N) return null; const f = c.dig(N); let m = 0; for (let d = 1; d < 10; d++) if (f[d] < f[m]) m = d; return pcPar(m); });
});
pcAdd('atraso', 'Paridade do dígito mais atrasado (100)', 'Dígitos', c => {
  if (c.i < 99) return null; const seen = new Array(10).fill(100); for (let j = 99; j >= 0; j--) seen[c.D(j)] = j;
  let m = 0; for (let d = 1; d < 10; d++) if (seen[d] > seen[m]) m = d; return pcPar(m);
});
pcAdd('asc3', '3 dígitos subindo → PAR', 'Dígitos', c => (c.i < 2 ? null : c.D(0) > c.D(1) && c.D(1) > c.D(2) ? 1 : null));
pcAdd('desc3', '3 dígitos descendo → ÍMPAR', 'Dígitos', c => (c.i < 2 ? null : c.D(0) < c.D(1) && c.D(1) < c.D(2) ? 0 : null));
pcAdd('rep2o', 'Dígito repetido → inverte a paridade', 'Dígitos', c => (c.i < 1 ? null : c.D(0) === c.D(1) ? 1 - c.E(0) : null));
pcAdd('rep2s', 'Dígito repetido → mantém a paridade', 'Dígitos', c => (c.i < 1 ? null : c.D(0) === c.D(1) ? c.E(0) : null));
pcAdd('med10a', 'Média dos 10 últimos alta → ÍMPAR', 'Dígitos', c => { if (c.i < 9) return null; let s = 0; for (let j = 0; j < 10; j++) s += c.D(j); return s > 45 ? 0 : s < 45 ? 1 : null; });
pcAdd('med10b', 'Média dos 10 últimos alta → PAR', 'Dígitos', c => { if (c.i < 9) return null; let s = 0; for (let j = 0; j < 10; j++) s += c.D(j); return s > 45 ? 1 : s < 45 ? 0 : null; });
/* 9 · Média móvel exponencial da paridade */
[.1, .2, .3].forEach(a => {
  const ema = c => { let v = .5; for (let j = 59; j >= 0; j--) v += a * (c.E(j) - v); return v; }, t = Math.round(a * 10);
  pcAdd('emaf' + t, 'Média móvel exp. ' + a + ' · segue', 'Média móvel', c => { if (c.i < 59) return null; const v = ema(c); return v > .54 ? 1 : v < .46 ? 0 : null; });
  pcAdd('emac' + t, 'Média móvel exp. ' + a + ' · contra', 'Média móvel', c => { if (c.i < 59) return null; const v = ema(c); return v > .54 ? 0 : v < .46 ? 1 : null; });
});
const PC_BASE = PC_ST.length;
/* 10 · Meta-estratégias (votam em cima das demais, por volatilidade) */
pcAdd('meta_all', 'Meta · votação geral (saldo ≥ 5)', 'Meta', null);
pcAdd('meta_top5', 'Meta · 5 melhores do momento', 'Meta', null);
pcAdd('meta_hot', 'Meta · estratégias quentes (≥56% nas últimas 50)', 'Meta', null);
const PC_IDX = {}; PC_ST.forEach((s, i) => PC_IDX[s.id] = i);
const PC_M = { all: PC_IDX.meta_all, top5: PC_IDX.meta_top5, hot: PC_IDX.meta_hot };

/* ----- estado ----- */
const pc = Object.assign(engMk('pc', { stake: .35, gales: 2, galeMode: 'auto', mult: 2.1, src: 'auto', rigor: 'rec', minN: 100, votes: 1, galeSame: false, tp: 5, sl: 15, sel: {} }, []),
  { collect: pcSaved.collect !== false, since: Number(pcSaved.since) || Date.now(), s: {}, level: 0, accLoss: 0, lastStake: .35, payRatio: .95, seqSym: '', lastSave: 0, status: 'Escolha a conta, ajuste a configuração e clique em Ligar.' });
(function pcClamp() {
  const c = pc.cfg, n = (v, lo, hi, d) => { v = Number(v); return Number.isFinite(v) ? Math.min(hi, Math.max(lo, v)) : d; };
  c.stake = n(c.stake, .35, 100, .35); c.gales = Math.round(n(c.gales, 0, 10, 2)); c.mult = n(c.mult, 1, 10, 2.1); c.minN = Math.round(n(c.minN, 30, 400, 100)); c.votes = Math.round(n(c.votes, 1, 5, 1));
  c.tp = n(c.tp, 0, 10000, 5); c.sl = n(c.sl, 0, 10000, 15); if (!['auto', 'auto0', 'fixed'].includes(c.galeMode)) c.galeMode = 'auto';
  if (!['auto', 'sel', 'top2'].includes(c.src)) c.src = 'auto'; if (!['rec', 'sig'].includes(c.rigor)) c.rigor = 'rec'; c.galeSame = !!c.galeSame; if (!c.sel || typeof c.sel !== 'object') c.sel = {};
})();
const pcEv = (t, x, e) => engEv(pc, 'precisao', t, x, e);
function pcHalt(r) { pc.status = r; engHalt(pc, 'precisao', r); }
function pcMkTables() { const t = { d1: new Int32Array(20), d2: new Int32Array(200) }; for (let k = 1; k <= 6; k++) t['o' + k] = new Int32Array((1 << k) * 2); return t; }
function pcMkSym(sym) {
  const st = { arr: [], pred: null, stat: [], lastT: Number(pcSaved.lastT && pcSaved.lastT[sym]) || 0, ready: false, buf: [], mk: pcMkTables() };
  const c = { i: -1, dc: {}, mk: st.mk, E: k => st.arr[c.i - k].p, D: k => st.arr[c.i - k].d, ev: N => st.arr[c.i].c - st.arr[c.i - N].c,
    dig: N => c.dc[N] || (c.dc[N] = (() => { const f = new Int32Array(10); for (let j = 0; j < N; j++) f[st.arr[c.i - j].d]++; return f; })()) };
  st.ctx = c;
  PC_ST.forEach((x, idx) => { const sv = pcSaved.stats && pcSaved.stats[sym + '|' + x.id]; if (sv) st.stat[idx] = { n: Number(sv[0]) || 0, w: Number(sv[1]) || 0, r: String(sv[2] || '').slice(-100) }; });
  return st;
}
SYMBOLS.forEach(S => { pc.s[S.symbol] = pcMkSym(S.symbol); });

/* ----- estatística ----- */
const pcOnes = (r, last) => { let k = 0; for (let i = Math.max(0, r.length - last); i < r.length; i++) if (r.charCodeAt(i) === 49) k++; return k; };
const pcSh = (w, n) => (w + 15) / (n + 30);                                   // acerto encolhido para 50% (amostras pequenas pesam menos)
const pcScore = s => .6 * pcSh(pcOnes(s.r, 100), s.r.length) + .4 * pcSh(s.w, s.n);
function pcPval(w, n) {                                                        // cauda superior, binomial vs 50% (aprox. normal)
  if (n < 30) return 1; const z = (w - .5 - n / 2) / Math.sqrt(n / 4), t = 1 / (1 + .2316419 * Math.abs(z)), d = .3989423 * Math.exp(-z * z / 2);
  const tail = d * t * (.3193815 + t * (-.3565638 + t * (1.781478 + t * (-1.821256 + t * 1.330274)))); return z > 0 ? tail : 1 - tail;
}
const pcBE = () => 1 / (1 + pc.payRatio), pcThr = () => .05 / (PC_ST.length * SYMBOLS.length);   // Bonferroni sobre todos os testes
function pcRecord(st, idx, won) { const s = st.stat[idx] || (st.stat[idx] = { n: 0, w: 0, r: '' }); s.n++; if (won) s.w++; s.r = (s.r + (won ? '1' : '0')).slice(-100); }

/* ----- motor de leitura (por tick) ----- */
function pcTrain(st, it) {
  const arr = st.arr, n = arr.length; if (!n) return;
  for (let k = 1; k <= 6 && n >= k; k++) { let code = 0; for (let j = 0; j < k; j++) code |= arr[n - 1 - j].p << j; const t = st.mk['o' + k], a = code * 2; t[a + it.p]++; if (t[a] + t[a + 1] > 400) { t[a] >>= 1; t[a + 1] >>= 1; } }
  let t = st.mk.d1, a = arr[n - 1].d * 2; t[a + it.p]++; if (t[a] + t[a + 1] > 400) { t[a] >>= 1; t[a + 1] >>= 1; }
  if (n >= 2) { t = st.mk.d2; a = (arr[n - 1].d * 10 + arr[n - 2].d) * 2; t[a + it.p]++; if (t[a] + t[a + 1] > 200) { t[a] >>= 1; t[a + 1] >>= 1; } }
}
function pcPredictAll(st) {
  const c = st.ctx, P = new Int8Array(PC_ST.length).fill(-1);
  for (let idx = 0; idx < PC_BASE; idx++) { let r = null; try { r = PC_ST[idx].f(c); } catch (e) { r = null; } P[idx] = r === null || r === undefined ? -1 : r; }
  let ev = 0, od = 0; for (let i = 0; i < PC_BASE; i++) { if (P[i] === 1) ev++; else if (P[i] === 0) od++; }
  P[PC_M.all] = Math.abs(ev - od) >= 5 ? (ev > od ? 1 : 0) : -1;
  const rec = []; for (let idx = 0; idx < PC_BASE; idx++) { const s = st.stat[idx]; if (P[idx] < 0 || !s || s.r.length < 50) continue; rec.push({ idx, h: pcOnes(s.r, 50) / Math.min(50, s.r.length) }); }
  rec.sort((a, b) => b.h - a.h);
  const vote = list => { let e = 0, o = 0; list.forEach(x => (P[x.idx] === 1 ? e++ : o++)); return list.length < 3 || e === o ? -1 : e > o ? 1 : 0; };
  P[PC_M.top5] = vote(rec.slice(0, 5)); P[PC_M.hot] = vote(rec.filter(x => x.h >= .56));
  return P;
}
function pcStep(sym, it, rec) {
  const st = pc.s[sym], arr = st.arr, c = st.ctx;
  if (rec && st.pred) for (let idx = 0; idx < PC_ST.length; idx++) { const p = st.pred[idx]; if (p >= 0) pcRecord(st, idx, p === it.p); }   // 1) corrige as previsões do tick anterior
  pcTrain(st, it);                                                                                                                       // 2) Markov aprende
  it.c = (arr.length ? arr[arr.length - 1].c : 0) + it.p; arr.push(it); if (arr.length > 700) arr.splice(0, 100);                       // 3) registra o tick
  c.i = arr.length - 1; c.dc = {}; st.pred = pcPredictAll(st);                                                                          // 4) prevê o próximo
}
function pcMkItem(q, pip, t) { const d = Number(q.toFixed(pip).slice(-1)); return { d, q, p: pcPar(d), t }; }
function pcHistory(sym, prices, times, pip) {
  const st = pc.s[sym]; if (!st || !Array.isArray(times) || times.length !== prices.length) return;
  const items = prices.map((p, j) => pcMkItem(Number(p), pip, Number(times[j]))); if (items.some(x => !x.t || !Number.isFinite(x.q))) return;
  const base = st.lastT, buf = st.buf.slice(), lastH = items.length ? items[items.length - 1].t : 0;
  st.arr = []; st.mk = pcMkTables(); st.ctx.mk = st.mk; st.ctx.i = -1; st.pred = null;
  items.forEach(it => pcStep(sym, it, it.t > base));
  buf.filter(x => x.t > lastH).forEach(it => pcStep(sym, it, it.t > base));
  st.lastT = Math.max(base, lastH, ...buf.map(x => x.t)); st.ready = true; st.buf = [];
}
function pcTick(sym, dg, q, ep, pip) {
  const st = pc.s[sym]; if (!st || !pc.collect) return;
  const it = { d: dg, q, p: pcPar(dg), t: Number(ep) || Math.floor(Date.now() / 1000) };
  if (!st.ready) { st.buf.push(it); if (st.buf.length > 300) st.buf.shift(); return; }
  if (it.t <= st.lastT) return;
  pcStep(sym, it, true); st.lastT = it.t;
  if (pc.auto && !pc.pending && !pc.halt) pcScan(sym);
}
function pcPersist(force) {
  const now = Date.now(); if (!force && now - pc.lastSave < 30000) return; pc.lastSave = now;
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true }); const stats = {}, lastT = {};
    SYMBOLS.forEach(S => { const st = pc.s[S.symbol]; lastT[S.symbol] = st.lastT; PC_ST.forEach((x, idx) => { const s = st.stat[idx]; if (s && s.n) stats[S.symbol + '|' + x.id] = [s.n, s.w, s.r]; }); });
    fs.writeFileSync(PC_FILE, JSON.stringify({ collect: pc.collect, since: pc.since, lastT, stats }));
  } catch (e) { log('[precisao] falha ao salvar laboratório:', e.message); }
}

/* ----- seleção de sinal ----- */
/* TOP 2: as 2 melhores combinações (estratégia × volatilidade) de TODAS as volatilidades, por score.
   Recalculado sozinho a cada 5 s com os ticks que vão chegando (o ranking se atualiza sem ação do usuário). */
function pcTop2() {
  const now = Date.now(); if (pc.top2 && (now - (pc.top2At || 0) < 5000 || pc.level > 0 || pc.pending)) return pc.top2;   // congela durante operação/gale em andamento
  const c = pc.cfg, rows = [];
  SYMBOLS.forEach(S => { const st = pc.s[S.symbol]; if (!st || !st.stat) return;
    PC_ST.forEach((x, idx) => { const s = st.stat[idx]; if (!s || s.n < c.minN) return; const key = S.symbol + '|' + x.id; if ((pc.bad[key] || 0) > now) return;
      rows.push({ key, sym: S.symbol, id: x.id, name: x.name, score: pcScore(s), hit: s.w / s.n, n: s.n }); }); });
  rows.sort((a, b) => b.score - a.score);
  /* histerese: um desafiante só tira o lugar de quem já está no Top 2 se superar por mais de 1,5 ponto de score (evita ficar trocando por ruído) */
  const prev = pc.top2Keys || new Set(), fin = rows.filter(r => prev.has(r.key)).slice(0, 2);
  for (const ch of rows) { if (fin.includes(ch)) continue;
    if (fin.length < 2) { fin.push(ch); fin.sort((a, b) => b.score - a.score); continue; }
    if (ch.score > fin[fin.length - 1].score + .015) { fin[fin.length - 1] = ch; fin.sort((a, b) => b.score - a.score); } else break; }
  pc.top2 = fin; pc.top2At = now; pc.top2Keys = new Set(fin.map(r => r.key));
  return pc.top2;
}
function pcCands(sym) {
  const st = pc.s[sym], c = pc.cfg, out = []; if (!st || !st.pred) return out;
  const be = pcBE(), thr = pcThr(), now = Date.now();
  for (let idx = 0; idx < PC_ST.length; idx++) {
    const p = st.pred[idx]; if (p < 0) continue; const s = st.stat[idx]; if (!s || s.n < c.minN) continue;
    const key = sym + '|' + PC_ST[idx].id;
    if (c.src === 'sel' && !c.sel[key]) continue; if (c.src === 'top2' && !(pcTop2(), pc.top2Keys.has(key))) continue; if ((pc.bad[key] || 0) > now) continue;
    const hit = s.w / s.n, pv = pcPval(s.w, s.n);
    if (c.rigor === 'sig' && !(hit > be && pv < thr)) continue;
    out.push({ sym, idx, id: PC_ST[idx].id, p, score: pcScore(s), hit, n: s.n, pv });
  }
  return out.sort((a, b) => b.score - a.score);
}
function pcPick() {
  const c = pc.cfg; let best = null;
  for (const S of SYMBOLS) {
    if (pc.level > 0 && c.galeSame && pc.seqSym && S.symbol !== pc.seqSym) continue;
    const list = pcCands(S.symbol); if (!list.length) continue;
    const top = list[0], agree = list.slice(0, 5).filter(x => x.p === top.p).length; if (agree < c.votes) continue;
    if (!best || top.score > best.score) best = Object.assign({}, top, { votes: agree });
  }
  return best;
}
const pcBase = () => Math.max(.35, pc.cfg.stake);
function pcStakeNext() {
  const base = pcBase(); if (pc.level === 0) return sgR(base);
  const pay = Math.max(.05, pc.payRatio), up = x => Math.ceil(x * 100 - 1e-9) / 100; let s;
  if (pc.cfg.galeMode === 'fixed') s = pc.lastStake * Math.max(1, pc.cfg.mult); else if (pc.cfg.galeMode === 'auto0') s = up(pc.accLoss / pay); else s = up((pc.accLoss + base) / pay);
  return Math.max(.35, sgR(s));
}
function pcScan(sym) {
  if (!pc.auto || pc.pending || pc.halt || anyPending() || !authorized || !ws || ws.readyState !== 1) return;
  if (Date.now() - pc.lastOp < 1500) return;
  const best = pcPick();
  if (!best) { pc.status = pc.cfg.src === 'sel' && !Object.keys(pc.cfg.sel).length ? 'Nenhuma estratégia selecionada na aba Pesquisa.' : pc.cfg.src === 'top2' ? 'Top 2: aguardando sinal das 2 melhores estratégias (' + (pcTop2().map(r => r.sym + ' · ' + r.name).join(' | ') || 'ainda sem amostra mínima') + ')' : 'Analisando 10 volatilidades · nenhum sinal passa nos filtros agora.'; return; }
  const nm = PC_ST[best.idx].name;
  if (best.sym !== sym) { pc.status = 'Melhor sinal: ' + best.sym + ' · ' + nm + ' → aguardando o próximo tick dele'; return; }   // só entra com a previsão "fresca" do tick que acabou de sair
  pcEnter(best);
}
function pcEnter(best) {
  const c = pc.cfg;
  if (c.tp > 0 && pc.pl >= c.tp) return pcHalt('Meta atingida: +$' + pc.pl.toFixed(2));
  if (c.sl > 0 && pc.pl <= -c.sl) return pcHalt('Stop loss atingido: $' + pc.pl.toFixed(2));
  const stake = pcStakeNext();
  if (c.sl > 0 && pc.pl - stake < -c.sl) return pcHalt('Parado: o próximo stake ($' + stake.toFixed(2) + ') ultrapassaria o stop loss');
  if (stake > balance) return pcHalt('Saldo insuficiente ($' + stake.toFixed(2) + ')');
  if (pc.level === 0) { pc.seq++; pc.seqSym = best.sym; }
  const nm = PC_ST[best.idx].name, lbl = best.p === 1 ? 'PAR' : 'ÍMPAR';
  pc.pending = true; owner = 'pc'; pc.lastOp = Date.now();
  pc.cur = { sym: best.sym, sid: best.id, name: nm, p: best.p, lbl, stake, level: pc.level, seq: pc.seq, bought: false, prevLast: pc.lastStake, score: best.score };
  pc.lastStake = stake;
  pc.status = 'Entrando: ' + lbl + ' em ' + best.sym + ' · $' + stake.toFixed(2) + (pc.level ? ' · Gale ' + pc.level : '') + ' · ' + nm;
  pcEv(pc.level === 0 ? 'signal' : 'gale', (pc.level === 0 ? 'ENTRADA' : 'GALE ' + pc.level) + ' · ' + lbl + ' · ' + best.sym + ' · ' + nm, { name: 'Precisão', lbl, stake, stage: pc.level });
  const req = { proposal: 1, amount: stake, basis: 'stake', contract_type: best.p === 1 ? 'DIGITEVEN' : 'DIGITODD', currency, duration: 1, duration_unit: 't', underlying_symbol: best.sym, passthrough: { pc: 1 } };
  try { ws.send(JSON.stringify(req)); } catch (x) { pcFail('Falha ao enviar a ordem', false); return; }
  clearTimeout(pc.to); pc.to = setTimeout(() => { if (pc.pending) pcFail('Sem resposta da Deriv', false); }, 25000);
}
function pcFail(msg, hard) {
  clearTimeout(pc.to); const c = pc.cur, bought = !!(c && c.bought);
  pc.pending = false; owner = null; pc.cur = null; pc.lastOp = Date.now(); pc.fails++;
  if (c && !bought) { if (c.level === 0) pc.seq--; pc.lastStake = c.prevLast; }
  pc.status = msg;
  if (hard || bought || pc.fails >= 4) pcHalt(msg + (hard || bought ? ' · confira a operação e o saldo na Deriv' : ' · 4 falhas seguidas')); else pcEv('info', msg + ' · tentando de novo');
}
function pcProposal(m) {
  const c = pc.cur; if (!c) return false;
  const pr = Number(m.proposal.payout), ask = Number(m.proposal.ask_price);
  if (pr > 0 && ask > 0) { const r = pr / ask - 1; if (r > .5 && r < 1.2) pc.payRatio = r; }
  if (!(ask > 0) || ask > c.stake * 1.02 + .01) { pcFail('Preço da proposta diferente do stake', false); return false; }
  return true;
}
function pcBought() { const c = pc.cur; if (!pc.pending || !c) return; c.bought = true; pc.fails = 0; clearTimeout(pc.to); pc.to = setTimeout(() => { if (pc.pending) pcFail('Sem resultado do contrato', true); }, 90000); }
function pcOnResult(won, profit, cc) {
  clearTimeout(pc.to); const cur = pc.cur || {}; pc.pending = false; owner = null; pc.lastOp = Date.now(); pc.fails = 0; profit = Number(profit) || 0;
  const paid = cc && Number(cc.buy_price) > 0 ? Number(cc.buy_price) : cur.stake || pc.lastStake;
  const lbl = (cur.lbl || '?') + ' ' + (cur.sym || '') + (cur.level ? ' · G' + cur.level : '');
  pc.pl = sgR(pc.pl + profit);
  pc.log.unshift({ n: cur.seq, t: nowT(), name: lbl + ' · ' + (cur.name || ''), k: 0, stake: paid, p: profit }); pc.log = pc.log.slice(0, 60);
  if (won) { pc.st.w++; pc.st.sw++; pc.level = 0; pc.accLoss = 0; pc.seqSym = ''; pc.lastStake = pcBase(); pcEv('win', 'GANHOU', { amt: profit, name: 'Precisão', lbl: cur.lbl || '', stage: cur.level || 0 }); }
  else {
    pc.st.l++; pc.accLoss = sgR(pc.accLoss + paid); pc.level++;
    if (pc.level > pc.cfg.gales) { pc.st.sl++; pcEv('loss', 'PERDEU a sequência · volta ao stake base', { amt: -paid, final: true }); pc.level = 0; pc.accLoss = 0; pc.seqSym = ''; pc.lastStake = pcBase(); }
    else pcEv('loss', 'PERDEU · gale ' + pc.level + ' no próximo sinal', { amt: -paid });
  }
  pc.cur = null; pc.status = (won ? 'WIN +' : 'LOSS ') + profit.toFixed(2) + ' · ' + (pc.level ? 'Gale ' + pc.level + ' no próximo sinal' : 'aguardando próximo sinal');
  if (pc.cfg.tp > 0 && pc.pl >= pc.cfg.tp) pcHalt('Meta atingida: +$' + pc.pl.toFixed(2)); else if (pc.cfg.sl > 0 && pc.pl <= -pc.cfg.sl) pcHalt('Stop loss atingido: $' + pc.pl.toFixed(2));
  sgSave();
}
function pcReset() { pc.auto = false; pc.pending = false; owner = owner === 'pc' ? null : owner; clearTimeout(pc.to); pc.cur = null; pc.level = 0; pc.accLoss = 0; pc.fails = 0; pc.halt = ''; pc.pl = 0; pc.seqSym = ''; pc.lastStake = pcBase(); }

/* ----- visões para o painel ----- */
function pcEdge() {
  const be = pcBE(), thr = pcThr(); let sig = 0, bestP = 1, bestKey = '', tests = 0;
  SYMBOLS.forEach(S => { const st = pc.s[S.symbol]; PC_ST.forEach((x, idx) => { const s = st.stat[idx]; if (!s || s.n < 100) return; tests++; const pv = pcPval(s.w, s.n); if (s.w / s.n > be && pv < thr) sig++; if (s.w / s.n > .5 && pv < bestP) { bestP = pv; bestKey = S.symbol + ' · ' + x.name; } }); });
  return { sig, bestP, bestKey, tests, be, thr, M: PC_ST.length * SYMBOLS.length };
}
function pcView() {
  const c = pc.cfg, radar = SYMBOLS.map(S => {
    const st = pc.s[S.symbol], list = pcCands(S.symbol), top = list[0]; let ev = 0, od = 0;
    if (st && st.pred) for (let i = 0; i < PC_BASE; i++) { const p = st.pred[i]; if (p === 1) ev++; else if (p === 0) od++; }
    return { s: S.symbol, name: S.name, n: st ? st.arr.length : 0, ready: !!(st && st.ready), last: st ? st.arr.slice(-10).map(x => x.d) : [], ev, od,
      best: top ? { name: PC_ST[top.idx].name, p: top.p, score: top.score, hit: top.hit, n: top.n, votes: list.slice(0, 5).filter(x => x.p === top.p).length } : null };
  });
  return { cfg: c, auto: pc.auto, pending: pc.pending, busy: !pc.pending && anyPending(), halt: pc.halt, status: pc.status, ev: pc.ev.slice(-6), pl: pc.pl, st: pc.st, log: pc.log.slice(0, 40),
    level: pc.level, accLoss: pc.accLoss, nextStake: pcStakeNext(), cur: pc.cur ? { label: pc.cur.lbl + ' ' + pc.cur.sym, stake: pc.cur.stake, level: pc.cur.level, name: pc.cur.name } : null,
    bal: balance, acc: accType, payRatio: pc.payRatio, radar, top2: pcTop2().map(r => ({ sym: r.sym, name: r.name, score: r.score, hit: r.hit, n: r.n })), nStrat: PC_ST.length, selN: Object.keys(c.sel).length, edge: pcEdge(), since: pc.since };
}
function pcResearch() {
  const be = pcBE(), thr = pcThr(), names = {}; PC_ST.forEach(x => names[x.id] = [x.name, x.fam]);
  const bySym = SYMBOLS.map(S => {
    const st = pc.s[S.symbol], rows = [];
    PC_ST.forEach((x, idx) => {
      const s = st.stat[idx], key = S.symbol + '|' + x.id, sl = pc.cfg.sel[key]; if (!s || s.n < 30) { if (!sl) return; }
      const n = s ? s.n : 0, w = s ? s.w : 0, hit = n ? w / n : 0, rl = s ? s.r.length : 0, rh = rl ? pcOnes(s.r, 100) / rl : 0;
      let aft = ''; if (sl) { const n1 = n - (sl.n0 || 0), w1 = w - (sl.w0 || 0); aft = n1 > 0 ? (w1 / n1 * 100).toFixed(1) + '% (' + n1 + ')' : 'aguardando'; }
      rows.push({ id: x.id, n, hit, rn: rl, rh, p: pcPval(w, n), sig: hit > be && pcPval(w, n) < thr, now: st.pred ? st.pred[idx] : -1, score: s ? pcScore(s) : 0, aft });
    });
    rows.sort((a, b) => b.score - a.score);
    const top = rows.slice(0, 8), extra = rows.slice(8).filter(r => pc.cfg.sel[S.symbol + '|' + r.id]);
    return { s: S.symbol, name: S.name, ticks: st.arr.length, ready: st.ready, rows: top.concat(extra) };
  });
  return { names, be, thr, M: PC_ST.length * SYMBOLS.length, edge: pcEdge(), selN: Object.keys(pc.cfg.sel).length, src: pc.cfg.src, bySym, since: pc.since };
}
function pcAction(b) {
  const c = pc.cfg, num = engNum;
  switch (b.m) {
    case 'auto':
      if (pc.auto) { pc.auto = false; pc.status = 'Parado pelo usuário.'; pcEv('info', 'Precisão parada'); break; }
      if (!authorized) { pcEv('info', 'Sem conexão com a Deriv'); break; }
      if (anyPending()) { pcEv('info', 'Aguarde a operação atual terminar'); break; }
      if (accType === 'real' && b.ok !== true) { pcEv('info', 'Conta REAL: confirmação necessária no painel'); break; }
      if (c.src === 'sel' && !Object.keys(c.sel).length) { pcEv('info', 'Selecione estratégias na aba Pesquisa ou use a fonte Automático'); break; }
      stopOthers('pc'); pc.halt = ''; pc.level = 0; pc.accLoss = 0; pc.fails = 0; pc.seqSym = ''; pc.lastStake = pcBase(); pc.lastOp = 0; pc.auto = true;
      pc.status = 'Precisão ligada (' + accType.toUpperCase() + '). Analisando as 10 volatilidades…'; pcEv('info', 'Precisão ligada · conta ' + accType.toUpperCase()); sgSub(); break;
    case 'stake': { const v = num(b.v); if (isFinite(v)) c.stake = Math.min(100, Math.max(.35, sgR(v))); break; }
    case 'gales': { const v = Math.round(num(b.v)); if (isFinite(v)) c.gales = Math.min(10, Math.max(0, v)); break; }
    case 'mult': { const v = num(b.v); if (isFinite(v)) c.mult = Math.min(10, Math.max(1, Math.round(v * 10) / 10)); break; }
    case 'galeMode': if (['auto', 'auto0', 'fixed'].includes(b.v)) c.galeMode = b.v; break;
    case 'galeSame': c.galeSame = b.v === true || b.v === 'true'; break;
    case 'src': if (['auto', 'sel', 'top2'].includes(b.v)) { c.src = b.v; pc.top2At = 0; } break;
    case 'rigor': if (['rec', 'sig'].includes(b.v)) c.rigor = b.v; break;
    case 'minN': { const v = Math.round(num(b.v)); if (isFinite(v)) c.minN = Math.min(400, Math.max(30, v)); break; }
    case 'votes': { const v = Math.round(num(b.v)); if (isFinite(v)) c.votes = Math.min(5, Math.max(1, v)); break; }
    case 'tp': { const v = num(b.v); if (isFinite(v)) c.tp = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sl': { const v = num(b.v); if (isFinite(v)) c.sl = Math.min(10000, Math.max(0, sgR(v))); break; }
    case 'sel': {
      const [sy, id] = String(b.k || '').split('|'), st = pc.s[sy]; if (!st || !(id in PC_IDX)) break;
      const key = sy + '|' + id; if (c.sel[key]) delete c.sel[key]; else { const s = st.stat[PC_IDX[id]] || { n: 0, w: 0 }; c.sel[key] = { n0: s.n, w0: s.w, t: Date.now() }; } break;
    }
    case 'selTop': {
      const k = Math.min(8, Math.max(1, Math.round(num(b.v)) || 3)); c.sel = {};
      SYMBOLS.forEach(S => { const st = pc.s[S.symbol], rows = []; PC_ST.forEach((x, idx) => { const s = st.stat[idx]; if (s && s.n >= 100) rows.push({ id: x.id, s, sc: pcScore(s) }); });
        rows.sort((a, b) => b.sc - a.sc).slice(0, k).forEach(r => { c.sel[S.symbol + '|' + r.id] = { n0: r.s.n, w0: r.s.w, t: Date.now() }; }); }); break;
    }
    case 'selClear': c.sel = {}; if (c.src === 'sel') c.src = 'auto'; break;
    case 'new':
      if (pc.pending) { pcEv('info', 'Aguarde a operação atual terminar'); break; }
      pc.pl = 0; pc.st = { w: 0, l: 0, sw: 0, sl: 0, vw: 0, vl: 0 }; pc.log = []; pc.seq = 0; pc.level = 0; pc.accLoss = 0; pc.halt = ''; pc.seqSym = ''; pc.lastStake = pcBase(); pc.status = 'Sessão zerada.'; pcEv('info', 'Nova sessão'); break;
    case 'labReset':
      if (b.ok !== true || pc.pending) break; SYMBOLS.forEach(S => { pc.s[S.symbol].stat = []; }); pc.since = Date.now(); c.sel = {}; pc.lastSave = 0; pcPersist(true); pc.status = 'Laboratório zerado.'; break;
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
    sock.__subs = new Set(); sock.__hist = new Set(); sock.__histMx = new Set(); sock.__histRn = new Set(); sock.__histPt = new Set(); sock.__histAi = new Set(); sock.__histSn = new Set(); sock.__histPc = new Set(); ai.d = {}; ai.ts = {}; sg.d = {}; sg.p = {}; mx.d = {}; mx.ts = {}; rn.d = {}; rn.ts = {}; rn.vp = []; pt.d = {}; pt.ts = {};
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
    if (rn.pending) rnFail('Conexão caiu durante a operação', true);
    if (pt.pending) ptFail('Conexão caiu durante a operação', true);
    if (ai.pending) aiFail('Conexão caiu durante a operação', true);
    if (nn.pending) nnFail('Conexão caiu durante a operação', true);
    if (pc.pending) pcFail('Conexão caiu durante a operação', true);
    if (sniper.pending) sniperFail('Conexão caiu durante operação Sniper');
    ai.thinking = false;
    scheduleReconnect();
  });
}
function sgSub() {
  if (!ws || ws.readyState !== 1 || !authorized) return;
  SYMBOLS.forEach(s => {
    const y = s.symbol, a = sg.syms[y], m = mx.cfg.syms[y], r = rn.cfg.syms[y], p = pt.cfg.syms[y], q = ai.cfg.syms[y], nz = nn.cfg.sym === y, pq = pc.collect;
    // O Sniper coleta ticks em todos os índices habilitados, sem enviar ordens.
    if (!a && !m && !r && !p && !q && !nz && !pq && !sniper.enabled) return;
    if (!ws.__subs.has(y)) { ws.__subs.add(y); ws.send(JSON.stringify({ ticks: y, subscribe: 1 })); }
    if (a && !ws.__hist.has(y)) { ws.__hist.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 300, end: 'latest', style: 'ticks', passthrough: { sg: 1 } })); }
    if (m && !ws.__histMx.has(y)) { ws.__histMx.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 300, end: 'latest', style: 'ticks', passthrough: { mx: 1 } })); }
    if (r && !ws.__histRn.has(y)) { ws.__histRn.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 120, end: 'latest', style: 'ticks', passthrough: { rn: 1 } })); }
    if (p && !ws.__histPt.has(y)) { ws.__histPt.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 120, end: 'latest', style: 'ticks', passthrough: { pt: 1 } })); }
    if (q && !ws.__histAi.has(y)) { ws.__histAi.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 120, end: 'latest', style: 'ticks', passthrough: { ai: 1 } })); }
    if (pq && !ws.__histPc.has(y)) { ws.__histPc.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 500, end: 'latest', style: 'ticks', passthrough: { pc: 1 } })); }
    if (sniper.enabled && !ws.__histSn.has(y)) { ws.__histSn.add(y); ws.send(JSON.stringify({ ticks_history: y, count: 300, end: 'latest', style: 'ticks', passthrough: { sn: 1 } })); }
  });
}
function onMsg(sock, raw) {
  let m; try { m = JSON.parse(raw); } catch (e) { return; }
  if (m.error) {
    const ord = m.msg_type === 'proposal' || m.msg_type === 'buy', em = m.error.message || 'Erro na ordem';
    const ptErr = ord || !m.msg_type || !!(m.echo_req && m.echo_req.passthrough && m.echo_req.passthrough.pt);   // erro sem msg_type também destrava
    if (ptErr && owner === 'pt' && pt.pending && pt.cur && !pt.cur.bought) {
      log('[cacador] ERRO Deriv:', JSON.stringify(m.error), '| req:', JSON.stringify(m.echo_req || {}));
      ptFail(em, false);
    }
    else if (ord && owner === 'rn' && rn.pending) rnFail(em, false);
    else if (ord && owner === 'ai' && ai.pending) aiFail(em, false);
    else if (ord && owner === 'nn' && nn.pending) nnFail(em, false);
    else if (ord && owner === 'pc' && pc.pending) pcFail(em, false);
    else if (ord && owner === 'mx' && mx.pending) mxFail(em, false);
    else if (ord && sgPending) sgFail(lastTrade && lastTrade.sig, em);
    else log('Deriv:', m.msg_type || '', m.error.message || '');
    return;
  }
  switch (m.msg_type) {
    case 'tick': {
      const t = m.tick; if (!t) break;
      const sym = t.symbol || t.underlying_symbol, q = Number(t.quote), pip = t.pip_size !== undefined ? t.pip_size : 2;
      const dg = Number(q.toFixed(pip).slice(-1)); sniperTick(sym, q, pip); sniperPersist(); sgTick(sym, dg, q); mxTick(sym, dg); rnTick(sym, dg); ptTick(sym, dg); aiTick(sym, dg); nnTick(sym, dg); pcTick(sym, dg, q, t.epoch, pip); break;
    }
    case 'balance': if (m.balance && m.balance.balance !== undefined) { balance = Number(m.balance.balance); if (m.balance.currency) currency = m.balance.currency; } break;
    case 'history': {
      const pth = m.echo_req && m.echo_req.passthrough; if (!pth || !m.history) break;
      const sym = m.echo_req.ticks_history, pip = m.pip_size || 2, pr = m.history.prices.map(Number);
      if (pth.sg) {
        sg.d[sym] = (sg.d[sym] || []).concat(pr.map(q => Number(q.toFixed(pip).slice(-1))).reverse()).slice(0, 500);
        sg.p[sym] = pr.slice(-40).concat(sg.p[sym] || []).slice(-40);
      }
      if (pth.mx) mx.d[sym] = pr.map(q => Number(q.toFixed(pip).slice(-1))).concat(mx.d[sym] || []).slice(-300);
      if (pth.rn) rn.d[sym] = pr.map(q => Number(q.toFixed(pip).slice(-1))).concat(rn.d[sym] || []).slice(-120);   // cronológico: antigo → recente
      if (pth.ai) { ai.d[sym] = pr.map(q => Number(q.toFixed(pip).slice(-1))).concat(ai.d[sym] || []).slice(0, 150); }
      if (pth.pt) pt.d[sym] = pr.map(q => Number(q.toFixed(pip).slice(-1))).concat(pt.d[sym] || []).slice(-120);
      if (pth.pc) pcHistory(sym, pr, m.history.times, pip);
      if (pth.sn) sniper.data[sym] = pr.slice(-300).map(q => ({ q, d: Number(q.toFixed(pip).slice(-1)) }));
      break;
    }
    case 'buy':
      if (m.buy) { if (owner === 'sn' && sniper.pending) sniperBought(m); else if (owner === 'pt' && pt.pending) ptBought(); else if (owner === 'rn' && rn.pending) rnBought(); else if (owner === 'ai' && ai.pending) aiBought(); else if (owner === 'nn' && nn.pending) nnBought(); else if (owner === 'pc' && pc.pending) pcBought(); }
      break;
    case 'proposal':
      if (m.proposal) {
        const go = () => sock.send(JSON.stringify({ buy: m.proposal.id, price: m.proposal.ask_price, subscribe: 1 }));
        if (owner === 'pt' && pt.pending) { if (ptProposal(m)) { log('[cacador] buy enviado:', m.proposal.id); go(); } }
        else if (owner === 'rn' && rn.pending) { if (rnProposal(m)) go(); }
        else if (owner === 'sn' && sniper.pending) { if (sniperProposal(m)) sock.send(JSON.stringify({ buy:m.proposal.id, price:m.proposal.ask_price, subscribe:1, passthrough:{sn:1} })); }
        else if (owner === 'ai' && ai.pending) { if (aiProposal(m)) go(); }
        else if (owner === 'nn' && nn.pending) { if (nnProposal(m)) go(); }
        else if (owner === 'pc' && pc.pending) { if (pcProposal(m)) go(); }
        else if (owner === 'mx' && mx.pending) { mxLearn(m); go(); }
        else if (sgPending) go();
      } break;
    case 'proposal_open_contract': {
      const c = m.proposal_open_contract;
      if (c && (c.status === 'sold' || c.is_sold)) {
        const won = Number(c.profit) > 0;
        if (owner === 'sn' && sniper.pending) sniperOnResult(c);
        else if (owner === 'pt' && pt.pending) ptOnResult(won, c.profit, c);
        else if (owner === 'rn' && rn.pending) rnOnResult(won, c.profit, c);
        else if (owner === 'ai' && ai.pending) aiOnResult(won, c.profit, c);
        else if (owner === 'nn' && nn.pending) nnOnResult(won, c.profit, c);
        else if (owner === 'pc' && pc.pending) pcOnResult(won, c.profit, c);
        else if (owner === 'mx' && mx.pending) mxOnResult(won, c.profit, c);
        else if (sgPending) sgOnResult(won, c.profit, c);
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
    if (url === '/api/state' && req.method === 'GET') { if (!authed(req)) return send(res, 401, { error: 'login' }); return send(res, 200, snapshot((req.url || '').includes('r=1'))); }
    if (url === '/api/do' && req.method === 'POST') {
      if (!authed(req)) return send(res, 401, { error: 'login' });
      doAction(await readBody(req)); return send(res, 200, snapshot(true));
    }
    res.writeHead(404); res.end('not found');
  } catch (e) { log('Erro HTTP:', e.message); try { send(res, 500, { error: 'erro' }); } catch (x) {} }
}).listen(PORT, () => log('Painel ouvindo na porta', PORT, '· conta', accType));

setInterval(sgLoop, 1000);
setInterval(sniperPersist, 30000);
setInterval(() => pcPersist(true), 30000);
for (const sg_ of ['SIGTERM', 'SIGINT']) process.on(sg_, () => { try { pcPersist(true); } catch (e) {} process.exit(0); });
connect();
process.on('unhandledRejection', e => log('unhandledRejection', e && e.message));
process.on('uncaughtException', e => log('uncaughtException', e && e.message));

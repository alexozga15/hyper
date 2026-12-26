'use strict';

const venueIds = ['copybot-v6-binance','copybot-v6-mainnet'];
const v6State = {period:'24h', series:'equity', serial:0};
const venueName = x => x === 'binance' ? 'Binance' : x === 'hyperliquid' ? 'Hyperliquid' : x === 'bybit' ? 'Bybit' : '—';
const localTime = ms => ms ? new Date(ms).toLocaleString('uk-UA',{dateStyle:'short',timeStyle:'medium'}) : '—';
const utcTime = ms => ms ? new Date(ms).toISOString().replace('T',' ').slice(0,19) : '—';
const numeric = value => value == null || value === '' || !Number.isFinite(Number(value)) ? null : Number(value);
const nfmt = (value, digits=2) => numeric(value) === null ? '—' :
  numeric(value).toLocaleString('uk-UA',{maximumFractionDigits:digits});
const usd = value => numeric(value) === null ? '—' : '$'+numeric(value).toLocaleString('en-US',{minimumFractionDigits:2,maximumFractionDigits:2});
const pct = value => numeric(value) === null ? '—' : nfmt(value)+'%';
const multiple = value => numeric(value) === null ? '—' : nfmt(value)+'×';
const signedUsd = value => numeric(value) === null ? '—' : (value<0?'−':value>0?'+':'')+usd(Math.abs(value));
const pnlNode = (v, suffix) => el('span',signedUsd(v)+(suffix==null?'':' · '+pct(suffix)),
                                  v>0?'positive':v<0?'negative':undefined);
const sumKnown = values => values.length && values.every(v=>numeric(v)!==null) ? values.reduce((a,v)=>a+Number(v),0) : null;

const mirrorLabels = {
  COPIED:'Скопійовано', below_minimum_order:'Менше мін. ордера', two_sided_spread_too_wide:'Широкий спред',
  outside_matched_market_scope:'Поза ринками', outside_scope:'Поза ринками', routed_to_hyperliquid:'На Hyperliquid',
  outside_leader_top_k:'Поза топом лідера', below_min_leader_fraction:'Мала частка лідера',
  binance_adverse_funding:'Несприятливий funding', deadband:'Мала зміна', worse_entry:'Гірший вхід',
  own_exit_same_side_latch:'Вхід заблоковано', pending_evaluation:'Очікує перевірки',
  netted_or_below_lot:'Нетто 0 / до лота', below_lot:'До лота', partially_filled:'Частково',
  holding:'Holding', paused:'Paused', target_unavailable:'Ціль недоступна', 'no_retry':'Очікує підтвердження',
  cooldown:'Інтервал між ордерами', book_unavailable_or_stale:'Стакан застарів', gross_risk_cap:'Ліміт ризику'
};
function chip(value, tone) { return el('span',value,'tag'+(tone?' '+tone:'')); }
function venueChip(x) { return chip(venueName(x).toUpperCase(),x); }
function mirrorChip(code) {
  const x = chip(mirrorLabels[code] || code || '—',code==='COPIED'?'positive':code==='own_exit_same_side_latch'?'warning':'');
  if (code) x.title=code;
  return x;
}
function age(ms) {
  if (!ms) return '—';
  const s = Math.max(0,Math.floor((Date.now()-ms)/1000));
  return s<60 ? s+' с тому' : s<3600 ? Math.floor(s/60)+' хв тому' : Math.floor(s/3600)+' год тому';
}
function liveStatus(x) {
  if (!x || x.status==='unavailable') return 'unavailable';
  if (x.status==='paused') return 'paused';
  if (x.status==='holding' || x.status==='waiting_confirmation' || x.dataComplete===false) return 'holding';
  return 'observing';
}
function statusChip(x) { const status=liveStatus(x); return chip(status.toUpperCase(),status); }

function renderSummary(live) {
  const metrics = live.map(x=>x.metrics || {});
  const equity = sumKnown(metrics.map(m=>m.equityUsd)), day = sumKnown(metrics.map(m=>m.netPnl24hUsd));
  const baseline = equity!=null && day!=null ? equity-day : null;
  const gross = sumKnown(metrics.map(m=>m.grossExposureUsd));
  const hl = live.find(x=>x.id===venueIds[1]);
  const freshAge = staticMode ? 240_000 : 90_000;
  const sync = live.length===2 && live.every(x=>x.engineFreshness?.state==='fresh' && x.dataFreshness?.state==='fresh'
        && x.engineFreshness?.atMs && Date.now()-x.engineFreshness.atMs < freshAge && liveStatus(x)==='observing');
  const times = live.map(x=>x.engineFreshness?.atMs).filter(Boolean);
  const strip = el('div',undefined,'summary-grid');
  function fact(label, value, note) {
    const box=el('div',undefined,'summary-cell');
    box.append(el('span',label,'kpi-label'));
    const strong=el('strong'); strong.append(value instanceof Node?value:document.createTextNode(value));box.append(strong);
    if(note) box.append(note instanceof Node?note:el('small',note));
    strip.append(box);
  }
  fact('Live Equity',usd(equity));
  fact('PnL · 24 год',pnlNode(day, baseline>0?day/baseline*100:null));
  fact('Net PnL від старту',pnlNode(sumKnown(metrics.map(m=>m.netPnlUsd))));
  fact('Gross Exposure',usd(gross),multiple(equity>0 && gross!=null ? gross/equity : null));
  fact('Комісії',usd(sumKnown(metrics.map(m=>m.feesUsd))),
       hl?.metrics?.builderFeeZero===true ? chip('HL Builder Fee: $0.00','positive') : null);
  fact('Синхронізація',chip(sync?'SYNCED':'ПЕРЕВІРКА',sync?'positive':'warning'),
       times.length===live.length && times.length ? age(Math.min(...times)) : '—');
  return strip;
}

function section(title, content, classification='panel') {
  const node=el('article',undefined,classification);node.append(el('h2',title),content);return node;
}
function table(headers, rows, empty) {
  if(!rows.length) return el('p',empty,'empty');
  const wrap=el('div',undefined,'scroll');
  wrap.tabIndex=0;
  const t=el('table'), head=el('thead'), tr=el('tr');
  for(const name of headers) {const th=el('th',name);th.scope='col';tr.append(th);}
  head.append(tr);
  const body=el('tbody');
  for(const cells of rows) {
    const row=el('tr');
    for(const value of cells) {
      const cell=el('td');
      cell.append(value instanceof Node ? value : document.createTextNode(value ?? '—'));
      row.append(cell);
    }
    body.append(row);
  }
  t.append(head,body);wrap.append(t);return wrap;
}
function positionsTable(live, combined) {
  const rows=live.flatMap(x=>(x.portfolioPositions || []).map(p=>({p,x})));
  return table(['Актив',...(combined?['Біржа']:[]),'Сторона','Розмір','Номінал','Вхід','Mark','uPnL','Маржа / плече'],
    rows.map(({p,x})=>{
      const side=p.side || (Number(p.quantity)>0?'LONG':'SHORT');
      const basis=(numeric(p.entryPrice) || 0)*Math.abs(Number(p.quantity));
      const change=basis>0 && numeric(p.unrealizedPnlUsd)!=null?Number(p.unrealizedPnlUsd)/basis*100:null;
      const leverage=numeric(p.selectedLeverage ?? p.leverage ?? p.effectiveLeverage);
      return [p.coin,...(combined?[venueChip(x.venue)]:[]),chip(side,side==='LONG'?'positive':'negative'),
        nfmt(Math.abs(Number(p.quantity)),8),usd(p.notionalUsd),nfmt(p.entryPrice,8),nfmt(p.markPrice,8),
        pnlNode(p.unrealizedPnlUsd,change),[p.marginMode,multiple(leverage)].filter(s=>s && s!=='—').join(' ') || '—'];
    }), 'Відкритих позицій немає.');
}

function chartPanel(id) {
  const panel=el('article',undefined,'panel chart-panel'), head=el('div',undefined,'panel-heading');
  const canvas=el('div',undefined,'chart-canvas'), controls=el('div',undefined,'chart-controls');
  const buttons=[];
  head.append(el('h2','Крива капіталу'),controls);panel.append(head,canvas);
  async function draw() {
    buttons.forEach(([key,value,node])=>node.setAttribute('aria-pressed',String(v6State[key]===value)));
    const serial=++v6State.serial;
    try {
      const payload=await monitorHistory(id,v6State.period);
      if (serial===v6State.serial && panel.isConnected) drawChart(canvas,payload,v6State.series);
    } catch (_) {
      if (serial===v6State.serial && panel.isConnected) canvas.replaceChildren(el('p','Історія тимчасово недоступна.','empty'));
    }
  }
  for(const [key, choices] of [
    ['period',[['24h','24 год'],['7d','7 днів'],['all','Весь час']]],
    ['series',[['equity','Equity'],['drawdown','Drawdown']]],
  ]) {
    const toggle=el('div',undefined,'segmented');
    for(const [value,name] of choices) {
      const button=el('button',name);
      button.type='button';
      buttons.push([key,value,button]);toggle.append(button);
      button.addEventListener('click',()=>{v6State[key]=value;draw();});
    }
    controls.append(toggle);
  }
  draw();
  return panel;
}
function drawChart(container, payload, mode) {
  const points=payload.points || [];
  const values=points.map((p,i)=>numeric(mode==='drawdown'?payload.drawdowns?.[i] ?? null:p[1]));
  const valid=values.filter(v=>v!==null);
  if(!points.length || !valid.length) {
    container.replaceChildren(el('p','За цей період немає зіставних точок equity.','empty'));
    return;
  }
  const ns='http://www.w3.org/2000/svg';
  function make(name, attrs, content) {
    const item=document.createElementNS(ns,name);
    for(const [key,value] of Object.entries(attrs)) item.setAttribute(key,value);
    if(content!==undefined) item.textContent=content;
    return item;
  }
  const lo=Math.min(...valid), hi=Math.max(...valid);
  const pad=Math.max((hi-lo)*.12,.025);
  const first=points[0][0], last=points.at(-1)[0], duration=Math.max(last-first,1);
  const left=65,right=790,top=18,bottom=210;
  const x=at=>left+(at-first)*((right-left)/duration);
  const y=value=>bottom-(value-lo+pad)/(hi-lo+2*pad)*(bottom-top);
  const svg=make('svg',{viewBox:'0 0 808 244',role:'img','aria-label':mode==='drawdown'?'Графік Drawdown':'Графік Equity',tabindex:'0'});
  for(let i=0;i<5;i++){
    const tick=lo-pad+(hi-lo+2*pad)*i/4, py=y(tick);
    svg.append(make('line',{x1:left,x2:right,y1:py,y2:py,class:'chart-grid'}),
               make('text',{x:left-9,y:py+4,'text-anchor':'end',class:'chart-label'},mode==='drawdown'?pct(tick):nfmt(tick)));
  }
  const coords=points.map((p,i)=>values[i]===null?null:[x(p[0]),y(values[i])]);
  let path='';
  coords.forEach((v,i)=>{if(v) path+=(i && coords[i-1]?'L':'M')+v.join(',')+' ';});
  svg.append(make('path',{d:path,class:'chart-line '+mode,fill:'none'}));
  svg.append(make('text',{x:left,y:236,class:'chart-label'},new Date(first).toLocaleDateString('uk-UA')));
  if(last!==first) svg.append(make('text',{x:right,y:236,'text-anchor':'end',class:'chart-label'},new Date(last).toLocaleDateString('uk-UA')));
  const cross=make('line',{x1:0,x2:0,y1:top,y2:bottom,class:'chart-crosshair',visibility:'hidden'});
  const dot=make('circle',{r:4,class:'chart-point',visibility:'hidden'});
  svg.append(cross,dot);
  const readout=el('output',undefined,'chart-readout');
  let active=coords.length-1;
  while(active>0 && !coords[active]) active--;
  function show(index) {
    const loc=coords[index];
    if(!loc) return;
    active=index;
    cross.setAttribute('x1',loc[0]);cross.setAttribute('x2',loc[0]);cross.setAttribute('visibility','visible');
    dot.setAttribute('cx',loc[0]);dot.setAttribute('cy',loc[1]);dot.setAttribute('visibility','visible');
    const [when, equity, pnl]=points[index];
    readout.textContent=[localTime(when),usd(equity),signedUsd(pnl),pct(payload.drawdowns?.[index])].join(' · ');
  }
  function pointer(event) {
    const matrix=svg.getScreenCTM();
    if(!matrix) return;
    const point=svg.createSVGPoint();
    point.x=event.clientX;point.y=event.clientY;
    const px=point.matrixTransform(matrix.inverse()).x;
    const time=first+Math.max(0,Math.min(1,(px-left)/(right-left)))*duration;
    let best=-1;
    for(let i=0;i<points.length;i++) {
      if(!coords[i]) continue;
      if(best<0 || Math.abs(points[i][0]-time)<Math.abs(points[best][0]-time)) best=i;
    }
    if(best>=0) show(best);
  }
  svg.addEventListener('pointermove',pointer);
  svg.addEventListener('pointerdown',pointer);
  svg.addEventListener('keydown',event=>{
    if(event.key!=='ArrowLeft' && event.key!=='ArrowRight') return;
    event.preventDefault();
    const step=event.key==='ArrowLeft'?-1:1;
    let next=active+step;
    while(next>=0 && next<points.length && !coords[next]) next+=step;
    if(next>=0 && next<points.length) show(next);
  });
  container.replaceChildren(svg,readout);show(active);
}

function venuePanel(x) {
  if(!x || x.status==='unavailable') return section(venueName(x?.venue),el('p','Знімок біржі недоступний.','notice danger'));
  const root=el('div');
  const m=x.metrics || {}, details=el('div',undefined,'metrics'), label=el('div',undefined,'panel-heading');
  const name=[venueChip(x.venue),statusChip(x)];
  label.append(el('h2',venueName(x.venue)),el('div',undefined,'venue-status'));
  label.lastChild.append(...name);
  const stats = [['Equity',usd(m.equityUsd)],[x.venue==='binance'?'Вільні USDT':'Вільна маржа',usd(m.freeUsd)],
                 ['Робочий бюджет',usd(m.effectiveBudgetUsdc ?? m.budgetUsd)],
                 ['Ефективне плече',multiple(m.effectiveLeverage)],['MaxDD',pct(m.maxDrawdownPct)],
                 ['Виконано / відхилено',(m.filled ?? '—')+' / '+(m.rejected ?? '—')]];
  if(x.venue==='binance') stats.push(['BNB Fee Reserve',m.bnbFeeReserve == null?'—':nfmt(m.bnbFeeReserve,8)+' BNB'],['Copy Multiplier',multiple(m.copyMultiplier)]);
  if(x.venue==='hyperliquid') stats.push(['Builder Fee',m.builderFeeZero===true?'$0.00':usd(m.builderFeeUsd)]);
  stats.forEach(([title,value])=>metric(details,title,value));
  const top=el('article',undefined,'panel');top.append(label,details);
  if(x.reason && (liveStatus(x)!=='observing' || x.dataComplete===false)) {
    top.append(el('p',[x.reason,x.detail].filter(Boolean).join(' · '),'notice'));
  }
  root.append(top,chartPanel(x.id),section('Відкриті позиції',positionsTable([x],false)));
  const orders=table(['Час UTC','Актив','Дія','Сторона','К-сть','Ціна','Номінал','Комісія','Builder Fee','Closed PnL','Статус'],
    (x.trades || []).map(t=>[utcTime(t.atMs),t.coin,t.action,t.side,nfmt(t.quantity || t.requestedQuantity,8),nfmt(t.price,8),
      usd(t.notionalUsd),nfmt(t.feeUsd,6),nfmt(t.builderFeeUsd,6),pnlNode(t.closedPnlUsd),t.status]),'Немає записів.');
  root.append(section('Ордери й виконання',orders));
  const health=table(['Час UTC','Подія','Деталі'],(x.health || []).map(e=>[utcTime(e.atMs),e.kind,
    [e.detail || e.reason,e.cycles==null?null:e.cycles+' циклів',e.key,e.coin].filter(Boolean).join(' · ') || '—']),'Немає подій.');
  root.append(section('Стан і події',health));
  return root;
}

function leadersPanel(live) {
  const newest=new Map();
  for(const x of live) for(const lead of x.leaders || []) {
    const key=String(lead.address || '').toLowerCase();
    if(!key) continue;
    if(!newest.has(key) || (lead.stateTimeMs || 0)>(newest.get(key).stateTimeMs || 0)) newest.set(key,lead);
  }
  const root=el('div'), cards=el('div',undefined,'leader-grid');
  const maps=live.map(x=>[x.venue,new Map((x.coinMirrorStatus || []).map(p=>[p.coin,p.status]))]);
  for(const lead of newest.values()) {
    const heading=el('div',undefined,'panel-heading'), copy=el('button','Копіювати');
    copy.type='button';
    copy.addEventListener('click',async ()=>{
      try { await navigator.clipboard.writeText(lead.address);copy.textContent='Скопійовано'; }
      catch (_) { copy.textContent='Виділіть адресу'; }
    });
    heading.append(el('code',lead.address),copy);
    const card=el('article',undefined,'panel leader-card'), metrics=el('div',undefined,'metrics');
    metric(metrics,'Total AV',usd(lead.totalPortfolioUsd));metric(metrics,'Gross Exposure',usd(lead.grossExposureUsd));
    card.append(heading,metrics,el('p','AV '+localTime(lead.valuationAtMs)+' · позицій '+(lead.openPositionCount ?? 0),'meta'));
    cards.append(card);
    const rows=(lead.positions || []).map(p=>[p.coin,chip(p.side,p.side==='LONG'?'positive':'negative'),usd(p.notionalUsd),
      pct(p.pctOfAv),nfmt(p.entryPrice,8),pnlNode(p.unrealizedPnlUsd),...maps.map(([,m])=>mirrorChip(m.get(p.coin)))]);
    card.append(table(['Актив','Сторона','Номінал','% AV','Вхід','uPnL',...maps.map(([v])=>venueName(v))],rows,
        'Відкритих позицій немає.'));
  }
  if(!newest.size) root.append(el('p','Очікуємо свіжі знімки лідерів.','empty'));
  root.append(cards);return root;
}

function researchPanel(research, scope, onScopeChange) {
  const root=el('div');
  if(!research || research.available===false) {
    root.append(section('Аналітика (4–6)',el('p','Дані Shadow Copybot ще формуються — оновіть за хвилину.','empty')));
    return root;
  }
  const bar=el('div',undefined,'panel-heading');
  const title=el('h2','Аналітика ефективності та пошук edge');
  const switcher=el('div',undefined,'tabs');
  [['combined','Зведений'],['binance','Binance'],['hyperliquid','Hyperliquid']].forEach(([id,lbl])=>{
    const b=el('button',lbl);
    b.type='button';
    b.setAttribute('aria-pressed',String(id===scope));
    b.addEventListener('click',()=>onScopeChange(id));
    switcher.append(b);
  });
  bar.append(title,switcher);
  const meta=el('p','Старт збору: '+localTime(research.startedAtMs)+' · Днів: '+nfmt(research.daysElapsed,2)+' / '+(research.checkpointDays || 30)+' ('+pct(research.checkpointProgressPct)+') · Оновлено: '+localTime(research.updatedAtMs),'meta');
  const headCard=el('article',undefined,'panel');
  headCard.append(bar,meta);
  root.append(headCard);

  const copyChip = c => {
    if(!c || c.score==null) return '—';
    const conf = c.confidence==='high'?'HIGH':c.confidence==='medium'?'MED':'LOW';
    const tone = c.confidence==='high'?'positive':c.confidence==='medium'?'warning':'';
    const box = el('span');
    box.append(document.createTextNode(nfmt(c.score,1)+' '), chip(conf, tone));
    return box;
  };
  const ratioPair = (ann, raw) => {
    if(ann==null && raw==null) return '—';
    const a = ann==null ? '—' : nfmt(ann,2);
    return raw==null ? a : a+' ('+nfmt(raw,2)+')';
  };

  // 4. Leader Performance Attribution + Leave-One-Out
  const la=(research.leaderAttribution || {})[scope] || {};
  const leaderRows=(la.leaders || []).map(r=>{
    const ep = r.closedEpisodes ?? r.closedTrades ?? 0;
    const part = r.partialCloses ?? 0;
    const epTxt = String(ep) + (part>0 ? ' ('+part+' частк.)' : '');
    return [
      el('code',r.shortLeader || r.leader),
      pnlNode(r.netPnlUsd),
      r.winRatePct==null?'—':pct(r.winRatePct),
      r.profitFactor==null?'—':nfmt(r.profitFactor,2),
      r.mddPct==null?'—':pct(r.mddPct),
      r.copyEfficiencyPct==null?'—':pct(r.copyEfficiencyPct),
      r.avgEdgeBps==null?'—':nfmt(r.avgEdgeBps,1)+' bps',
      epTxt,
      copyChip(r.copyability),
    ];
  });
  const rec=la.reconciliation || {};
  const attrWrap=el('div');
  const unattrCnt=rec.unattributedOrders ?? 0;
  const recovCnt=rec.recoveredOrders ?? 0;
  attrWrap.append(
    el('p','Покриття атрибуції: '+(rec.attributedOrders ?? 0)+' / '+(rec.totalFilledOrders ?? 0)+' ордерів ('+(rec.coveragePct==null?'—':pct(rec.coveragePct))+')'+(recovCnt>0?' · відновлено: '+recovCnt:'')+(unattrCnt>0?' · Неатрибутовано: '+unattrCnt:''),'meta'),
    table(['Лідер','Net PnL','Win rate','PF','MDD','Copy eff.','Edge','Епізоди','Copyability'],leaderRows,'Немає даних атрибуції.')
  );
  const sloo=la.shadowLeaveOneOut || [];
  const hloo=la.leaveOneOut || [];
  if(sloo.length) {
    const slooRows=sloo.map(r=>[
      el('code',r.shortLeader),
      r.daysElapsed==null?'—':nfmt(r.daysElapsed,2)+' дн.'+(r.windowMatched?' ✓':''),
      r.baselineReturnPct==null?'—':pct(r.baselineReturnPct),
      r.withoutLeaderReturnPct==null?'—':pct(r.withoutLeaderReturnPct),
      pnlNode(r.deltaNetPnlUsd),
      r.withoutLeaderMddPct==null?'—':pct(r.withoutLeaderMddPct),
      chip(r.deltaNetPnlUsd>0.01?'Без нього краще':r.deltaNetPnlUsd<-0.01?'Додає edge':'Нейтрально',r.deltaNetPnlUsd>0.01?'negative':r.deltaNetPnlUsd<-0.01?'positive':''),
    ]);
    attrWrap.append(
      el('h3','Leave-One-Out (Shadow портфель · синхронізоване вікно)'),
      table(['Виключений лідер','Вікно','Baseline %','Без лідера %','Δ Net PnL','MDD без лідера','Вплив'],slooRows,'Немає даних.')
    );
  }
  if(hloo.length) {
    const hlooRows=hloo.map(r=>[
      el('code',r.shortLeader),
      pnlNode(r.actualPortfolioNetPnlUsd),
      pnlNode(r.withoutLeaderNetPnlUsd),
      pnlNode(r.deltaNetPnlUsd),
      r.withoutLeaderMddPct==null?'—':pct(r.withoutLeaderMddPct),
      chip(r.impact==='hurts'?'Без нього краще':r.impact==='helps'?'Додає edge':'Нейтрально',r.impact==='hurts'?'negative':r.impact==='helps'?'positive':''),
    ]);
    attrWrap.append(
      el('h3','Leave-One-Out (Історичний)'),
      table(['Виключений лідер','Портфель PnL','Без лідера PnL','Δ Net PnL','MDD без лідера','Вплив'],hlooRows,'Немає даних.')
    );
  }
  root.append(section('4. Leader Performance Attribution',attrWrap));

  // 5. Shadow Copybot A-N
  const shadowList = (research.shadowCopybot || {})[scope] || [];
  const anyPrelim = shadowList.some(s=>s.metricsPreliminary===true);
  const shadowWrap = el('div');
  if(anyPrelim) {
    shadowWrap.append(el('p','У дужках для Sortino / Calmar показано неануалізовані значення (Preliminary до 30 повних днів).','meta'));
  }
  const shadowRows=shadowList.map(s=>[
    chip(s.code,s.code==='A'?'positive':''),
    s.name,
    pnlNode(s.netPnlUsd),
    s.netReturnPct==null?'—':pct(s.netReturnPct),
    s.mddPct==null?'—':pct(s.mddPct),
    ratioPair(s.sortino, s.rawSortino),
    ratioPair(s.calmar, s.rawCalmar),
    usd(s.turnoverUsd)+' ('+nfmt(s.turnoverMultiple,2)+'×)',
    String(s.episodes ?? 0)+' ('+(s.openPositions ?? 0)+' відкр.)',
    s.winRatePct==null?'—':pct(s.winRatePct),
    usd(s.feesUsd)+' / '+pnlNode(s.fundingUsd).textContent,
  ]);
  shadowWrap.append(table(
    ['Код','Стратегія','Net PnL','Net Return','MDD','Sortino (raw)','Calmar (raw)','Turnover','Епізоди','Win rate','Комісії / Funding'],
    shadowRows,'Стратегії ще не прораховано.'
  ));
  root.append(section('5. Shadow Copybot — пошук edge (A–N)',shadowWrap));

  // 6. Cloned Experiments Comparison (Venue Split v2, Conflicts K/L, Venue Top-K M/N)
  const expList = (research.experimentComparison || {})[scope] || [];
  if(expList.length) {
    const expRows = expList.map(e=>{
      let invNode = '—';
      if(e.unchangedVenue && e.invariantOk!=null) {
        invNode = chip((e.invariantOk?'✓ ':'⚠ ')+venueName(e.unchangedVenue)+': '+signedUsd(e.unchangedVenueDiffUsd), e.invariantOk?'positive':'negative');
      }
      return [
        chip(e.experimentCode || e.experimentId, 'positive'),
        e.experimentName + (e.clonedFromBaseline?' · cloned':''),
        e.baselineName || e.baselineId,
        (e.experimentReturnPct==null?'—':pct(e.experimentReturnPct))+' vs '+(e.baselineReturnPct==null?'—':pct(e.baselineReturnPct)),
        pnlNode(e.deltaNetPnlUsd),
        (e.experimentMddPct==null?'—':pct(e.experimentMddPct))+' vs '+(e.baselineMddPct==null?'—':pct(e.baselineMddPct)),
        String(e.experimentOpenPositions ?? 0)+' / '+String(e.baselineOpenPositions ?? 0),
        e.daysElapsed==null?'—':nfmt(e.daysElapsed,2)+' дн.',
        invNode,
      ];
    });
    root.append(section('6. Клоновані експерименти (Venue Split v2, Конфлікти, Venue Top-K)',table(
      ['Код','Експеримент','База','Return (Експ vs База)','Δ Net PnL','MDD (Експ vs База)','Позиції','Вікно','Інваріант'],
      expRows,'Порівняння експериментів ще формується.'
    )));
  }

  // 7. Portfolio Conflicts Analytics
  const ca = (research.conflictAnalytics || {})[scope];
  if(ca) {
    const confWrap = el('div');
    const cMetrics = el('div', undefined, 'metrics');
    metric(cMetrics, 'Активні конфлікти', String(ca.conflictCount ?? 0));
    metric(cMetrics, 'Взаємно погашено', usd(ca.cancelledExposureUsd)+' ('+pct(ca.cancelledPct)+')');
    metric(cMetrics, 'Частка конфліктних тіків', pct(ca.conflictRatePct));
    metric(cMetrics, 'Середнє погашення', pct(ca.avgCancelledPct));
    confWrap.append(cMetrics);
    const cRows = (ca.currentConflicts || []).map(c=>[
      c.coin,
      usd(c.longGrossUsd)+' ('+(c.longLeaders || []).join(', ')+')',
      usd(c.shortGrossUsd)+' ('+(c.shortLeaders || []).join(', ')+')',
      pnlNode(c.nettedUsd),
      usd(c.cancelledUsd)+' ('+pct(c.cancelledPct)+')',
    ]);
    confWrap.append(table(
      ['Актив','LONG експозиція','SHORT експозиція','Нетто ціль','Погашено (%)'],
      cRows,'Зараз протилежних сигналів між лідерами немає.'
    ));
    root.append(section('7. Конфлікти між лідерами (Portfolio Conflicts)', confWrap));
  }

  // 8. Shadow Bench (Virtual Reserve Traders + Copyability Score)
  const benchList = (research.shadowBench || {})[scope] || [];
  if(benchList.length) {
    const bRows = benchList.map(b=>[
      el('code', b.shortLeader || b.address),
      usd(b.equityUsd),
      pnlNode(b.netPnlUsd),
      b.netReturnPct==null?'—':pct(b.netReturnPct),
      b.mddPct==null?'—':pct(b.mddPct),
      String(b.openPositions ?? 0)+' відкр. / '+String(b.closedEpisodes ?? 0)+' закр.',
      b.winRatePct==null?'—':pct(b.winRatePct),
      b.daysElapsed==null?'—':nfmt(b.daysElapsed,2)+' дн.',
      copyChip(b.copyability),
    ]);
    root.append(section('8. Shadow Bench — віртуальний резерв і Copyability Score',table(
      ['Резервний лідер','Equity','Net PnL','Return','MDD','Позиції','Win rate','Вікно','Copyability'],
      bRows,'Резервні трейдери ще ініціалізуються.'
    )));
  }

  // 9. Missed Opportunities
  const missedRows=((research.missedOpportunities || {})[scope] || []).map(m=>[
    m.label || m.reason,
    String(m.count ?? 0),
    String(m.simulatedCount ?? 0)+' (блок: '+(m.capitalBlockedCount ?? 0)+((m.belowMinOrderCount ?? 0)>0?', <$10: '+m.belowMinOrderCount:'')+')',
    String(m.activeCount ?? 0)+' / '+String(m.closedCount ?? 0),
    pnlNode(m.counterfactualNetPnlUsd),
    m.winRatePct==null?'—':pct(m.winRatePct),
    chip(m.verdict || '—',m.verdict==='Фільтр зберігає капітал'?'positive':m.verdict==='Фільтр обмежує прибуток'?'warning':''),
  ]);
  root.append(section('9. Missed Opportunities (умовне моделювання з урахуванням капіталу)',table(
    ['Причина пропуску','К-сть','Змодельовано','Відкр. / Закр.','Умовний Net PnL','Win rate','Висновок'],
    missedRows,'Відхилених входів поки не зафіксовано.'
  )));

  return root;
}

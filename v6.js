'use strict';

const venueIds = ['copybot-v6-binance','copybot-v6-mainnet'];
const v6State = {period:'all', unit:'usd', series:'equity', serial:0};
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
  if (['stopped','paused'].includes(x.status)) return 'paused';
  if (x.status==='holding' || x.status==='waiting_confirmation' || x.dataComplete===false) return 'holding';
  return 'observing';
}
function statusChip(x) { const status=liveStatus(x); return chip(status.toUpperCase(),status); }

const expanded=new Set();
function fold(title,content,key,opened=false) {
  const block=el('details',undefined,'panel fold');
  const label=el('summary',title);
  block.open=opened?!expanded.has(key):expanded.has(key);
  block.addEventListener('toggle',()=>{if(block.isConnected)block.open!==opened?expanded.add(key):expanded.delete(key);});
  block.append(label,content);
  return block;
}
function venueIcon(v) {
  const node=el('span',undefined,'symbol '+v);
  node.setAttribute('aria-hidden','true');
  const svg=document.createElementNS('http://www.w3.org/2000/svg','svg');
  svg.setAttribute('viewBox','0 0 32 32');
  const p=document.createElementNS(svg.namespaceURI,'path');
  p.setAttribute('fill','currentColor');
  p.setAttribute('d',v==='binance'?'M16 2 25 11 21.6 14.4 16 8.8 10.4 14.4 7 11Z M16 30 7 21 10.4 17.6 16 23.2 21.6 17.6 25 21Z M2 16 5.4 12.6 8.8 16 5.4 19.4Z M23.2 16 26.6 12.6 30 16 26.6 19.4Z M12 16 16 12 20 16 16 20Z':'M1 16C1 7 7 4 11 10S17 19 21 11 31 8 31 16 25 27 21 22 15 13 11 21 1 25 1 16Z');
  svg.append(p);node.append(svg);return node;
}
function rowMetric(title,value) {
  const row=el('div',undefined,'line-item'),num=el('strong');
  num.append(value);row.append(el('span',title),num);return row;
}
function accountPanel(live,combined) {
  const side=el('aside',undefined,'panel accounts'), m=live.map(x=>x.metrics||{});
  const total=k=>sumKnown(m.map(v=>v[k]));
  const eq=total('equityUsd'),gross=total('grossExposureUsd');
  side.append(el('h2',combined?'Рахунки':'Баланс рахунку'));
  if(combined) {
    for(const x of live) {
      const row=el('button',undefined,'account'),desc=el('span'),metrics=x.metrics||{};
      desc.append(el('b',venueName(x.venue)),el('small',(x.portfolioPositions||[]).length+' поз.'));
      row.append(venueIcon(x.venue),desc,el('strong',usd(metrics.equityUsd)),el('span','›','chev'));
      row.addEventListener('click',()=>{selected=x.id;render();});
      side.append(row);
    }
    if(live.length===2 && eq>0 && m.every(v=>Number(v.equityUsd)>=0)) {
      const split=100*Number(m[0].equityUsd)/eq;
      const bar=el('progress');bar.max=100;bar.value=split;bar.setAttribute('aria-label','Частка Binance у капіталі');
      const legend=el('div',undefined,'legend');
      legend.append(el('span','Binance '+nfmt(split,1)+'%'),el('span','Hyperliquid '+nfmt(100-split,1)+'%'));
      side.append(bar,legend);
    }
  } else {
    side.append(rowMetric('Капітал',usd(eq)),rowMetric('Вільно',usd(m[0].freeUsd)),rowMetric('Робочий бюджет',usd(m[0].budgetUsd)));
  }
  const metrics=el('div',undefined,'account-metrics');
  metrics.append(rowMetric('Зміна за 24 год',pnlNode(total('netPnl24hUsd'))),
    rowMetric('Відкритий PnL',pnlNode(total('unrealizedPnlUsd'))),
    rowMetric('Обсяг позицій',usd(gross)),rowMetric('Ефективне плече',multiple(eq>0 && gross!=null?gross/eq:null)));
  side.append(metrics);
  return side;
}
function portfolio(live,combined) {
  const root=el('div'),id=combined?'combined':live[0].id;
  const pair=el('div',undefined,'pair');
  pair.append(chartPanel(id),accountPanel(live,combined));
  const open=live.flatMap(x=>x.portfolioPositions||[]);
  const card=section('Відкриті позиції',positionsTable(live,combined),'panel positions');
  card.firstChild.append(el('span',String(open.length),'count'));
  if(open.length){
    const toggle=el('button','Деталі','toggle-details');
    const scroll=card.querySelector('.scroll');
    const update=()=>{
      const active=expanded.has('positions');
      scroll.classList.toggle('expanded',active);
      toggle.textContent=active?'Стисло':'Деталі';
      toggle.setAttribute('aria-expanded',String(active));
    };
    toggle.onclick=()=>{expanded.has('positions')?expanded.delete('positions'):expanded.add('positions');update();};
    update();
    card.firstChild.append(toggle);
  }
  root.append(pair,card);
  return root;
}
function overviewPanel(live) {
  const root=portfolio(live,true),grid=el('div',undefined,'metrics');
  const total=k=>sumKnown(live.map(x=>x.metrics?.[k]));
  metric(grid,'Зміна від запуску рахунків',signedUsd(total('netPnlUsd')));
  metric(grid,'Комісії',usd(total('feesUsd')));
  metric(grid,'Виконано ордерів',nfmt(total('filled')));
  metric(grid,'Відхилено',nfmt(total('rejected')));
  root.append(fold('Деталі рахунків',grid,'totals'));
  return root;
}
function renderSummary(live) {
  const wrap=el('div');
  const stamp=staticMode?overview.publishedAtMs:overview.generatedAtMs;
  const old=!stamp || Date.now()-stamp>(staticMode?1200000:180000);
  const pub=document.getElementById('published');
  pub.textContent=stamp?'Оновлено '+new Date(stamp).toLocaleTimeString('uk-UA',{hour:'2-digit',minute:'2-digit'}):'Немає даних';
  pub.title=localTime(stamp);pub.classList.toggle('old',old);
  if(old)wrap.append(el('p','Знімок застарів · '+localTime(stamp),'notice'));
  for(const x of live) {
    if(liveStatus(x)!=='observing' || x.engineFreshness?.state!=='fresh' || x.dataFreshness?.state!=='fresh' || x.leaderFrameCurrent===false) {
      wrap.append(el('p',venueName(x.venue)+' · '+(x.status==='paused'?'Призупинено':x.status==='stopped'?'Зупинено':'Перевірте актуальність даних')+' · '+localTime(x.engineFreshness?.atMs),'notice'));
    }
  }
  return wrap;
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
  return table(['Актив',...(combined?['Біржа']:[]),'Сторона','Розмір','Номінал','Вхід','Зараз','Відкритий PnL','Маржа / плече'],
    rows.map(({p,x})=>{
      const side=p.side || (Number(p.quantity)>0?'LONG':'SHORT');
      const basis=(numeric(p.entryPrice) || 0)*Math.abs(Number(p.quantity));
      const change=basis>0 && numeric(p.unrealizedPnlUsd)!=null?Number(p.unrealizedPnlUsd)/basis*100:null;
      const leverage=numeric(p.selectedLeverage ?? p.leverage ?? p.effectiveLeverage);
      return [el('b',p.coin.replace(/^xyz:/,'')),...(combined?[venueChip(x.venue)]:[]),chip(side==='LONG'?'Long':'Short',side==='LONG'?'positive':'negative'),
        nfmt(Math.abs(Number(p.quantity)),8),usd(p.notionalUsd),nfmt(p.entryPrice,p.entryPrice<1?6:2),nfmt(p.markPrice,p.markPrice<1?6:2),
        pnlNode(p.unrealizedPnlUsd,change),[p.marginMode,multiple(leverage)].filter(s=>s && s!=='—').join(' ') || '—'];
    }), 'Відкритих позицій немає.');
}

const signedPercent = v => numeric(v)===null?'—':(v>0?'+':v<0?'−':'')+Math.abs(v).toFixed(2)+'%';
const tone = n => n>0?'positive':n<0?'negative':'';
const periods = { '24h':'24 год', '7d':'7 днів', all:'Весь час' };

function restoreChart() {
  try {
    const saved=JSON.parse(localStorage.getItem('copybot.chart') || '{}');
    for (const [k,allowed] of Object.entries({period:Object.keys(periods),series:['equity','drawdown'],unit:['usd','pct']}))
      if(allowed.includes(saved[k])) v6State[k]=saved[k];
  } catch (_) {}
}
restoreChart();
function seriesData(payload) {
  const base=numeric(payload.points[0]?.[1]), breaks=new Set(payload.breaks || []);
  return payload.points.map(([t,e],i)=>{
    const equity=numeric(e), dd=numeric(payload.drawdowns?.[i]);
    const peak=numeric(payload.peaks?.[i]) ?? (dd!=null && dd>-100 && equity!=null ? equity/(1+dd/100) : null);
    const change=equity!=null && base!=null ? equity-base : null;
    return {t,equity,change,peak,dd,gap:breaks.has(t),
      growth:base>0 && change!=null ? change/base*100 : null,
      decline:peak>0 && equity!=null ? Math.min(0,equity-peak) : null};
  });
}
let chartObserver;
function chartPanel(id) {
  const panel=el('article',undefined,'panel chart-panel');
  const controls=el('div',undefined,'chart-controls'), top=el('div',undefined,'chart-top');
  const hero=el('div',undefined,'hero'), dates=el('div',undefined,'range');
  const plot=el('div',undefined,'plot'), stats=el('div',undefined,'plot-stats');
  const help=el('details',undefined,'explain'), hint=el('div',undefined,'explain-body');
  help.append(el('summary','Як читати графік?'),hint);
  const title=el('span',id==='combined'?'Портфель':venueName(id===venueIds[0]?'binance':'hyperliquid'),'scope-title');
  controls.append(title);
  top.append(hero,dates);
  panel.append(controls,top,plot,stats,help);
  const buttons=[];
  for(const [key,label,choices] of [
    ['series','Показник',[['equity','Капітал'],['drawdown','Просадка']]],
    ['unit','Одиниці',[['usd','$'],['pct','%']]],
    ['period','Період',Object.entries(periods)]]
  ){
    const group=el('div',undefined,'segmented '+key);
    group.setAttribute('role','group');group.setAttribute('aria-label',label);
    for(const [value,name] of choices) {
      const button=el('button',name);
      button.type='button';
      if(key==='unit')button.setAttribute('aria-label',value==='usd'?'У доларах':'У відсотках');
      buttons.push([key,value,button]);group.append(button);
      button.addEventListener('click',()=>{
        v6State[key]=value;
        const {unit,series,period}=v6State;
        try {localStorage.setItem('copybot.chart',JSON.stringify({unit,series,period}));} catch (_) {}
        load();
      });
    }
    (key==='period'?dates:controls).append(group);
  }
  let history,loadedPeriod;
  function paint() {
    const dd=v6State.series==='drawdown', percent=v6State.unit==='pct';
    const rows=seriesData(history);
    const field=dd?(percent?'dd':'decline'):(percent?'growth':'equity');
    const format=percent?signedPercent:dd?signedUsd:usd;
    const valid=rows.filter(r=>r[field]!=null);
    const last=rows.at(-1),first=rows[0];
    hero.replaceChildren();stats.replaceChildren();hint.replaceChildren();plot.replaceChildren();
    if(!valid.length || last[field]==null) {
      plot.append(el('p',!dd && percent && first?.equity===0?'При нульовому старті ріст у % недоступний. Виберіть $.':'Для цього періоду бракує даних.','empty'));
      return;
    }
    const worst=rows.filter(r=>r.dd!=null).reduce((a,r)=>a && a.dd<=r.dd?a:r,null);
    const big=el('strong',format(last[field]),'headline'+(dd || percent?' '+tone(last[field]):''));
    const sub=el('div',undefined,'subline');
    const diff=dd?last.decline:last.change;
    const rate=dd?last.dd:last.growth;
    const periodLabel=v6State.period==='all'?'від старту':'за '+periods[v6State.period];
    sub.append(el('span',percent?signedUsd(diff):signedPercent(rate),tone(diff)));
    if(!dd)sub.append(el('span',percent?usd(last.equity):signedUsd(diff),percent?'muted':tone(diff)));
    sub.append(el('span',dd?'від піку '+usd(last.peak):periodLabel,'muted'));
    hero.append(big,sub);
    function stat(label,val,cls='') {
      const cell=el('div');cell.append(el('span',label),el('strong',val,cls));stats.append(cell);
    }
    stat('На початку',usd(first.equity));
    stat(dd?'Поточний капітал':'Пік від старту',usd(dd?last.equity:last.peak));
    stat(dd?'Найглибша просадка':'Зараз від піку',signedPercent(dd?worst?.dd:last.dd),tone(dd?worst?.dd:last.dd));
    if(!dd)stat('Найглибша просадка',signedPercent(worst?.dd),tone(worst?.dd));
    else stat('Втрата на цій даті',signedUsd(worst?.decline),tone(worst?.decline));
    const text=dd?
      'Просадка показує, скільки капітал втратив від попереднього максимуму. На новому піку вона дорівнює 0%. Пік може бути до початку вибраного періоду.':
      'Капітал включає відкритий результат. У режимі % перша точка обраного періоду дорівнює 0%. Поповнення і виведення теж змінюють капітал.';
    hint.append(el('p',text),el('p',dd?
      'Зараз ('+usd(last.equity)+' ÷ '+usd(last.peak)+' − 1) × 100 = '+signedPercent(last.dd):
      'Зміна ('+usd(last.equity)+' ÷ '+usd(first.equity)+' − 1) × 100 = '+signedPercent(last.growth)));
    if(worst) hint.append(el('p','Найглибша просадка в цьому вікні — '+signedPercent(worst.dd)+' ('+localTime(worst.t)+'). Від піку '+usd(worst.peak)+' до '+usd(worst.equity)+'.'));
    hint.append(el('p',localTime(first.t)+' — '+localTime(last.t)+' · місцевий час'+(rows.some(r=>r.gap)?' · розриви лінії означають прогалини понад 10 хв.':'')));
    drawPlot(plot,rows,field,format,dd,percent);
  }
  async function load(){
    buttons.forEach(([key,value,node])=>node.setAttribute('aria-pressed',String(v6State[key]===value)));
    const serial=++v6State.serial,period=v6State.period;
    if(loadedPeriod!==period) {
      hero.replaceChildren();stats.replaceChildren();hint.replaceChildren();
      plot.replaceChildren(el('p','Завантаження…','empty'));
      try {
        const payload=await monitorHistory(id,period);
        if(serial!==v6State.serial || !panel.isConnected)return;
        history=payload;loadedPeriod=period;
      } catch (_) {
        if(serial===v6State.serial)plot.replaceChildren(el('p','Історія тимчасово недоступна.','empty'));
        return;
      }
    }
    paint();
  }
  chartObserver?.disconnect();
  let width=0;
  chartObserver=new ResizeObserver(()=>{
    if(width!==plot.clientWidth && plot.clientWidth && loadedPeriod===v6State.period && panel.isConnected) paint();
    width=plot.clientWidth;
  });
  chartObserver.observe(plot);
  load();
  return panel;
}
function drawPlot(container,rows,field,fmtValue,dd,percent) {
  function make(tag,attrs={},text) {
    const n=document.createElementNS('http://www.w3.org/2000/svg',tag);
    for(const [k,v] of Object.entries(attrs))n.setAttribute(k,v);
    if(text!=null)n.textContent=text;
    return n;
  }
  const W=Math.max(230,container.clientWidth),compact=W<540,H=compact?222:282;
  const left=4,right=W-(compact?58:71),top=14,bottom=H-30;
  const values=rows.map(r=>r[field]).filter(v=>v!=null);
  const min=Math.min(...values),max=Math.max(...values);
  const raw=Math.max(((dd?0:max)-min)/4,0.01);
  const power=10**Math.floor(Math.log10(raw));
  const step=([1,1.5,2,2.5,3,4,5,6,8,10].find(n=>n*power>=raw) || 10)*power;
  const high=dd?0:Math.ceil(max/step)*step+(max===min?step:0);
  const low=Math.min(Math.floor(min/step)*step,high-step*2);
  const start=rows[0].t,end=rows.at(-1).t;
  const x=t=>left+(right-left)*(t-start)/Math.max(1,end-start);
  const y=v=>top+(bottom-top)*(high-v)/(high-low);
  const svg=make('svg',{viewBox:'0 0 '+W+' '+H,role:'img',tabindex:'0','aria-label':(dd?'Просадка від піку':'Капітал')+(percent?' у відсотках':' у доларах')+'. Перегляд точок стрілками.'});
  svg.classList.add(dd?'loss':'gain');
  const gradient=make('linearGradient',{id:'shade',x1:'0',x2:'0',y1:dd?'1':'0',y2:dd?'0':'1'});
  for(const [offset,opacity] of [[0,.25],[1,.01]])gradient.append(make('stop',{offset,'stop-opacity':opacity,'stop-color':'currentColor'}));
  const defs=make('defs');defs.append(gradient);svg.append(defs);
  for(let i=0;i<=Math.round((high-low)/step);i++) {
    const v=Number((high-i*step).toFixed(6));
    const val=Math.abs(v).toLocaleString('en-US',{maximumFractionDigits:step<.1?3:2});
    const label=(v<0?'−':'')+(percent?val+'%':'$'+val);
    svg.append(make('line',{x1:left,x2:right,y1:y(v),y2:y(v),class:v===0?'axis':'grid'}),
      make('text',{x:W-1,y:y(v)+4,'text-anchor':'end'},label));
  }
  const ticks=compact?3:W<720?5:6;
  const date=new Intl.DateTimeFormat('uk-UA',v6State.period==='24h'?{hour:'2-digit',minute:'2-digit'}:{day:'numeric',month:'short'});
  for(let i=0;i<ticks;i++){
    const t=start+(end-start)*i/(ticks-1);
    svg.append(make('text',{x:x(t),y:H-6,'text-anchor':i===0?'start':i===ticks-1?'end':'middle'},date.format(t)));
    if(start===end)break;
  }
  let run=[];
  function segment(){
    if(!run.length)return;
    const line=run.map((r,i)=>(i?'L':'M')+x(r.t).toFixed(2)+' '+y(r[field]).toFixed(2)).join('');
    const base=dd?top:bottom;
    svg.append(make('path',{d:line+'L'+x(run.at(-1).t)+' '+base+'L'+x(run[0].t)+' '+base+'Z',fill:'url(#shade)'}),
      make('path',{d:line,class:'curve',fill:'none'}));
    if(run.length===1)svg.append(make('circle',{cx:x(run[0].t),cy:y(run[0][field]),r:2,fill:'currentColor'}));
    run=[];
  }
  for(const r of rows) {
    if(r.gap || r[field]==null)segment();
    if(r[field]!=null)run.push(r);
  }
  segment();
  const endRow=rows.at(-1);
  for(const r of [7,3.3])svg.append(make('circle',{cx:x(endRow.t),cy:y(endRow[field]),r,fill:'currentColor',opacity:r===7 ? 0.2 : 1}));
  const guide=make('g',{visibility:'hidden'});
  const cross=make('line',{y1:top,y2:bottom,class:'cross'});
  const dot=make('circle',{r:4.5,fill:'currentColor',stroke:'#15161d','stroke-width':2});
  const bubble=make('g',{class:'bubble'}),caption=make('text',{x:12,y:19}),value=make('text',{x:12,y:43,class:'focus-value'}),detail=make('text',{x:12,y:63});
  bubble.append(make('rect',{width:191,height:76,rx:9}),caption,value,detail);
  guide.append(cross,dot,bubble);svg.append(guide);
  let active=rows.length-1;
  function show(i) {
    const r=rows[i];if(!r || r[field]==null)return;
    active=i;
    const px=x(r.t),py=y(r[field]);
    cross.setAttribute('x1',px);cross.setAttribute('x2',px);
    dot.setAttribute('cx',px);dot.setAttribute('cy',py);
    const dx=Math.max(0,Math.min(W-192,px+203>W?px-203:px+12));
    bubble.setAttribute('transform','translate('+dx+','+(py>bottom/2?top:bottom-80)+')');
    caption.textContent=localTime(r.t);
    value.textContent=fmtValue(r[field]);
    detail.textContent=dd?(percent?signedUsd(r.decline):signedPercent(r.dd))+' · пік '+usd(r.peak):
      (percent?usd(r.equity):signedPercent(r.growth))+' · '+signedUsd(r.change);
    guide.setAttribute('visibility','visible');
    svg.setAttribute('aria-label',[caption.textContent,value.textContent,detail.textContent].join(' '));
  }
  function pointer(event) {
    const px=(event.clientX-svg.getBoundingClientRect().left)*W/svg.getBoundingClientRect().width;
    let best=-1;
    rows.forEach((r,i)=>{if(r[field]!=null && (best<0 || Math.abs(x(r.t)-px)<Math.abs(x(rows[best].t)-px)))best=i;});
    show(best);
  }
  svg.addEventListener('pointermove',pointer);svg.addEventListener('pointerdown',pointer);
  svg.addEventListener('pointerleave',()=>guide.setAttribute('visibility','hidden'));
  svg.addEventListener('blur',()=>guide.setAttribute('visibility','hidden'));
  svg.addEventListener('keydown',e=>{
    if(e.key==='Escape')guide.setAttribute('visibility','hidden');
    if(!['ArrowLeft','ArrowRight','Home','End'].includes(e.key))return;
    e.preventDefault();
    show(e.key==='Home'?0:e.key==='End'?rows.length-1:active+(e.key==='ArrowRight'?1:-1));
  });
  container.append(svg);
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
  root.append(portfolio([x],false),fold('Параметри рахунку',top,x.id));
  const orders=table(['Час UTC','Актив','Дія','Сторона','К-сть','Ціна','Номінал','Комісія','Builder Fee','Closed PnL','Статус'],
    (x.trades || []).map(t=>[utcTime(t.atMs),t.coin,t.action,t.side,nfmt(t.quantity || t.requestedQuantity,8),nfmt(t.price,8),
      usd(t.notionalUsd),nfmt(t.feeUsd,6),nfmt(t.builderFeeUsd,6),pnlNode(t.closedPnlUsd),t.status]),'Немає записів.');
  root.append(fold('Ордери й виконання',orders,x.id+'orders'));
  const health=table(['Час UTC','Подія','Деталі'],(x.health || []).map(e=>[utcTime(e.atMs),e.kind,
    [e.detail || e.reason,e.cycles==null?null:e.cycles+' циклів',e.key,e.coin].filter(Boolean).join(' · ') || '—']),'Немає подій.');
  root.append(fold('Стан і події',health,x.id+'health'));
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
    cards.append(fold(lead.address.slice(0,6)+'…'+lead.address.slice(-4)+'   ·   '+usd(lead.totalPortfolioUsd),card,lead.address));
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
    root.append(section('Аналітика',el('p','Дані Shadow Copybot ще формуються — оновіть за хвилину.','empty')));
    return root;
  }
  const bar=el('div',undefined,'panel-heading');
  const title=el('h2','Аналітика');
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

  const titles=['Внесок лідерів','Паперові стратегії','Порівняння експериментів','Конфлікти між лідерами','Резервні трейдери','Пропущені входи'];
  for(const panel of [...root.children].slice(1)) {
    const title=panel.querySelector('h2');
    if(!title)continue;
    const label=titles[parseInt(title.textContent,10)-4] || title.textContent;
    title.remove();
    const box=document.createElement('div');
    box.append(...panel.childNodes);
    panel.replaceWith(fold(label,box,label));
  }
  return root;
}

'use strict';
const el = (tag, text, cls) => { const n = document.createElement(tag); if (text !== undefined) n.textContent = text; if (cls) n.className = cls; return n; };
const fmt = (v, digits = 2) => v === null || v === undefined || !Number.isFinite(Number(v)) ? 'Невідомо' : Number(v).toLocaleString('uk-UA', {maximumFractionDigits: digits});
const money = v => v === null || v === undefined ? 'Невідомо' : '$' + fmt(v);
const date = v => v ? new Date(v).toLocaleString('uk-UA') : 'Час невідомий';
const issues = {
  testnet_source_data_not_requested:'Нові сигнали цього циклу не перевірялися. Це не є підтвердженою помилкою джерела даних.',
  testnet_import_waiting_liquidity:'Основне перенесення ще не виконане. Залишок контрольної GOLD-позиції очікує ліквідності; виставлено один reduce-only ліміт закриття. Показана позиція належить контрольному тесту. Перехід продовжиться лише після підтвердженого закриття та окремої перевірки 3× на ETH.',
  testnet_imported_proportions:'Стартові кількості відтворюють фактичний портфель HyperDash пропорційно USDC-бюджету. Входи isolated 3×; сукупний номінал має окремий ліміт. Немає перенесення старого PnL або застави джерел. Недоступні ринки не перерозподіляються. Подальші зміни відстежують три джерела з припущенням рівних ваг.',
  testnet_source_budget_proportional:'Копіюються поточні та подальші позиції трьох трейдерів лише на обраних ринках. Кількість = бюджет × вага трейдера × його позиція / його капітал на час переходу. Ваги по ⅓. Невикористані частки залишаються вільними; за перевищення сукупного ліміту всі цілі пропорційно зменшуються. Входи isolated 3×; старий PnL та застава не переносяться.',
  testnet_all_new_matched_usdc_positions:'Testnet: лише нові позиції на однакових USDC-ринках. Початкові позиції виключені; недоступні ринки пропускаються. Власне забезпечення isolated 1×, а не відтворення Cross-застави джерел. Ваги ⅓ — тестове припущення.',
  snapshot_not_current:'Знімок застарілий або його час невідомий.',
  historical_six_source_experiment_not_current_live_allocation:'Історичний тест шести джерел. Він не повторює поточні налаштування HyperDash.',
  data_unavailable_or_failed_validation:'Дані недоступні або не пройшли перевірку. Не використовувати для торгових рішень.',
  source_membership_last_confirmed_not_automatically_verified:'Список джерел відповідає останньому підтвердженню; приватні зміни HyperDash автоматично не перевіряються.',
  unusable_position_row:'Частину позицій не вдалося перевірити.',
  pnl_snapshot_missing_or_over_6h_stale:'Точки PnL відсутні або відстають понад шість годин.',
  unsupported_fee_currency:'Частина комісій має непідтримувану валюту.'
  ,base_and_xyz_scope_only_no_automatic_protection:'Лише базові perpetuals та xyz. Інші DEX, spot і vaults не перевіряються. Автоматичного закриття немає.'
  ,latest_risk_collection_failed:'Останній збір ризику не вдався. Показано попередній знімок з його початковим часом.'
  ,positions_outside_display_scope:'Є позиції на інших DEX, що не входять до цієї таблиці.'
  ,diagnostics_only_no_native_stops_installed:'Діагностика без ордерів. Стопи не встановлено. Тестові умови: effective isolated ≤2× і відстань до ліквідації ≥10%, з урахуванням забезпечення джерел. Cross або невідомі дані не проходять перевірку. Лише base і xyz; знімки послідовні.'
  ,latest_protection_collection_failed:'Останнє порівняння застави не завершилося. Показано попередній знімок із його справжнім часом.'
  ,testnet_btc_only_new_positions:'Тільки тестові кошти та BTC. Очікує нові позиції після старту; початкові позиції джерел пропускає. Ваги ⅓ — тестове припущення. Cross-забезпечення джерела поки не підтримується. Це не відтворення всіх угод HyperDash.'
  ,testnet_source_data_unavailable:'Дані джерел тимчасово недоступні. Нових сигналів немає; перевірка власного захисту триває.'
};
const states = {fresh:'Знімок у межах інтервалу',stale:'Застарілий знімок',unknown:'Непідтверджено',future:'Невірний час',critical:'До ліквідації ≤3%',warning:'До ліквідації ≤10%',observed:'Знімок отримано',unavailable:'Недоступно'};
const statuses = {migration_waiting:'Перенесення очікує ліквідності Testnet',observing:'Спостереження',holding:'Утримання: проблема даних або ліміту',paused:'Призупинено',stopped:'Зупинено',order_submitted:'Паперовий ордер',order_reconciled:'Виконання звірено',waiting_order_confirmation:'Очікування підтвердження',waiting_confirmation:'Очікування підтвердження',growth_blocked:'Збільшення заблоковано',copied:'Угоду виконано у Testnet',order_not_filled:'Ордер не виконано',reconciled:'Виконання звірено',complete:'Період завершено',unavailable:'Дані недоступні'};

function metric(grid, label, value) { const n=el('div',undefined,'metric'); n.append(el('span',label),el('strong',value)); grid.append(n); }
function renderCard(x) {
  const card=el('article'), top=el('div',undefined,'cardhead'), title=el('div');
  title.append(el('h2',x.label),el('p',statuses[x.status] || 'Статус невідомий','meta'));
  if(x.follower) title.append(el('p',x.follower,'meta'));
  if(x.engineReasonCode==='source_capital_changed') title.append(el('p','Спрацював захист: капітал джерела суттєво змінився. Старий baseline збережено.','meta'));
  const q=x.dataFreshness || {state:'unknown'};
  top.append(title,el('span',states[q.state] || 'Непідтверджено','tag '+q.state)); card.append(top);
  card.append(el('p','Знімок: '+date(q.atMs)+(x.sourceCount !== undefined?' · Джерел: '+x.sourceCount:''),'meta'));
  const grid=el('div',undefined,'metrics'),m=x.metrics || {};
  if(x.kind==='protected-portfolio-testnet') {
    metric(grid,'Бюджет Testnet (mock USDC)',fmt(m.budgetMockUsdc,6));
    metric(grid,'Резерв на витрати',fmt(m.reserveMockUsdc,6));
    metric(grid,'Баланс / вільно',fmt(m.equityMockUsdc,6)+' / '+fmt(m.freeMockUsdc,6));
    metric(grid,'Відкритих позицій',String(m.positionCount ?? '—'));
    metric(grid,'Пропущені позиції трейдерів',String(m.ignoredExistingCount ?? '—'));
    if(m.importedReferencePositionCount!==undefined && !x.selectedMarkets) {
      metric(grid,'Позицій у початковому портфелі',String(m.importedReferencePositionCount));
      metric(grid,'Із відповідним Testnet-ринком',String(m.supportedReferencePositionCount ?? '—'));
    }
    metric(grid,x.selectedMarkets?'Обрано ринків':'Доступних однакових ринків',String(m.selectedMarketCount ?? m.supportedMarketCount ?? '—'));
    if(x.selectedMarkets) {
      metric(grid,'Обраних ринків із Testnet-контрактом',String(m.availableSelectedMarketCount ?? '—'));
      metric(grid,x.sizingModel==='source_budget_proportional'?'Цільових позицій трейдерів':'Початкових позицій на обраних ринках',String(m.sourceTargetPositionCount ?? m.selectedReferencePositionCount ?? '—'));
    }
    metric(grid,'Стопи на час перевірки',m.protection==='verified'?'Підтверджено':m.protection==='not_needed'?'Позицій немає':'Немає свіжої перевірки');
    if(m.exposureMultiple!==undefined) {
      metric(grid,'Ліміт номіналу / USDC',fmt(m.exposureMultiple,3)+'×');
      metric(grid,'Максимальний номінал mock USDC',fmt(m.grossLimitMockUsdc,2));
      metric(grid,'Плече нових isolated-входів',fmt(m.entryLeverage,0)+'×');
    }
    card.append(grid,el('p','Тестові кошти. Mainnet-торгівля вимкнена. Ліміти ризику, мінімальний ордер, ліквідність та ціна входу можуть блокувати сигнал.','meta'));
    if(x.selectedMarkets)card.append(el('p','Ринки копіювання: '+x.selectedMarkets.map(x=>x+'-USDC').join(', '),'meta'));
    if(x.sizingModel==='source_budget_proportional') {
      card.append(el('p','Базу капіталу джерел зафіксовано: '+date(x.importAtMs)+'. Коефіцієнт після сукупного ліміту: '+fmt(m.sourceImportScale,4)+'.','meta'));
      for(const r of x.sourceAllocations || [])card.append(el('p',r.address.slice(0,8)+'…'+r.address.slice(-4)+': '+fmt(Number(r.weight)*100,2)+'% бюджету = '+fmt(r.budgetMockUsdc,6)+' mock USDC.','meta'));
    }
    for(const p of x.pendingOrders || [])card.append(el('p',p.coin+': очікується звірка. Замовлено '+fmt(p.requestedQuantity,8)+', підтверджено відповіддю біржі '+fmt(p.acknowledgedFillQuantity,8)+'. Повторне надсилання зупинене.','meta'));
    if(x.unsupportedReferenceMarkets?.length)card.append(el('p','Початкові позиції без відповідного Testnet-ринку: '+x.unsupportedReferenceMarkets.join(', '),'meta'));
    const filters={market_not_selected:'поза обраним списком',book_unavailable_or_stale:'немає свіжих двосторонніх котирувань',two_sided_spread_too_wide:'надто широкий спред',entry_or_tick_filter:'ціна входу або округлення',api_headroom_or_margin_gate:'резерв API або забезпечення',daily_cost_limit:'денний ліміт витрат',below_minimum_notional:'нижче мінімального ордера',below_minimum_order:'нижче мінімального ордера',gross_risk_cap:'сукупний ліміт експозиції',at_target:'цільовий обсяг досягнуто',cooldown:'очікування між угодами',deadband:'зміна обсягу замала'};
    if(x.positionFilters?.length)card.append(el('p','Причини пропуску цього циклу: '+x.positionFilters.map(p=>p.coin+' — '+filters[p.reason]).join('; '),'meta'));
    if(x.unavailableMarkets?.length)card.append(el('p','Немає відповідного Testnet-ринку: '+x.unavailableMarkets.join(', '),'meta'));
    const targetCoins=Object.keys(x.importTargets || {}).filter(c=>!x.selectedMarkets || x.selectedMarkets.includes(c));
    if(x.portfolioPositions?.length || targetCoins.length) {
      const table=el('table'),head=el('tr');
      for(const label of ['Актив','Кількість','Ціль перенесення','Номінал mock USDC','Native stop'])head.append(el('th',label));
      const thead=el('thead');thead.append(head);table.append(thead);const body=el('tbody');
      const actual=new Map((x.portfolioPositions || []).map(p=>[p.coin,p]));
      for(const coin of [...new Set([...actual.keys(),...targetCoins])].sort()) {
        const p=actual.get(coin);
        const row=el('tr');for(const value of [coin,fmt(p?.quantity ?? 0,6),fmt(x.importTargets?.[coin],6),fmt(p?.notionalUsd ?? 0),!p?'Позицію ще не відкрито':p.protection==='verified'?'Підтверджено':p.lastProtectionVerifiedAtMs?'Остання перевірка: '+date(p.lastProtectionVerifiedAtMs):'Немає свіжої перевірки'])row.append(el('td',value));body.append(row);
      }
      table.append(body);const wrap=el('div',undefined,'scroll');wrap.append(table);card.append(wrap);
    }
  } else if(x.kind==='protected-testnet') {
    metric(grid,'Баланс Testnet (mock USDC)',fmt(m.equityMockUsdc,6));
    metric(grid,'Обсяг BTC',fmt(m.btcQuantity,6));
    metric(grid,'Стоп на час перевірки',m.protection==='verified'?'Підтверджено':m.protection==='not_needed'?'Позиції немає':'Непідтверджено');
    card.append(grid,el('p','Це окремий пілот Testnet. Mainnet-торгівля вимкнена. Знімки стану не є гарантією виконання стопа.','meta'));
  } else if(x.kind==='protection-shadow') {
    metric(grid,'Позицій у порівнянні',String(m.positionCount ?? 0));
    metric(grid,'Не проходять тестові умови',String(m.policyBlockedCount ?? 0));
    metric(grid,'Реальні ордери цього модуля','0');
    card.append(grid);
    const wrap=el('div',undefined,'scroll'),table=el('table'),head=el('tr');
    for(const label of ['Актив','Ефективне isolated','Ліміт із джерелами','До ліквідації','Потрібна відстань','Тестові умови'])head.append(el('th',label));
    const thead=el('thead');thead.append(head);table.append(thead);const body=el('tbody');
    for(const p of x.assessments || []) {
      const row=el('tr');
      for(const text of [p.coin,p.effectiveLeverage===null?'Невідомо':fmt(p.effectiveLeverage)+'×',fmt(p.leverageLimit)+'×',
        p.distancePct===null?'Невідомо':fmt(p.distancePct)+'%',fmt(p.requiredDistancePct)+'%',
        p.policyWouldAllowGrowth?'Виконано на час знімка':'Збільшення було б заблоковане'])row.append(el('td',text));
      body.append(row);
    }
    table.append(body);wrap.append(table);card.append(wrap);
  } else if(x.kind==='risk-watch') {
    metric(grid,'Позицій у перевіреному обсязі',String(x.positions.length));
    metric(grid,'Критичних знімків',String(x.positions.filter(p=>p.status==='critical').length));
    metric(grid,'Показників із невизначеністю',String(x.positions.filter(p=>p.status==='unknown').length));
    card.append(grid);
  } else if(x.kind==='execution-watch') {
    metric(grid,'Зміна PnL між доступними точками',money(m.observedPnlChangeUsd));
    metric(grid,'Комісії за період',money(m.feesUsd));
    metric(grid,'Funding net за період',money(m.fundingNetUsd));
    metric(grid,'Відставання точки PnL',fmt(m.pnlLagSeconds,0)+' с');
    card.append(grid,el('p','Комісії та funding уже належать до торгового PnL — повторно не віднімати. Початкова точка може відставати від старту спостереження.','meta'));
  } else {
    metric(grid,'Паперовий PnL до funding',money(m.paperPnlBeforeFundingUsd));
    if(x.kind==='paper-comparison') {
      metric(grid,'Фактичний PnL до funding',money(m.realPnlBeforeFundingUsd));
      metric(grid,'Фактичні комісії за період',money(m.feesUsd));
    }
    card.append(grid,el('p','Паперова модель не відтворює забезпечення та ліквідації. Результат приблизний і не підтверджує готовність до реальних угод.','meta'));
  }
  if(x.positions && x.positions.length) {
    const wrap=el('div',undefined,'scroll'), table=el('table'), head=el('tr');
    for(const text of ['Актив','Напрямок / кількість','Номінал','Режим','Вибране плече','Ефективне isolated','До ліквідації','Оцінка']) head.append(el('th',text));
    const thead=el('thead');thead.append(head);table.append(thead);const body=el('tbody');
    for(const p of x.positions) {
      const row=el('tr');
      for(const text of [p.coin,(Number(p.quantity)>0?'Long ':'Short ')+fmt(Math.abs(Number(p.quantity)),6),money(p.notionalUsd),p.marginMode,fmt(p.selectedLeverage)+'×',p.effectiveIsolatedLeverage===null?'—':fmt(p.effectiveIsolatedLeverage)+'×',p.liquidationDistancePct===null?'Невідомо':fmt(p.liquidationDistancePct)+'%']) row.append(el('td',text));
      const status=el('td');status.append(el('span',states[p.status] || 'Непідтверджено','tag '+p.status));row.append(status);body.append(row);
    }
    table.append(body);wrap.append(table);card.append(wrap,el('p','Ефективне isolated-плече = номінал / поточна вартість ізольованої застави. Для cross цей показник не розраховується з маржі окремої позиції. Пороги 3%/10% — лише попередження.','meta'));
  }
  if(x.issues && x.issues.length) { const list=el('ul'); for(const s of new Set(x.issues)) list.append(el('li',issues[s] || 'Є обмеження якості даних.'));card.append(list); }
  return card;
}
const apiMode = ['localhost','127.0.0.1'].includes(location.hostname);
let staticMode = !apiMode, overview, researchData = null, selected='overview', researchScope='combined', pending=false, timer;
const historyCache=new Map();
function endpoints(relative) {return new URL(relative,location.href);}

async function readJson(url) {
  const response=await fetch(url,{cache:'no-store',signal:AbortSignal.timeout(7000)});
  if(!response.ok) throw Error('unavailable');
  const mime=(response.headers.get('content-type') || '').toLowerCase();
  if(!mime.startsWith('application/json')) throw Error('unavailable');
  return response.json();
}
function staticUrl(file) {
  const url=endpoints('./data/'+file);
  url.searchParams.set('t',String(Date.now()));
  return url;
}
async function monitorHistory(id,period) {
  const key=id+':'+period+':'+staticMode, existing=historyCache.get(key);
  if(existing && Date.now()-existing.at<(staticMode?45_000:12_000)) return existing.data;
  const url=staticMode?staticUrl('history-'+id+'-'+period+'.json'):
    new URL('/api/v6-history?'+new URLSearchParams({id,period}),location.origin);
  const data=await readJson(url);
  if(!Array.isArray(data.points) || data.points.length>400) throw Error('invalid history');
  historyCache.set(key,{at:Date.now(),data});
  return data;
}

function render() {
  const items=overview.experiments;
  const live=venueIds.map(id=>items.find(x=>x.id===id)).filter(Boolean);
  const archives=items.filter(x=>!venueIds.includes(x.id));
  const tabs=document.getElementById('tabs');
  const makeTab=(id,label)=>{
    const button=el('button',label);
    button.type='button';
    button.setAttribute('aria-pressed',String(id===selected));
    button.addEventListener('click',()=>{selected=id;render();});
    return button;
  };
  const nav=[makeTab('overview','Огляд'), ...live.map(x=>makeTab(x.id,venueName(x.venue))), makeTab('leaders','Лідери'), makeTab('research','Аналітика')];
  if(archives.length) {
    const select=el('select');
    select.setAttribute('aria-label','Архів');
    select.append(el('option','Архів'));select.firstChild.value='';
    for(const x of archives) {
      const option=el('option',x.label);
      option.value=x.id;select.append(option);
    }
    select.value=archives.some(x=>x.id===selected)?selected:'';
    select.addEventListener('change',()=>{selected=select.value||'overview';render();});
    nav.push(select);
  }
  tabs.replaceChildren(...nav);
  document.getElementById('summary').replaceChildren(renderSummary(live));
  const publication=document.getElementById('published');
  publication.hidden=!staticMode;
  if(staticMode) publication.textContent='Опублікований знімок · '+localTime(overview.publishedAtMs);
  const root=document.getElementById('experiments');
  const active=items.find(x=>x.id===selected);
  if(selected==='leaders') root.replaceChildren(leadersPanel(live));
  else if(selected==='research') root.replaceChildren(researchPanel(researchData,researchScope,(sc)=>{researchScope=sc;render();}));
  else if(active) root.replaceChildren(active.kind==='copybot-v6'?venuePanel(active):renderCard(active));
  else if(live.length) root.replaceChildren(chartPanel('combined'),section('Відкриті позиції',positionsTable(live,true)));
  else root.replaceChildren(...archives.slice(0,1).map(x=>x.kind==='copybot-v6'?venuePanel(x):renderCard(x)));
}
async function refresh() {
  if(pending) return;
  pending=true;clearTimeout(timer);
  const button=document.getElementById('refresh'), error=document.getElementById('error');
  button.disabled=true;
  try {
    let data;
    if(!staticMode) {
      try {data=await readJson(new URL('/api/overview',location.origin));}
      catch (_) {data=await readJson(staticUrl('overview.json'));staticMode=true;}
    } else data=await readJson(staticUrl('overview.json'));
    if(data.mode!=='read-only' || data.liveTradingEnabled!==false || !Array.isArray(data.experiments)) throw Error('mode');
    try {
      researchData = staticMode ? await readJson(staticUrl('research.json')) : await readJson(new URL('/api/research',location.origin));
    } catch (_) {
      researchData = researchData || null;
    }
    overview=data;render();error.hidden=true;
  } catch (_) {
    error.textContent='Оновлення недоступне. На екрані може бути попередній знімок.';
    error.hidden=false;
  } finally {pending=false;button.disabled=false;timer=setTimeout(refresh,staticMode?60_000:15_000);}
}
document.getElementById('refresh').addEventListener('click',refresh);
refresh();

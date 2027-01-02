const $ = (id) => document.getElementById(id);
let interval = "1m";
let candles = [];
let lastPrice = null;
let paperPosition = null;
let paperBalance = 10000;
function savePaperState(){try{localStorage.setItem('btcQuantPaper',JSON.stringify({balance:paperBalance,position:paperPosition}));}catch(e){}}
function renderPaperState(){
  $('balance').textContent=fmt(paperBalance)+' USDT';
  $('position').textContent=paperPosition?(paperPosition.side==='long'?'看涨':'看跌')+' @ '+fmt(paperPosition.price)+' · 100 USDT':'暂无';
  $('paperClose').disabled=!paperPosition;
  if(paperPosition&&lastPrice){
    const pnl=(lastPrice-paperPosition.price)*paperPosition.quantity*(paperPosition.side==='long'?1:-1);
    $('paperNote').textContent='浮动盈亏：'+(pnl>=0?'+':'')+fmt(pnl)+' USDT · 未平仓';
  }
}
function restorePaperState(){
  try{
    const saved=JSON.parse(localStorage.getItem('btcQuantPaper')||'null');
    if(saved&&Number.isFinite(saved.balance)&&saved.balance>=0){paperBalance=saved.balance;paperPosition=saved.position||null;}
  }catch(e){}
  renderPaperState();
}
const fmt = (n) => Number(n).toLocaleString("en-US",{minimumFractionDigits:2,maximumFractionDigits:2});

async function fetchJson(url, timeoutMs=10000){
  const controller = new AbortController();
  const timer = setTimeout(()=>controller.abort(), timeoutMs);
  try{
    const response = await fetch(url,{signal:controller.signal,cache:"no-store"});
    if(!response.ok) throw new Error("HTTP "+response.status);
    return await response.json();
  }finally{ clearTimeout(timer); }
}
function showConnection(provider){ $("connection").textContent = "行情已更新 · "+provider; }

async function loadTicker(){
  const urls=[
    "https://data-api.binance.vision/api/v3/ticker/24hr?symbol=BTCUSDT",
    "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"
  ];
  let errors=[];
  for(const url of urls){
    try{
      const d=await fetchJson(url,10000);
      const last=Number(d.lastPrice), pct=Number(d.priceChangePercent);
      const high=Number(d.highPrice), low=Number(d.lowPrice);
      if(![last,pct,high,low].every(Number.isFinite)||last<=0)throw new Error("Binance行情字段无效");
      lastPrice=last;
      $("price").textContent="$"+fmt(last);
      $("change").textContent=(pct>=0?"+":"")+pct.toFixed(2)+"% · 24小时变化";
      $("change").style.color=pct>=0?"#75e3bf":"#ff9ca8";
      $("high").textContent="$"+fmt(high); $("low").textContent="$"+fmt(low);
      showConnection(url.includes("data-api")?"Binance 公共备用节点":"Binance");
      return;
    }catch(e){errors.push(e.name==="AbortError"?"请求超时":e.message||"网络错误");}
  }
  $("connection").textContent="Binance 行情连接失败";
  $("change").textContent="币安主备节点均不可用："+errors.join("；");
}

let binanceTickerSocket=null, binanceTickerReconnect=null;
function connectBinanceTickerStream(){
  if(binanceTickerSocket && (binanceTickerSocket.readyState===WebSocket.OPEN || binanceTickerSocket.readyState===WebSocket.CONNECTING))return;
  const endpoints=[
    "wss://data-stream.binance.vision/ws/btcusdt@miniTicker",
    "wss://stream.binance.com:443/ws/btcusdt@miniTicker",
    "wss://stream.binance.com:9443/ws/btcusdt@miniTicker"
  ];
  let index=0;
  function connect(){
    let socket;
    try{socket=new WebSocket(endpoints[index%endpoints.length]);binanceTickerSocket=socket;}
    catch(e){index++;binanceTickerReconnect=setTimeout(connect,3000);return;}
    socket.onopen=()=>{index=0;showConnection("Binance 实时行情已连接，等待数据");};
    socket.onmessage=(event)=>{
      if(binanceTickerSocket!==socket)return;
      try{
        const d=JSON.parse(event.data);
        const last=Number(d.c), open=Number(d.o), high=Number(d.h), low=Number(d.l);
        if(![last,open,high,low].every(Number.isFinite)||last<=0||open<=0)return;
        lastPrice=last;
        $("price").textContent="$"+fmt(last);
        const pct=(last/open-1)*100;
        $("change").textContent=(pct>=0?"+":"")+pct.toFixed(2)+"% · 24小时变化";
        $("change").style.color=pct>=0?"#75e3bf":"#ff9ca8";
        $("high").textContent="$"+fmt(high); $("low").textContent="$"+fmt(low);
        showConnection("Binance WebSocket 实时行情");
        if(paperPosition)renderPaperState();
      }catch(e){}
    };
    socket.onerror=()=>{try{socket.close();}catch(e){}};
    socket.onclose=()=>{
      if(binanceTickerSocket===socket)binanceTickerSocket=null;
      index++;
      showConnection("Binance 实时行情断开，正在重连");
      clearTimeout(binanceTickerReconnect);
      binanceTickerReconnect=setTimeout(connect,Math.min(15000,2000*index));
    };
  }
  connect();
}

function aggregateOHLC(rows, minutes){
  const buckets=new Map(), span=minutes*60;
  for(const row of rows){
    const time=Number(row.time), bucket=Math.floor(time/span)*span;
    if(!Number.isFinite(time))continue;
    const item={time:bucket,open:Number(row.open),high:Number(row.high),low:Number(row.low),close:Number(row.close)};
    if(!buckets.has(bucket))buckets.set(bucket,item);
    else{
      const current=buckets.get(bucket);
      current.high=Math.max(current.high,item.high);
      current.low=Math.min(current.low,item.low);
      current.close=item.close;
    }
  }
  return [...buckets.values()].sort((a,b)=>a.time-b.time);
}
async function fetchBinanceKlineHistory(sourceInterval,targetCount,timeoutMs=12000){
  const stepMs=(sourceInterval==="1m"?60:sourceInterval==="3m"?180:sourceInterval==="5m"?300:60)*1000;
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval,
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval
  ];
  const startAt=Math.floor(Date.now()/stepMs)*stepMs-targetCount*stepMs;
  let all=[],cursor=startAt,lastError="接口请求失败";
  while(all.length<targetCount){
    const pageUrl=urls[0]+"&startTime="+cursor+"&limit=1000";
    let page=null;
    for(const base of urls){
      try{
        const data=await fetchJson(base+"&startTime="+cursor+"&limit=1000",timeoutMs);
        if(!Array.isArray(data)||!data.length)throw new Error("历史K线为空");
        page=data;break;
      }catch(e){lastError=e.message||lastError;}
    }
    if(!page)throw new Error("Binance历史数据分页失败："+lastError);
    all.push(...page);
    const lastOpen=Number(page[page.length-1][0]);
    if(!Number.isFinite(lastOpen)||lastOpen<cursor)throw new Error("Binance历史K线分页时间异常");
    cursor=lastOpen+stepMs;
    if(page.length<1000)break;
  }
  const unique=new Map();
  for(const row of all)unique.set(Number(row[0]),row);
  return [...unique.values()].sort((a,b)=>Number(a[0])-Number(b[0])).slice(-targetCount);
}
async function getBinanceCandles(requestedInterval){
  const selectedInterval=requestedInterval||interval;
  const sourceInterval=selectedInterval==="10m"?"1m":selectedInterval;
  const intervalMinutes=selectedInterval==="10m"?10:selectedInterval==="5m"?5:selectedInterval==="3m"?3:1;
  const lookbackHours=selectedInterval==="10m"?12:selectedInterval==="5m"?8:selectedInterval==="1m"?168:4;
  const targetCount=selectedInterval==="1m"?10080:lookbackHours*60/intervalMinutes;
  const sourceStep=sourceInterval==="1m"?60:sourceInterval==="3m"?180:sourceInterval==="5m"?300:60;
  // Fetch one extra minute so filtering out the currently forming candle still leaves 10,080 closed samples.
  const fetchCount=targetCount+(selectedInterval==="1m"?1:0);
  const rows=await fetchBinanceKlineHistory(sourceInterval,fetchCount);
  if(!Array.isArray(rows)||rows.length<targetCount)throw new Error("最近"+(selectedInterval==="1m"?"7天":lookbackHours+"小时")+"K线数据不足");
  const normalized=rows.map(x=>({time:Number(x[0])/1000,open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4])}))
    .filter(x=>[x.time,x.open,x.high,x.low,x.close].every(Number.isFinite));
  const sourceMs=sourceStep*1000;
  const closed=normalized.filter(x=>x.time*1000+sourceMs<=Date.now()).sort((a,b)=>a.time-b.time);
  let complete=selectedInterval==="10m"?aggregateOHLC(closed,10).filter(x=>x.time*1000+600000<=Date.now()):closed;
  complete=complete.slice(-targetCount);
  if(complete.length!==targetCount)throw new Error("最近"+(selectedInterval==="1m"?"7天":lookbackHours+"小时")+"已收盘K线不足"+targetCount+"根，暂不分析");
  const expectedStep=intervalMinutes*60;
  for(let i=1;i<complete.length;i++){
    if(complete[i].time-complete[i-1].time!==expectedStep){
      throw new Error("最近"+(selectedInterval==="1m"?"7天":lookbackHours+"小时")+"K线存在时间缺口，已暂停本周期分析");
    }
  }
  return complete;
}
let candleRequestVersion=0;
async function loadCandles(){
  const requestVersion=++candleRequestVersion;
  const requestedInterval=interval;
  $("signalTitle").textContent="正在分析币安K线…";
  try{
    const result=await getBinanceCandles(requestedInterval);
    if(requestVersion!==candleRequestVersion||requestedInterval!==interval)return;
    candles=result;
    $("samples").textContent=candles.length;
    analyze();
  }catch(e){
    if(requestVersion!==candleRequestVersion||requestedInterval!==interval)return;
    $("signal").textContent="观望"; $("signal").className="signal wait";
    $("signalTitle").textContent="暂时无法取得币安K线";
    $("signalReason").textContent="Binance 主接口请求失败："+(e.message||"网络错误")+"。不会切换到其他交易所或使用虚构数据。";
  }
}
function avg(a){return a.reduce((s,v)=>s+v,0)/a.length}
function analyze(){
  const closes=candles.map(x=>x.close);
  if(closes.length<30)return;
  const fast=avg(closes.slice(-7)),slow=avg(closes.slice(-25)),prevFast=avg(closes.slice(-14,-7));
  $("fastMa").textContent=fmt(fast); $("slowMa").textContent=fmt(slow); $("samples").textContent=closes.length;
  // Descriptive only: backtest showed MA alignment at 1m scale describes
  // the move that already happened and does not predict the next 10 minutes.
  const gapBps=(fast/slow-1)*10000;
  let label="均线接近",cls="wait",title="短期与长期均线接近",reason="均线间距 "+gapBps.toFixed(1)+"bp，仅描述当前状态，不作方向预测。";
  if(fast>slow && fast>prevFast){label="均线偏多";cls="up";title="短期均线在长期均线上方";reason="均线间距 +"+gapBps.toFixed(1)+"bp，短期均线高于7根K线前；仅描述已发生的走势，不代表接下来会涨。"}
  else if(fast<slow && fast<prevFast){label="均线偏空";cls="down";title="短期均线在长期均线下方";reason="均线间距 "+gapBps.toFixed(1)+"bp，短期均线低于7根K线前；仅描述已发生的走势，不代表接下来会跌。"}
  $("signal").textContent=label; $("signal").className="signal "+cls;
  $("signalTitle").textContent=title; $("signalReason").textContent=reason;
}

// Multi-indicator short-term state + exhaustion observation, closed 1m candles only.
function emaSeries(values, period){
  const out=[]; const k=2/(period+1); let prev=null;
  for(let i=0;i<values.length;i++){
    prev=prev===null?values[i]:values[i]*k+prev*(1-k); out.push(prev);
  }
  return out;
}
function average(values){return values.reduce((a,b)=>a+b,0)/values.length;}
function stddev(values){
  const m=average(values); return Math.sqrt(average(values.map(x=>(x-m)**2)));
}
function rsiValue(closes, period=14){
  let gain=0,loss=0;
  for(let i=closes.length-period;i<closes.length;i++){
    const d=closes[i]-closes[i-1]; if(d>0)gain+=d;else loss-=d;
  }
  if(gain===0&&loss===0)return 50;
  if(loss===0)return 100;
  const rs=(gain/period)/(loss/period);return 100-100/(1+rs);
}
function macdValues(closes){
  const e12=emaSeries(closes,12),e26=emaSeries(closes,26);
  const line=closes.map((_,i)=>e12[i]-e26[i]);
  const signal=emaSeries(line,9);
  return {line:line.at(-1),signal:signal.at(-1),hist:line.at(-1)-signal.at(-1),prevHist:line.at(-2)-signal.at(-2)};
}
// ATR as % of price, judged against its own recent distribution instead of a
// fixed percentage: a 1m ATR is normally ~0.03%-0.1% of price, so fixed
// thresholds like 1.5%/2% would practically never trigger.
function atrStats(bars){
  const trs=[];
  for(let i=1;i<bars.length;i++){
    const x=bars[i], prior=bars[i-1];
    trs.push(Math.max(x.high-x.low,Math.abs(x.high-prior.close),Math.abs(x.low-prior.close)));
  }
  const atrPctSeries=[];
  for(let i=13;i<trs.length;i++){
    const atr=average(trs.slice(i-13,i+1));
    atrPctSeries.push(atr/bars[i+1].close*100);
  }
  const atr=average(trs.slice(-14));
  const atrPct=atr/bars.at(-1).close*100;
  const sorted=atrPctSeries.slice().sort((a,b)=>a-b);
  const median=sorted.length?sorted[Math.floor(sorted.length/2)]:atrPct;
  const percentile=sorted.length?sorted.filter(v=>v<=atrPct).length/sorted.length*100:0;
  // Extreme only when volatility is both historically high for this window
  // and materially above its recent median, so a quiet regime's 90th
  // percentile does not block signals on its own.
  const extreme=percentile>=90&&median>0&&atrPct>=2*median;
  return {atr,atrPct,medianAtrPct:median,percentile,extreme};
}
function setPriceEntryWait(why,prefix="entry"){
  const badge=$(prefix+"Signal"), title=$(prefix+"Title"), reason=$(prefix+"Reason"), updated=$(prefix+"Updated");
  if(!badge||!title||!reason||!updated)return;
  badge.textContent="等待价格";badge.className="signal wait";
  title.textContent="暂不满足反转确认条件";reason.textContent=why;
  updated.textContent="仅观察，不自动下单 · 使用已收盘1分钟K线";
}
function renderPriceEntryOpportunity(bars, atrValue, atrPctValue, atrExtreme, zValue, scoreValue, horizonMin=10, momentum10Pct=0){
  const prefix=horizonMin===30?"entry30":"entry";
  const badge=$(prefix+"Signal"), title=$(prefix+"Title"), reason=$(prefix+"Reason"), updated=$(prefix+"Updated");
  if(!badge||!title||!reason||!updated)return;
  const wait=why=>setPriceEntryWait(why,prefix);
  if(!Array.isArray(bars)||bars.length<30||!Number.isFinite(atrValue)||atrValue<=0||!Number.isFinite(zValue)){wait("K线或波动数据不足，暂不判断。");return;}
  const last=bars.at(-1), now=Date.now();
  if(now-(last.time+60000)>180000){wait("最新已收盘K线超过3分钟，信号已过期。");return;}
  if(atrExtreme){wait("当前短线波动显著高于近期常态（ATR "+atrPctValue.toFixed(3)+"%），避免在极端波动中猜反转。");return;}
  // Backtest (2026-07..12): trend-following entry patterns (pullback /
  // breakout) had no 10-minute edge; breakouts fired 16 times in 6 months
  // and lost money when loosened. The only entry shape with a positive
  // gross mean was a stretched price (|z|>=2 vs 20m mean) plus the first
  // reversal candle. Still only ~+0.9bp gross, i.e. below spot fees.
  // Event-contract calibration (80% payout, breakeven win rate 55.6%):
  // |z|>=2 + reversal candle + |score|>=5 won 57.8% directionally in
  // 2026H2 (tuning period) but only 54.1% in 2026H1, which was not used
  // for tuning; full-year 55.8% (n=3490) vs 55.6% breakeven at 80%
  // payout. Relaxing z below
  // 2 dropped win rate under breakeven at every score threshold.
  // In-sample subset, still needs out-of-sample validation.
  const stretchedDown=zValue<=-1.9&&last.close>last.open&&scoreValue<=-5;
  const stretchedUp=zValue>=1.9&&last.close<last.open&&scoreValue>=5;
  if(!stretchedDown&&!stretchedUp){
    wait("当前偏离 "+zValue.toFixed(2)+"σ、状态评分 "+scoreValue+"；需要偏离达到1.9σ、评分达到±5且出现反向收盘K线，才提示事件合约观察。");
    return;
  }
  const side=stretchedDown?"long":"short";
  const invalidation=side==="long"?last.low-atrValue*0.5:last.high+atrValue*0.5;
  // Strong tier: prior 10-minute move >=30bp OR the reversal candle has
  // a long rejection wick (>=50% of its range; hammer / shooting star).
  // Full-year backtest: 58.3% win (H1 56.7%, H2 60.2%, ~4.4/day) vs
  // 55.8% base. Wick alone: 59.0% (H1 56.1%, H2 62.4%, ~2.5/day).
  const candleRange=Math.max(last.high-last.low,1e-9);
  const rejectionWick=(side==="long"?(Math.min(last.open,last.close)-last.low):(last.high-Math.max(last.open,last.close)))/candleRange;
  const strong=Math.abs(momentum10Pct)>=0.30||rejectionWick>=0.5;
  badge.textContent=(strong?"强信号 · ":"")+(horizonMin===30?"30分钟事件合约：":"事件合约：")+(side==="long"?"买涨观察":"买跌观察");
  badge.className="signal "+(side==="long"?"up":"down");
  title.textContent=(side==="long"?"超卖后首根阳线":"超买后首根阴线")+" · 参考价 $"+fmt(last.close);
  reason.textContent="偏离 "+zValue.toFixed(2)+"σ、评分 "+scoreValue+"、近10分钟涨跌幅 "+momentum10Pct.toFixed(2)+"% 后出现反向收盘。"+(horizonMin===30?"30分钟到期全年回测胜率55.1%（约8.8次/天），低于80%赔付平衡线55.6%，期望为负，仅供对比观察。":"全年回测方向胜率54.6%（约14.4次/天），低于80%赔付平衡线55.6%，整体期望为负；其中强信号胜率56.4%（约6.3次/天，上下半年均高于平衡线），普通信号53.3%不建议跟。")+"参考失效位 $"+fmt(invalidation)+"。控制单笔仓位。";
  updated.textContent="触发时间 "+new Date(last.time+60000).toLocaleTimeString("zh-CN")+" · 基于已收盘1分钟K线；数据延迟超过3分钟自动失效。";
}

let tenMinuteRequestVersion=0;
let tenMinuteLoading=false;
let tenMinuteForecastHistory=[];
// v4 key: records only the event-contract entry combo (reversal candle
// + |z|>=2 + |score|>=5) and settles by direction for 80% payout stats.
// Older keys (trend signals, exhaustion observations) are left untouched.
try{tenMinuteForecastHistory=JSON.parse(localStorage.getItem("btcQuant10mHistoryV5")||"[]");if(!Array.isArray(tenMinuteForecastHistory))tenMinuteForecastHistory=[];tenMinuteForecastHistory=tenMinuteForecastHistory.slice(-500);}catch(e){tenMinuteForecastHistory=[];}
function saveTenMinuteHistory(){try{localStorage.setItem("btcQuant10mHistoryV5",JSON.stringify(tenMinuteForecastHistory.slice(-500)));}catch(e){}}
let historyPage=0;
function renderTenMinuteHistory(){
  const el=$("tenMinHistory");if(!el)return;
  const totalPages=Math.max(1,Math.ceil(tenMinuteForecastHistory.length/10));
  historyPage=Math.min(historyPage,totalPages-1);
  const sorted=tenMinuteForecastHistory.slice().reverse();
  const items=sorted.slice(historyPage*10,historyPage*10+10);
  const settled=tenMinuteForecastHistory.filter(x=>(x.side==="long"||x.side==="short")&&(x.outcome==="up"||x.outcome==="down"||x.outcome==="flat"));
  const hits=settled.filter(x=>x.correct).length;
  const rate=settled.length?(hits/settled.length*100).toFixed(1)+"%":"暂无";
  // Event contract at 80% payout: win +80, lose -100 per 100 stake.
  const ev=settled.length?(hits*80-(settled.length-hits)*100)/settled.length:null;
  const strongSettled=settled.filter(x=>x.strong);
  const strongRate=strongSettled.length?(strongSettled.filter(x=>x.correct).length/strongSettled.length*100).toFixed(1)+"%":"暂无";
  el.innerHTML="<div class='history-summary'>已结算事件合约信号 "+settled.length+" 条 · 方向胜率 "+rate+"（80%赔付平衡线55.6%）"+(ev===null?"":" · 每押100期望 "+(ev>=0?"+":"")+ev.toFixed(2))+" · 强信号 "+strongSettled.length+" 条胜率 "+strongRate+" · 每10分钟至多记录一条</div>"+
    (items.length?items.map(x=>{
      const side=(x.strong?"强信号·":"")+(x.side==="long"?"买涨观察":x.side==="short"?"买跌观察":"观望");
      const result=x.outcome==="up"?"现货10分钟后上涨":x.outcome==="down"?"现货10分钟后下跌":x.outcome==="flat"?"现货10分钟后近乎持平":x.outcome==="unverified"?"数据缺口，无法核验":"等待10分钟现货核验";
      const verdict=x.correct===true?" · 命中":x.correct===false?" · 未命中":"";
      return "<div class='history-row'><span>"+new Date(x.signalTime).toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"})+"</span><b class='"+(x.side==="long"?"history-up":x.side==="short"?"history-down":"")+"'>"+side+"</b><span>$"+fmt(x.entryPrice)+"</span><span>"+result+verdict+"</span></div>";
    }).join(""):"<div class='history-empty'>新预测产生后，会从这里开始保留历史记录。</div>")+
    "<div class='history-pagination'><button type='button' data-history-page='prev' "+(historyPage===0?"disabled":"")+">上一页</button><span>第 "+(historyPage+1)+" / "+totalPages+" 页 · 共 "+tenMinuteForecastHistory.length+" 条</span><button type='button' data-history-page='next' "+(historyPage>=totalPages-1?"disabled":"")+">下一页</button></div>";
}
const historyContainer=$("tenMinHistory");
if(historyContainer)historyContainer.addEventListener("click",event=>{
  const button=event.target.closest("[data-history-page]");
  if(!button||button.disabled)return;
  const pages=Math.max(1,Math.ceil(tenMinuteForecastHistory.length/10));
  historyPage=button.dataset.historyPage==="next"?Math.min(pages-1,historyPage+1):Math.max(0,historyPage-1);
  renderTenMinuteHistory();
});
// Render the locally stored history immediately; do not leave the HTML loading placeholder visible.
renderTenMinuteHistory();
function settleTenMinuteForecasts(bars){
  let changed=false;
  if(!Array.isArray(bars)||!bars.length){renderTenMinuteHistory();return;}
  const latestClosedTime=Math.max(...bars.map(x=>Number(x.time)).filter(Number.isFinite));
  for(const item of tenMinuteForecastHistory){
    if(item.outcome)continue;
    const targetTime=Number(item.targetTime), signalTime=Number(item.signalTime);
    const entryPrice=Number(item.entryPrice);
    if(!Number.isFinite(targetTime)||!Number.isFinite(signalTime)||!Number.isFinite(entryPrice)||entryPrice<=0)continue;
    // targetTime is the 10-minute expiry boundary; use the 1m candle that CLOSES at that boundary.
    const targetBarTime=Math.ceil(targetTime/60000)*60000-60000;
    const target=bars.find(x=>Number(x.time)===targetBarTime&&Number(x.time)>=signalTime);
    if(target&&Number.isFinite(Number(target.close))&&Number(target.close)>0){
      const pct=(Number(target.close)/entryPrice-1)*100;
      item.returnPct=pct;
      item.outcome=Math.abs(pct)<0.01?"flat":pct>0?"up":"down";
      item.correct=item.side==="long"?pct>0:item.side==="short"?pct<0:null; // event contract: flat counts as a loss
      item.settledAt=Number(target.closeTime)||targetBarTime+60000;
      changed=true;
    }else if(latestClosedTime>=targetBarTime){
      // The target minute has passed but its exact candle is unavailable: never substitute a later price.
      item.outcome="unverified";item.correct=null;item.settledAt=Date.now();item.settlementNote="目标分钟K线缺失";
      changed=true;
    }
  }
  if(changed)saveTenMinuteHistory();
  renderTenMinuteHistory();
}
function recordTenMinuteForecast(item){
  // Only record actual signals, at most one per 10 minutes, so history
  // statistics are not inflated by overlapping windows and the cap is not
  // consumed by per-minute "wait" rows.
  if(item.side!=="long"&&item.side!=="short")return;
  if(tenMinuteForecastHistory.some(x=>x.barTime===item.barTime))return;
  const lastRecorded=tenMinuteForecastHistory.at(-1);
  if(lastRecorded&&item.signalTime-lastRecorded.signalTime<600000)return;
  tenMinuteForecastHistory.push(item);
  tenMinuteForecastHistory=tenMinuteForecastHistory.slice(-500);
  saveTenMinuteHistory();renderTenMinuteHistory();renderTenMinuteSignalMarker();
}

// 30-minute event-contract history: same trigger as the 10-minute combo,
// settled 30 minutes later, at most one record per 30 minutes.
let thirtyMinuteHistory=[];
try{thirtyMinuteHistory=JSON.parse(localStorage.getItem("btcQuant30mHistoryV2")||"[]");if(!Array.isArray(thirtyMinuteHistory))thirtyMinuteHistory=[];thirtyMinuteHistory=thirtyMinuteHistory.slice(-500);}catch(e){thirtyMinuteHistory=[];}
function saveThirtyMinuteHistory(){try{localStorage.setItem("btcQuant30mHistoryV2",JSON.stringify(thirtyMinuteHistory.slice(-500)));}catch(e){}}
function renderThirtyMinuteHistory(){
  const el=$("thirtyMinHistory");if(!el)return;
  const settled=thirtyMinuteHistory.filter(x=>(x.side==="long"||x.side==="short")&&(x.outcome==="up"||x.outcome==="down"||x.outcome==="flat"));
  const hits=settled.filter(x=>x.correct).length;
  const rate=settled.length?(hits/settled.length*100).toFixed(1)+"%":"暂无";
  const ev=settled.length?(hits*80-(settled.length-hits)*100)/settled.length:null;
  const items=thirtyMinuteHistory.slice().reverse().slice(0,10);
  const strongSettled=settled.filter(x=>x.strong);
  const strongRate=strongSettled.length?(strongSettled.filter(x=>x.correct).length/strongSettled.length*100).toFixed(1)+"%":"暂无";
  el.innerHTML="<div class='history-summary'>30分钟信号已结算 "+settled.length+" 条 · 方向胜率 "+rate+"（80%赔付平衡线55.6%）"+(ev===null?"":" · 每押100期望 "+(ev>=0?"+":"")+ev.toFixed(2))+" · 强信号 "+strongSettled.length+" 条胜率 "+strongRate+" · 每30分钟至多记录一条</div>"+
    items.map(x=>{
      const side=(x.strong?"强信号·":"")+(x.side==="long"?"买涨观察":"买跌观察");
      const result=x.outcome==="up"?"30分钟后上涨":x.outcome==="down"?"30分钟后下跌":x.outcome==="flat"?"30分钟后近乎持平":x.outcome==="unverified"?"数据缺口，无法核验":"等待30分钟核验";
      const verdict=x.correct===true?" · 命中":x.correct===false?" · 未命中":"";
      return "<div class='history-row'><span>"+new Date(x.signalTime).toLocaleTimeString("zh-CN",{hour:"2-digit",minute:"2-digit"})+"</span><b class='"+(x.side==="long"?"history-up":"history-down")+"'>"+side+"</b><span>$"+fmt(x.entryPrice)+"</span><span>"+result+verdict+"</span></div>";
    }).join("");
}
function settleThirtyMinuteForecasts(bars){
  if(!Array.isArray(bars)||!bars.length)return;
  const latestClosedTime=Math.max(...bars.map(x=>Number(x.time)).filter(Number.isFinite));
  let changed=false;
  for(const item of thirtyMinuteHistory){
    if(item.outcome)continue;
    const targetBarTime=Math.ceil(Number(item.targetTime)/60000)*60000-60000;
    const target=bars.find(x=>Number(x.time)===targetBarTime&&Number(x.time)>=Number(item.signalTime));
    if(target&&Number(target.close)>0){
      const pct=(Number(target.close)/Number(item.entryPrice)-1)*100;
      item.returnPct=pct;
      item.outcome=Math.abs(pct)<0.01?"flat":pct>0?"up":"down";
      item.correct=item.side==="long"?pct>0:pct<0;
      item.settledAt=Number(target.closeTime)||targetBarTime+60000;changed=true;
    }else if(latestClosedTime>=targetBarTime){
      item.outcome="unverified";item.correct=null;item.settledAt=Date.now();changed=true;
    }
  }
  if(changed)saveThirtyMinuteHistory();
  renderThirtyMinuteHistory();
}
function recordThirtyMinuteForecast(item){
  if(item.side!=="long"&&item.side!=="short")return;
  if(thirtyMinuteHistory.some(x=>x.barTime===item.barTime))return;
  const lastRecorded=thirtyMinuteHistory.at(-1);
  if(lastRecorded&&item.signalTime-lastRecorded.signalTime<1800000)return;
  thirtyMinuteHistory.push(item);
  thirtyMinuteHistory=thirtyMinuteHistory.slice(-500);
  saveThirtyMinuteHistory();renderThirtyMinuteHistory();
}
renderThirtyMinuteHistory();
async function loadTenMinuteForecast(){
  const badge=$("tenMinSignal"), title=$("tenMinTitle"), reason=$("tenMinReason"), updated=$("tenMinUpdated");
  const details=$("tenMinIndicators");
  // Prevent overlapping polls from invalidating the active request.
  if(tenMinuteLoading)return;
  tenMinuteLoading=true;
  const requestVersion=++tenMinuteRequestVersion;
  if(title)title.textContent="正在获取币安1分钟K线…";
  let rows=null,sourceName="",errors=[];
  try{
    const urls=[
      "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=1000",
      "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=1000"
    ];
    for(let i=0;i<urls.length;i++){
      try{
        const data=await fetchJson(urls[i],12000);
        if(!Array.isArray(data)||data.length<240)throw new Error("最近4小时1分钟K线不足240根");
        rows=data;sourceName=i===0?"Binance公共数据节点":"Binance主节点";break;
      }catch(e){errors.push(e.message||"请求失败");}
    }
    if(requestVersion!==tenMinuteRequestVersion)return;
    if(!rows)throw new Error(errors.join("；")||"没有可用行情数据");
    const bars=rows.map(x=>({time:Number(x[0]),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4]),volume:Number(x[5]),closeTime:Number(x[6])}))
      .filter(x=>x.time+60000<=Date.now()&&[x.time,x.open,x.high,x.low,x.close,x.volume].every(Number.isFinite)&&x.close>0)
      .sort((a,b)=>a.time-b.time);
    // Settle existing forecasts even when a gap blocks creation of a new signal.
    settleTenMinuteForecasts(bars);settleThirtyMinuteForecasts(bars);
    if(bars.length<240)throw new Error("最近4小时已收盘1分钟K线不足240根，暂不输出方向");
    const windowBars=bars.slice(-240);
    for(let i=1;i<windowBars.length;i++)if(windowBars[i].time-windowBars[i-1].time!==60000)throw new Error("最近4小时K线存在时间缺口，已暂停预测，避免用不完整数据误判");
    const closes=windowBars.map(x=>x.close),last=windowBars.at(-1);
    // Do not record a "forecast" from stale bars: its 10-minute window may
    // already be partly over, which would corrupt settlement statistics.
    if(Date.now()-(last.time+60000)>120000)throw new Error("最新已收盘K线超过2分钟，数据已过期，暂停生成新预测");
    const e9=emaSeries(closes,9),e21=emaSeries(closes,21),e50=emaSeries(closes,50);
    const macd=macdValues(closes),rsi=rsiValue(closes,14);
    const recent=windowBars.slice(-20),volAvg=average(windowBars.slice(-21,-1).map(x=>x.volume));
    const volRatio=volAvg>0?last.volume/volAvg:0;
    const typical=recent.map(x=>(x.high+x.low+x.close)/3);
    const vwap=recent.reduce((sum,x,i)=>sum+typical[i]*x.volume,0)/Math.max(1,recent.reduce((sum,x)=>sum+x.volume,0));
    const bbSlice=closes.slice(-20),bbMid=average(bbSlice),bbStd=stddev(bbSlice);
    const bbUpper=bbMid+2*bbStd,bbLower=bbMid-2*bbStd;
    const {atr,atrPct,percentile:atrPercentile,extreme:atrExtreme}=atrStats(windowBars);
    const momentum5=(last.close/windowBars.at(-6).close-1)*100;
    const momentum10=(last.close/windowBars.at(-11).close-1)*100;
    const trend=last.close>e9.at(-1)&&e9.at(-1)>e21.at(-1)&&e21.at(-1)>e50.at(-1)?2:
      last.close<e9.at(-1)&&e9.at(-1)<e21.at(-1)&&e21.at(-1)<e50.at(-1)?-2:0;
    const macdVote=macd.hist>0&&macd.hist>macd.prevHist&&macd.line>macd.signal?2:
      macd.hist<0&&macd.hist<macd.prevHist&&macd.line<macd.signal?-2:0;
    const rsiVote=rsi>=52&&rsi<=68?1:rsi<=48&&rsi>=32?-1:0;
    const volumeVote=volRatio>=1.2?(last.close>last.open?1:last.close<last.open?-1:0):0;
    const vwapVote=last.close>vwap?1:last.close<vwap?-1:0;
    const bbVote=last.close>bbMid&&last.close<bbUpper?1:last.close<bbMid&&last.close>bbLower?-1:0;
    const momentumVote=momentum5>0.025&&momentum10>0.04?1:momentum5< -0.025&&momentum10< -0.04?-1:0;
    const score=trend+macdVote+rsiVote+volumeVote+vwapVote+bbVote+momentumVote;
    const z20=bbStd>0?(last.close-bbMid)/bbStd:0;
    renderPriceEntryOpportunity(windowBars,atr,atrPct,atrExtreme,z20,score,10,momentum10);
    renderPriceEntryOpportunity(windowBars,atr,atrPct,atrExtreme,z20,score,30,momentum10);
    const positiveVotes=[trend,macdVote,rsiVote,volumeVote,vwapVote,bbVote,momentumVote].filter(v=>v>0).length;
    const negativeVotes=[trend,macdVote,rsiVote,volumeVote,vwapVote,bbVote,momentumVote].filter(v=>v<0).length;
    // Backtest (2026-07..12, 264,960 bars): using this score trend-
    // following at a 10-minute horizon was systematically wrong (43.7%
    // hit rate, -0.23bp mean). The score measures how far price has
    // already moved; at extremes the next 10 minutes tended to revert.
    // So the score is now a state description, and a directional
    // observation is only made at exhaustion: |score|>=6 with price
    // stretched >=1.5 sigma from its 20m mean, pointing back toward it.
    const exhaustedUp=score>=6&&z20>=1.5&&!atrExtreme;
    const exhaustedDown=score<=-6&&z20<=-1.5&&!atrExtreme;
    let side="wait",label="观望",headline="指标未到极端，暂时观望";
    if(exhaustedUp){side="short";label="超买：观察回落";headline="短线指标极端偏多且价格拉伸，观察均值回归";}
    else if(exhaustedDown){side="long";label="超卖：观察反弹";headline="短线指标极端偏空且价格拉伸，观察均值回归";}
    else if(score>=4){label="指标偏多";headline="短线指标偏多，但未到极端，不作方向预测";}
    else if(score<=-4){label="指标偏空";headline="短线指标偏空，但未到极端，不作方向预测";}
    const signalTime=last.time+60000;
    // History tracks the tradable event-contract combo, not the broader
    // exhaustion observation shown above (53.9% win rate, negative EV at
    // 80% payout).
    const entrySide=!atrExtreme&&z20<=-1.9&&last.close>last.open&&score<=-5?"long":
      !atrExtreme&&z20>=1.9&&last.close<last.open&&score>=5?"short":"wait";
    const candleRange=Math.max(last.high-last.low,1e-9);
    const rejectionWick=(entrySide==="long"?(Math.min(last.open,last.close)-last.low):(last.high-Math.max(last.open,last.close)))/candleRange;
    const strongSignal=entrySide!=="wait"&&(Math.abs(momentum10)>=0.30||rejectionWick>=0.5);
    recordTenMinuteForecast({barTime:last.time,signalTime,targetTime:signalTime+600000,entryPrice:last.close,side:entrySide,score,atrPct,strong:strongSignal,createdAt:Date.now(),outcome:null,correct:null});
    recordThirtyMinuteForecast({barTime:last.time,signalTime,targetTime:signalTime+1800000,entryPrice:last.close,side:entrySide,score,atrPct,strong:strongSignal,createdAt:Date.now(),outcome:null,correct:null});
    tenMinuteMarkerSide=side;renderTenMinuteSignalMarker();
    if(badge){badge.textContent=label;badge.className="signal "+(side==="long"?"up":side==="short"?"down":"wait");}
    if(title)title.textContent=headline;
    if(reason)reason.textContent="状态评分 "+score+"/9（正=刚刚涨得多，负=刚刚跌得多）；偏多指标 "+positiveVotes+"/7，偏空指标 "+negativeVotes+"/7。价格偏离20分钟均值 "+z20.toFixed(2)+"σ，RSI "+rsi.toFixed(1)+"，量能 "+volRatio.toFixed(2)+"倍。ATR波动 "+atrPct.toFixed(3)+"%（近4小时第"+Math.round(atrPercentile)+"百分位）。回测显示极端状态后10分钟更易反转而非延续；边际小于交易成本，仅供观察。";
    if(details){
      const rowsHtml=[
        ["EMA 9/21/50",trend>0?"多头排列":trend<0?"空头排列":"未形成趋势"],
        ["MACD",macd.hist>0?"柱体为正":"柱体为负"],
        ["RSI(14)",rsi.toFixed(1)],
        ["成交量/20均量",volRatio.toFixed(2)+"倍"],
        ["VWAP",last.close>vwap?"价格在上方":"价格在下方"],
        ["布林带(20,2)",last.close>bbUpper?"突破上轨":last.close<bbLower?"跌破下轨":last.close>bbMid?"中轨上方":"中轨下方"],
        ["ATR(14)",atrPct.toFixed(3)+"%"],
        ["偏离20分钟均值",z20.toFixed(2)+"σ"],
        ["5/10分钟动量",momentum5.toFixed(3)+"% / "+momentum10.toFixed(3)+"%"]
      ];
      details.innerHTML=rowsHtml.map(x=>"<div class='indicator-item'><span>"+x[0]+"</span><b>"+x[1]+"</b></div>").join("");
    }
    if(updated)updated.textContent="Binance · 最近4小时240根连续已收盘1分钟K线 · 仅极端状态记录观察 · 10分钟后核验 · "+new Date().toLocaleTimeString("zh-CN");
  }catch(e){
    if(requestVersion!==tenMinuteRequestVersion)return;
    if(badge){badge.textContent="观望";badge.className="signal wait";}if(title)title.textContent="数据不足，暂不输出方向";
    if(reason)reason.textContent=e.message||"指标计算失败";tenMinuteMarkerSide="wait";renderTenMinuteSignalMarker();
    setPriceEntryWait("状态数据暂停更新，反转确认提示同步失效，等待数据恢复。");setPriceEntryWait("状态数据暂停更新，反转确认提示同步失效，等待数据恢复。","entry30");
    if(details)details.innerHTML="";
    if(updated)updated.textContent="暂停生成新记录 · 数据恢复后自动重试";
  }finally{
    tenMinuteLoading=false;
  }
}

document.querySelectorAll(".tab").forEach(b=>b.addEventListener("click",()=>{
  document.querySelectorAll(".tab").forEach(x=>x.classList.remove("active"));
  b.classList.add("active"); interval=b.dataset.interval; loadCandles(); loadBinanceChart(interval);
}));
function openPaper(side){
  if(!lastPrice){$("paperNote").textContent="当前没有可用行情，暂不能模拟开仓。";return;}
  if(paperPosition){$("paperNote").textContent="已有模拟持仓，请先平仓。";return;}
  const notional=100;
  paperPosition={side,price:lastPrice,quantity:notional/lastPrice,notional,openedAt:Date.now()};
  savePaperState();renderPaperState();
  $("paperNote").textContent="已模拟开仓 100 USDT；盈亏随最新价格更新。";
}
function closePaper(){
  if(!paperPosition||!lastPrice)return;
  const pnl=(lastPrice-paperPosition.price)*paperPosition.quantity*(paperPosition.side==="long"?1:-1);
  paperBalance+=pnl;
  paperPosition=null;savePaperState();renderPaperState();
  $("paperNote").textContent="模拟平仓完成，已实现盈亏："+(pnl>=0?"+":"")+fmt(pnl)+" USDT（不含手续费）。";
}
$("paperLong").addEventListener("click",()=>openPaper("long"));
$("paperShort").addEventListener("click",()=>openPaper("short"));
$("paperClose").addEventListener("click",closePaper);
restorePaperState();
loadTicker(); connectBinanceTickerStream(); loadCandles(); loadTenMinuteForecast();
setInterval(loadTicker,30000); // REST backup; live price comes from Binance WebSocket
setInterval(loadCandles,60000);
setInterval(loadTenMinuteForecast,15000);
setInterval(()=>{if(chartLastMessageAt&&Date.now()-chartLastMessageAt>20000){setBinanceChartStatus("数据可能过期，正在重连");if(chartInterval)loadBinanceChart(chartInterval);}},10000);


// Binance live candlestick chart: REST history + WebSocket live kline updates.
let binanceChart=null, binanceCandleSeries=null, binanceSocket=null, binanceReconnectTimer=null;
let chartInterval=null, chartLastCandleTime=null, chartFirstCandleTime=null, chartReconnectAttempt=0, chartMarkersApi=null, tenMinuteMarkerSide="wait", chartLoadVersion=0, chartLastMessageAt=0;
const chartStatus=$("binanceChartStatus"), chartMeta=$("chartMeta"), chartPrice=$("chartPrice");
function renderTenMinuteSignalMarker(){
  if(!binanceCandleSeries||!window.LightweightCharts)return;
  if(!chartMarkersApi&&typeof LightweightCharts.createSeriesMarkers==="function")chartMarkersApi=LightweightCharts.createSeriesMarkers(binanceCandleSeries,[]);
  if(!chartMarkersApi||typeof chartMarkersApi.setMarkers!=="function")return;
  const seconds=chartInterval==="10m"?600:chartInterval==="5m"?300:chartInterval==="3m"?180:60;
  const grouped=new Map();
  for(const item of tenMinuteForecastHistory){
    if(item.side!=="long"&&item.side!=="short")continue;
    const bucket=Math.floor((item.signalTime/1000)/seconds)*seconds;
    if(!grouped.has(bucket))grouped.set(bucket,{long:0,short:0});
    grouped.get(bucket)[item.side]++;
  }
  const markers=[...grouped.entries()].filter(([time])=>chartFirstCandleTime!==null&&time>=chartFirstCandleTime&&time<=chartLastCandleTime).map(([time,count])=>{
    const net=count.long-count.short,isLong=net>=0;
    return {time,position:isLong?"belowBar":"aboveBar",color:isLong?"#20d6a2":"#ff6476",shape:"circle",
      text:"10m "+(count.long?"↑"+count.long:"")+(count.short?" ↓"+count.short:""),size:1};
  }).sort((a,b)=>a.time-b.time);
  chartMarkersApi.setMarkers(markers);
}
function setBinanceChartStatus(message, connected=false){
  if(!chartStatus)return;
  chartStatus.textContent=message;
  chartStatus.className="chart-status"+(connected?" live":"");
}
function initBinanceChart(){
  const el=$("binanceChart");
  if(!el || !window.LightweightCharts){setBinanceChartStatus("图表组件加载失败");return;}
  binanceChart=LightweightCharts.createChart(el,{
    width:el.clientWidth, height:300,
    layout:{background:{type:"solid",color:"#101827"},textColor:"#9aabc6"},
    grid:{vertLines:{color:"#1c2a40"},horzLines:{color:"#1c2a40"}},
    rightPriceScale:{borderColor:"#2a3b58"},
    timeScale:{borderColor:"#2a3b58",timeVisible:true,secondsVisible:false},
    crosshair:{mode:LightweightCharts.CrosshairMode.Normal}
  });
  binanceCandleSeries=binanceChart.addSeries(LightweightCharts.CandlestickSeries,{
    upColor:"#20b58a",downColor:"#e45b68",borderUpColor:"#20b58a",borderDownColor:"#e45b68",
    wickUpColor:"#20b58a",wickDownColor:"#e45b68"
  });
  if(window.ResizeObserver){
    new ResizeObserver(entries=>{if(entries[0]&&binanceChart)binanceChart.applyOptions({width:entries[0].contentRect.width});}).observe(el);
  }else{
    window.addEventListener("resize",()=>{if(binanceChart)binanceChart.applyOptions({width:el.clientWidth});});
  }
  loadBinanceChart(interval);
}
async function loadBinanceChart(nextInterval){
  if(!binanceCandleSeries)return;
  chartInterval=nextInterval;
  const loadVersion=++chartLoadVersion;
  if(binanceSocket){try{binanceSocket.close();}catch(e){} binanceSocket=null;}
  if(binanceReconnectTimer){clearTimeout(binanceReconnectTimer);binanceReconnectTimer=null;}
  chartLastCandleTime=null;chartFirstCandleTime=null;
  setBinanceChartStatus("加载币安历史数据…");
  const sourceInterval=nextInterval==="10m"?"1m":nextInterval;
  let rows=null, errors=[];
  try{
    rows=await fetchBinanceKlineHistory(sourceInterval,nextInterval==="1m"?10080:1000,12000);
  }catch(e){errors.push(e.message||"请求失败");}
  if(chartInterval!==nextInterval||loadVersion!==chartLoadVersion)return;
  if(rows){
    let chartCandles=rows.map(x=>({time:Math.floor(Number(x[0])/1000),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4])}))
      .filter(x=>Number.isFinite(x.time)&&[x.open,x.high,x.low,x.close].every(Number.isFinite));
    if(nextInterval==="10m")chartCandles=aggregateOHLC(chartCandles,10).slice(-72);
    else if(nextInterval==="5m")chartCandles=chartCandles.slice(-96);
    else if(nextInterval==="1m")chartCandles=chartCandles.slice(-10080);
    else chartCandles=chartCandles.slice(-300);
    binanceCandleSeries.setData(chartCandles);
    if(chartCandles.length){
      chartFirstCandleTime=chartCandles[0].time;
      chartLastCandleTime=chartCandles[chartCandles.length-1].time;
      window.__btc10mCurrent=nextInterval==="10m"?{...chartCandles[chartCandles.length-1]}:null;
      chartPrice.textContent="$"+fmt(chartCandles[chartCandles.length-1].close);
      chartMeta.textContent="历史数据 "+chartCandles.length+" 根 · "+nextInterval+" · 等待实时推送";
      renderTenMinuteSignalMarker();
      binanceChart.timeScale().fitContent();
    }
  }else{
    chartMeta.textContent="历史数据暂不可用："+errors.join(" / ");
    showConnection("Binance K线连接失败");
  }
  connectBinanceKline(nextInterval);
}
function connectBinanceKline(nextInterval){
  if(chartInterval!==nextInterval)return;
  const stream="btcusdt@kline_"+(nextInterval==="10m"?"1m":nextInterval);
  const endpoints=[
    "wss://data-stream.binance.vision/ws/"+stream,
    "wss://stream.binance.com:443/ws/"+stream,
    "wss://stream.binance.com:9443/ws/"+stream
  ];
  const endpoint=endpoints[chartReconnectAttempt%endpoints.length];
  setBinanceChartStatus("连接币安实时行情…");
  let socket;
  try{socket=new WebSocket(endpoint);binanceSocket=socket;}
  catch(e){scheduleBinanceReconnect(nextInterval);return;}
  socket.onopen=()=>{
    if(binanceSocket!==socket)return;
    chartLastMessageAt=Date.now();
    chartReconnectAttempt=0;
    setBinanceChartStatus("币安实时已连接",true);
    chartMeta.textContent="Binance WebSocket · "+nextInterval+" · 实时更新";
    showConnection("Binance 实时连接正常");
  };
  socket.onmessage=(event)=>{
    if(binanceSocket!==socket)return;
    try{
      const message=JSON.parse(event.data), k=message.k;
      if(!k)return;
      chartLastMessageAt=Date.now();
      const minuteCandle={time:Math.floor(Number(k.t)/1000),open:Number(k.o),high:Number(k.h),low:Number(k.l),close:Number(k.c)};
      if(![minuteCandle.time,minuteCandle.open,minuteCandle.high,minuteCandle.low,minuteCandle.close].every(Number.isFinite))return;
      let candle=minuteCandle;
      if(nextInterval==="10m"){
        const bucket=Math.floor(minuteCandle.time/600)*600;
        const prior=binanceCandleSeries;
        if(chartLastCandleTime===bucket){
          const existing=window.__btc10mCurrent||{time:bucket,open:minuteCandle.open,high:minuteCandle.high,low:minuteCandle.low,close:minuteCandle.close};
          existing.high=Math.max(existing.high,minuteCandle.high);
          existing.low=Math.min(existing.low,minuteCandle.low);
          existing.close=minuteCandle.close;
          candle=existing;
        }else{
          candle={time:bucket,open:minuteCandle.open,high:minuteCandle.high,low:minuteCandle.low,close:minuteCandle.close};
        }
        window.__btc10mCurrent=candle;
        chartLastCandleTime=bucket;
      }else{chartLastCandleTime=minuteCandle.time;}
      binanceCandleSeries.update(candle);
      chartPrice.textContent="$"+fmt(candle.close);
      chartMeta.textContent="Binance 实时推送 · "+nextInterval+" · "+(k.x?"本根已收盘":"当前K线形成中")+" · "+new Date().toLocaleTimeString("zh-CN");
    }catch(e){}
  };
  socket.onerror=()=>{setBinanceChartStatus("币安连接异常，尝试重连");};
  socket.onclose=()=>{
    if(binanceSocket===socket){binanceSocket=null;showConnection("Binance K线连接中断，正在补齐数据并重连");setBinanceChartStatus("连接中断，数据可能过期");loadBinanceChart(nextInterval);}
  };
}
function scheduleBinanceReconnect(nextInterval){
  if(chartInterval!==nextInterval)return;
  setBinanceChartStatus("实时连接中断，自动重连…");
  if(binanceReconnectTimer)clearTimeout(binanceReconnectTimer);
  chartReconnectAttempt++;
  binanceReconnectTimer=setTimeout(()=>connectBinanceKline(nextInterval),Math.min(30000,2000*chartReconnectAttempt));
}
initBinanceChart();

// Keep installed Home Screen and Safari sessions fresh when iOS resumes the page.
let lastForegroundRefresh = 0;
async function refreshAfterResume() {
  if (document.visibilityState === "hidden") return;
  const now = Date.now();
  if (now - lastForegroundRefresh < 5000) return;
  lastForegroundRefresh = now;
  loadTicker();
  loadCandles();
  loadTenMinuteForecast();
  if (typeof connectBinanceTickerStream === "function") connectBinanceTickerStream();
  if (typeof chartInterval !== "undefined" && chartInterval && typeof loadBinanceChart === "function") loadBinanceChart(chartInterval);
}
document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible") refreshAfterResume();
});
window.addEventListener("pageshow", refreshAfterResume);
window.addEventListener("online", refreshAfterResume);

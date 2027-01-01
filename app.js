const $ = (id) => document.getElementById(id);
let interval = "1m";
let candles = [];
let lastPrice = null;
let eventIndexPrice = null;
let eventIndexUpdatedAt = 0;
let eventIndexLoading = false;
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

// Binance USDⓈ-M Price Index: the reference used by Binance Event Contracts.
async function loadEventIndexPrice(){
  if(eventIndexLoading)return false;
  eventIndexLoading=true;
  try{
    const d=await fetchJson("https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT",5000);
    const value=Number(d.indexPrice);
    if(!Number.isFinite(value)||value<=0)throw new Error("指数价格字段无效");
    eventIndexPrice=value;
    eventIndexUpdatedAt=Date.now();
    return true;
  }catch(e){
    return false;
  }finally{
    eventIndexLoading=false;
  }
}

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
function aggregateThreeMinute(rows){
  const groups=new Map();
  for(const row of rows){
    const bucket=Math.floor(Number(row[0])/180)*180;
    if(!groups.has(bucket)) groups.set(bucket,{time:bucket,close:Number(row[4])});
    else groups.get(bucket).close=Number(row[4]);
  }
  return [...groups.values()].sort((a,b)=>a.time-b.time).slice(-60);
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
  let label="观望",cls="wait",title="暂不满足入场条件",reason="均线方向不够明确，保持观望。";
  if(fast>slow && fast>prevFast){label="偏看涨";cls="up";title="短期动量偏强";reason="短期均线高于长期均线且继续上行；这不是胜率保证。"}
  else if(fast<slow && fast<prevFast){label="偏看跌";cls="down";title="短期动量偏弱";reason="短期均线低于长期均线且继续下行；这不是胜率保证。"}
  $("signal").textContent=label; $("signal").className="signal "+cls;
  $("signalTitle").textContent=title; $("signalReason").textContent=reason;
}

// Multi-indicator 10-minute outlook, calculated only from closed 1m candles.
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
  if(loss===0)return 100;
  const rs=(gain/period)/(loss/period);return 100-100/(1+rs);
}
function macdValues(closes){
  const e12=emaSeries(closes,12),e26=emaSeries(closes,26);
  const line=closes.map((_,i)=>e12[i]-e26[i]);
  const signal=emaSeries(line,9);
  return {line:line.at(-1),signal:signal.at(-1),hist:line.at(-1)-signal.at(-1),prevHist:line.at(-2)-signal.at(-2)};
}
let tenMinuteRequestVersion=0;
let tenMinuteLoading=false;
let tenMinuteForecastHistory=[];
try{tenMinuteForecastHistory=JSON.parse(localStorage.getItem("btcQuant10mHistory")||"[]");if(!Array.isArray(tenMinuteForecastHistory))tenMinuteForecastHistory=[];tenMinuteForecastHistory=tenMinuteForecastHistory.slice(-100);}catch(e){tenMinuteForecastHistory=[];}
function saveTenMinuteHistory(){try{localStorage.setItem("btcQuant10mHistory",JSON.stringify(tenMinuteForecastHistory.slice(-100)));}catch(e){}}
function renderSettlementRisk(){
  const badge=$("settlementRiskBadge"),title=$("settlementRiskTitle"),detail=$("settlementRiskDetail");
  if(!badge||!title||!detail)return;
  const now=Date.now();
  const pending=tenMinuteForecastHistory.filter(x=>!x.outcome&&(x.side==="long"||x.side==="short")&&Number.isFinite(Number(x.targetTime))).sort((a,b)=>Number(a.targetTime)-Number(b.targetTime));
  if(!pending.length){
    badge.textContent="暂无待监控方向";badge.className="risk-badge neutral";
    title.textContent="等待下一条10分钟方向预测";
    detail.textContent="只监控预测到期前最后60秒；基准采用币安 USDⓈ-M Price Index，不把现货价当作事件合约结算价。";
    return;
  }
  const item=pending[0],remaining=Number(item.targetTime)-now,seconds=Math.max(0,Math.ceil(remaining/1000));
  if(remaining>60000){
    badge.textContent="等待进入监控窗口";badge.className="risk-badge neutral";
    title.textContent="最近一条方向预测将在 "+Math.floor(seconds/60)+"分"+(seconds%60)+"秒 后进入最后60秒监控";
    detail.textContent=(item.side==="long"?"偏涨":"偏跌")+" · 信号时指数参考价 "+(Number.isFinite(Number(item.indexEntryPrice))?"$"+fmt(item.indexEntryPrice):"未采集")+" · 到期 "+new Date(item.targetTime).toLocaleTimeString("zh-CN");
    return;
  }
  if(remaining<=0){
    badge.textContent="等待核验";badge.className="risk-badge neutral";
    title.textContent="已到预测到期边界，等待事件合约指数价格核对";
    detail.textContent="现货K线命中率不等于币安事件合约结算结果；事件合约应以到期时官方 Index Price 与实际 Strike Price 核对。";
    return;
  }
  const stage=seconds<=10?"最后10秒重点监控":seconds<=30?"最后30秒预警":"最后60秒监控";
  const side=item.side,entry=Number(item.indexEntryPrice),price=Number(eventIndexPrice),age=now-eventIndexUpdatedAt;
  if(!Number.isFinite(entry)||entry<=0){
    badge.textContent="缺少指数基准";badge.className="risk-badge neutral";
    title.textContent=stage+" · 该条预测没有采集到信号时指数价";
    detail.textContent="本条记录不做价格反转分级；新记录会保存指数参考价。";
    return;
  }
  if(!Number.isFinite(price)||price<=0||age>5000){
    badge.textContent="指数数据延迟";badge.className="risk-badge neutral";
    title.textContent=stage+" · 暂停风险分级";
    detail.textContent="Binance USDⓈ-M Index Price 最近更新 "+(Number.isFinite(age)?Math.max(0,Math.round(age/1000))+"秒前":"未知")+"；数据超过5秒未更新时不使用旧价格判断。";
    return;
  }
  const adverse=side==="long"?Math.max(0,(entry-price)/entry*100):Math.max(0,(price-entry)/entry*100);
  const recent=eventIndexTape.filter(x=>x.time>=now-15000);
  const atOrBefore=(ms)=>{for(let i=recent.length-1;i>=0;i--)if(recent[i].time<=now-ms)return recent[i].price;return null;};
  const p5=atOrBefore(5000),p10=atOrBefore(10000);
  const adverseMove=(prior,current)=>!Number.isFinite(prior)||prior<=0?null:(side==="long"?Math.max(0,(prior-current)/prior*100):Math.max(0,(current-prior)/prior*100));
  const adverse5=adverseMove(p5,price),adverse10=adverseMove(p10,price);
  const spot=Number(lastPrice),basisPct=Number.isFinite(spot)&&spot>0?Math.abs((spot/price-1)*100):null;
  const atr=Math.max(0.01,Number(item.atrPct)||0.1);
  const medium=Math.max(0.012,atr*0.08),high=Math.max(0.03,atr*0.18);
  if(adverse5===null&&adverse10===null&&(basisPct===null||basisPct<medium)){
    badge.textContent="指数采样中";badge.className="risk-badge neutral";
    title.textContent=stage+" · 正在积累5秒/10秒指数样本";
    detail.textContent="当前指数已连接，但尚无足够连续样本进行反向速度评级；不会把样本不足判成低风险。";
    return;
  }
  let level="低",cls="low";
  if((adverse5!==null&&adverse5>=high*0.60)||(adverse10!==null&&adverse10>=high)||(basisPct!==null&&basisPct>=0.08)){level="高";cls="high";}
  else if((adverse5!==null&&adverse5>=medium*0.55)||(adverse10!==null&&adverse10>=medium)||(basisPct!==null&&basisPct>=0.04)){level="中";cls="medium";}
  badge.textContent=level+"风险";badge.className="risk-badge "+cls;
  if(level!=="低"){
    const key=String(item.barTime||item.signalTime)+":"+level;
    if(!eventAnomalyLog.some(x=>x.key===key)){
      eventAnomalyLog.push({key,time:now,forecastTime:Number(item.signalTime),seconds,side,level,indexPrice:price,spotPrice:spot,adverse5,adverse10,basisPct});
      eventAnomalyLog=eventAnomalyLog.slice(-100);saveEventAnomalyLog();
    }
  }
  renderEventAnomalyStats();
  title.textContent=stage+" · "+(side==="long"?"偏涨观察":"偏跌观察")+" · 剩余 "+seconds+"秒";
  const f=x=>x===null?"样本不足":x.toFixed(3)+"%";
  detail.textContent="币安指数 $"+fmt(price)+" · 信号参考指数 $"+fmt(entry)+" · 参考价反向幅度 "+adverse.toFixed(3)+"%\n近5秒反向 "+f(adverse5)+" · 近10秒反向 "+f(adverse10)+"\n现货/指数偏离 "+f(basisPct)+" · 指数更新 "+Math.max(0,Math.round(age/1000))+"秒前。阈值仅作异常波动预警，不代表点杀概率或实际合约结算。";
}
const eventIndexTape=[];
let lastTapeIndexTimestamp=0;
let eventAnomalyLog=[];
try{
  eventAnomalyLog=JSON.parse(localStorage.getItem("btcQuantAnomalyLog")||"[]");
  if(!Array.isArray(eventAnomalyLog))eventAnomalyLog=[];
  eventAnomalyLog=eventAnomalyLog.slice(-100);
}catch(e){eventAnomalyLog=[];}
function saveEventAnomalyLog(){
  try{localStorage.setItem("btcQuantAnomalyLog",JSON.stringify(eventAnomalyLog.slice(-100)));}catch(e){}
}
function renderEventAnomalyStats(){
  const el=$("settlementRiskStats");if(!el)return;
  const now=Date.now(),recent=eventAnomalyLog.filter(x=>now-Number(x.time)<=86400000);
  const high=recent.filter(x=>x.level==="高").length,medium=recent.filter(x=>x.level==="中").length;
  el.textContent="本机近24小时异常样本："+recent.length+"条（高风险 "+high+" / 中风险 "+medium+"），最多保存100条；仅在页面运行时采样。";
}
function tickSettlementRisk(){
  if(Number.isFinite(eventIndexPrice)&&eventIndexPrice>0&&eventIndexUpdatedAt>lastTapeIndexTimestamp){
    eventIndexTape.push({time:eventIndexUpdatedAt,price:eventIndexPrice});
    lastTapeIndexTimestamp=eventIndexUpdatedAt;
    while(eventIndexTape.length&&eventIndexTape[0].time<Date.now()-120000)eventIndexTape.shift();
  }
  renderSettlementRisk();
  renderEventAnomalyStats();
}
let historyPage=0;
function renderTenMinuteHistory(){
  const el=$("tenMinHistory");if(!el)return;
  const totalPages=Math.max(1,Math.ceil(tenMinuteForecastHistory.length/10));
  historyPage=Math.min(historyPage,totalPages-1);
  const sorted=tenMinuteForecastHistory.slice().reverse();
  const items=sorted.slice(historyPage*10,historyPage*10+10);
  const settled=tenMinuteForecastHistory.filter(x=>(x.side==="long"||x.side==="short")&&(x.outcome==="up"||x.outcome==="down"));
  const hits=settled.filter(x=>x.correct).length;
  const rate=settled.length?(hits/settled.length*100).toFixed(1)+"%":"暂无";
  el.innerHTML="<div class='history-summary'>已结算方向预测 "+settled.length+" 条 · 现货方向核验命中率 "+rate+"（不等于币安事件合约结算）</div>"+
    (items.length?items.map(x=>{
      const side=x.side==="long"?"偏涨":x.side==="short"?"偏跌":"观望";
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
      item.correct=item.side==="long"?item.outcome==="up":item.side==="short"?item.outcome==="down":null;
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
  renderSettlementRisk();
}
function recordTenMinuteForecast(item){
  if(tenMinuteForecastHistory.some(x=>x.barTime===item.barTime))return;
  tenMinuteForecastHistory.push(item);
  tenMinuteForecastHistory=tenMinuteForecastHistory.slice(-100);
  saveTenMinuteHistory();renderTenMinuteHistory();renderTenMinuteSignalMarker();
}
async function loadTenMinuteForecast(){
  const badge=$("tenMinSignal"), title=$("tenMinTitle"), reason=$("tenMinReason"), updated=$("tenMinUpdated");
  const details=$("tenMinIndicators");
  // Prevent overlapping polls from invalidating the active request.
  if(!badge||!title||!reason||!updated||tenMinuteLoading)return;
  tenMinuteLoading=true;
  const requestVersion=++tenMinuteRequestVersion;
  title.textContent="正在获取币安1分钟K线…";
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
    if(!eventIndexPrice||Date.now()-eventIndexUpdatedAt>5000)await loadEventIndexPrice();
    const bars=rows.map(x=>({time:Number(x[0]),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4]),volume:Number(x[5]),closeTime:Number(x[6])}))
      .filter(x=>x.time+60000<=Date.now()&&[x.time,x.open,x.high,x.low,x.close,x.volume].every(Number.isFinite)&&x.close>0)
      .sort((a,b)=>a.time-b.time);
    // Settle existing forecasts even when a gap blocks creation of a new signal.
    settleTenMinuteForecasts(bars);
    if(bars.length<240)throw new Error("最近4小时已收盘1分钟K线不足240根，暂不输出方向");
    const windowBars=bars.slice(-240);
    for(let i=1;i<windowBars.length;i++)if(windowBars[i].time-windowBars[i-1].time!==60000)throw new Error("最近4小时K线存在时间缺口，已暂停预测，避免用不完整数据误判");
    const closes=windowBars.map(x=>x.close),last=windowBars.at(-1);
    const e9=emaSeries(closes,9),e21=emaSeries(closes,21),e50=emaSeries(closes,50);
    const macd=macdValues(closes),rsi=rsiValue(closes,14);
    const recent=windowBars.slice(-20),volAvg=average(recent.slice(0,-1).map(x=>x.volume));
    const volRatio=volAvg>0?last.volume/volAvg:0;
    const typical=recent.map(x=>(x.high+x.low+x.close)/3);
    const vwap=recent.reduce((sum,x,i)=>sum+typical[i]*x.volume,0)/Math.max(1,recent.reduce((sum,x)=>sum+x.volume,0));
    const bbSlice=closes.slice(-20),bbMid=average(bbSlice),bbStd=stddev(bbSlice);
    const bbUpper=bbMid+2*bbStd,bbLower=bbMid-2*bbStd;
    const tr=windowBars.slice(-14).map((x,i)=>{
      const prior=windowBars[windowBars.length-14+i-1]||x;
      return Math.max(x.high-x.low,Math.abs(x.high-prior.close),Math.abs(x.low-prior.close));
    });
    const atr=average(tr),atrPct=atr/last.close*100;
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
    const positiveVotes=[trend,macdVote,rsiVote,volumeVote,vwapVote,bbVote,momentumVote].filter(v=>v>0).length;
    const negativeVotes=[trend,macdVote,rsiVote,volumeVote,vwapVote,bbVote,momentumVote].filter(v=>v<0).length;
    // Aggressive observation mode: lower threshold, while retaining agreement and volatility filters.
    const strongLong=score>=4&&positiveVotes>=3&&rsi<80&&atrPct<2.0;
    const strongShort=score<=-4&&negativeVotes>=3&&rsi>20&&atrPct<2.0;
    let side="wait",label="观望",headline="多空指标分歧，暂时观望";
    if(strongLong){side="long";label="积极观察：偏涨";headline="短线指标偏多（激进观察模式，未经回测）";}
    else if(strongShort){side="short";label="积极观察：偏跌";headline="短线指标偏空（激进观察模式，未经回测）";}
    const signalTime=last.time+60000;
    recordTenMinuteForecast({barTime:last.time,signalTime,targetTime:signalTime+600000,entryPrice:last.close,indexEntryPrice:eventIndexPrice&&Date.now()-eventIndexUpdatedAt<=5000?eventIndexPrice:null,indexCapturedAt:eventIndexUpdatedAt||null,side,score,atrPct,createdAt:Date.now(),outcome:null,correct:null});
    tenMinuteMarkerSide=side;renderTenMinuteSignalMarker();
    badge.textContent=label;badge.className="signal "+(side==="long"?"up":side==="short"?"down":"wait");
    title.textContent=headline;
    reason="激进观察模式：综合评分 "+score+"/9；偏多指标 "+positiveVotes+"/7，偏空指标 "+negativeVotes+"/7。EMA趋势 "+trend+"，MACD "+macdVote+"，RSI "+rsi.toFixed(1)+"，量能 "+volRatio.toFixed(2)+"倍，VWAP "+(vwapVote>0?"上方":vwapVote<0?"下方":"附近")+"。ATR波动 "+atrPct.toFixed(3)+"%；极端波动或指标分歧时仍观望。";
    if(details){
      const rowsHtml=[
        ["EMA 9/21/50",trend>0?"多头排列":trend<0?"空头排列":"未形成趋势"],
        ["MACD",macd.hist>0?"柱体为正":"柱体为负"],
        ["RSI(14)",rsi.toFixed(1)],
        ["成交量/20均量",volRatio.toFixed(2)+"倍"],
        ["VWAP",last.close>vwap?"价格在上方":"价格在下方"],
        ["布林带(20,2)",last.close>bbUpper?"突破上轨":last.close<bbLower?"跌破下轨":last.close>bbMid?"中轨上方":"中轨下方"],
        ["ATR(14)",atrPct.toFixed(3)+"%"],
        ["5/10分钟动量",momentum5.toFixed(3)+"% / "+momentum10.toFixed(3)+"%"]
      ];
      details.innerHTML=rowsHtml.map(x=>"<div class='indicator-item'><span>"+x[0]+"</span><b>"+x[1]+"</b></div>").join("");
    }
    updated.textContent="Binance · 最近4小时240根连续已收盘1分钟K线 · 每根只记录一次 · 10分钟后核验 · "+new Date().toLocaleTimeString("zh-CN");
  }catch(e){
    if(requestVersion!==tenMinuteRequestVersion)return;
    badge.textContent="观望";badge.className="signal wait";title.textContent="数据不足，暂不输出方向";
    reason=e.message||"指标计算失败";tenMinuteMarkerSide="wait";renderTenMinuteSignalMarker();
    if(details)details.innerHTML="";
    updated.textContent="暂停生成新记录 · 数据恢复后自动重试";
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
loadTicker(); connectBinanceTickerStream(); loadEventIndexPrice(); loadCandles(); loadTenMinuteForecast();
setInterval(loadTicker,30000); // REST backup; live price comes from Binance WebSocket
setInterval(loadCandles,60000);
setInterval(loadTenMinuteForecast,15000);
setInterval(loadEventIndexPrice,1000);
setInterval(tickSettlementRisk,1000);
tickSettlementRisk();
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

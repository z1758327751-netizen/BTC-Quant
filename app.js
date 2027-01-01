const $ = (id) => document.getElementById(id);
let interval = "1m";
let candles = [];
let lastPrice = null;
let paperPosition = null;
let paperBalance = 10000;
function savePaperState(){try{localStorage.setItem('btcQuantPaper',JSON.stringify({balance:paperBalance,position:paperPosition}));}catch(e){}}
function renderPaperState(){
  $('balance').textContent=fmt(paperBalance)+' USDT';
  $('position').textContent=paperPosition?(paperPosition.side==='long'?'看涨':'看跌')+' @ 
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
function aggregateThreeMinute(rows){
  const groups=new Map();
  for(const row of rows){
    const bucket=Math.floor(Number(row[0])/180)*180;
    if(!groups.has(bucket)) groups.set(bucket,{time:bucket,close:Number(row[4])});
    else groups.get(bucket).close=Number(row[4]);
  }
  return [...groups.values()].sort((a,b)=>a.time-b.time).slice(-60);
}
async function getBinanceCandles(requestedInterval){
  const selectedInterval=requestedInterval||interval;
  const sourceInterval=selectedInterval==="10m"?"1m":selectedInterval;
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600",
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600"
  ];
  let rows=null, errors=[];
  for(const url of urls){
    try{
      const data=await fetchJson(url,10000);
      if(!Array.isArray(data)||data.length<30)throw new Error("K线数据不足");
      rows=data;break;
    }catch(e){errors.push(url.includes("data-api")?"公共备用节点："+(e.message||"失败"):"主节点："+(e.message||"失败"));}
  }
  if(!rows)throw new Error(errors.join("；")||"Binance 主备K线接口均不可用");
  const normalized=rows.map(x=>({time:Number(x[0])/1000,open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4])}));
  const intervalMs=selectedInterval==="10m"?600000:selectedInterval==="5m"?300000:selectedInterval==="3m"?180000:60000;
  const closed=normalized.filter(x=>x.time*1000+intervalMs<=Date.now());
  const complete=selectedInterval==="10m"?aggregateOHLC(closed,10).filter(x=>x.time*1000+600000<=Date.now()):closed;
  return complete.slice(-60);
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
async function loadTenMinuteForecast(){
  const badge=$("tenMinSignal"), title=$("tenMinTitle"), reason=$("tenMinReason"), updated=$("tenMinUpdated");
  const details=$("tenMinIndicators");
  if(!badge||!title||!reason||!updated)return;
  title.textContent="正在计算多指标…";
  let rows=null,sourceName="",errors=[];
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=300",
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=300"
  ];
  for(let i=0;i<urls.length;i++){
    try{
      const data=await fetchJson(urls[i],10000);
      if(!Array.isArray(data)||data.length<240)throw new Error("最近4小时1分钟K线不足240根");
      rows=data;sourceName=i===0?"Binance公共数据节点":"Binance主节点";break;
    }catch(e){errors.push(e.message||"请求失败");}
  }
  try{
    if(!rows)throw new Error(errors.join("；")||"没有可用行情数据");
    const nowMinute=Math.floor(Date.now()/60000)*60000;
    const bars=rows.map(x=>({
      time:Number(x[0]),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),
      close:Number(x[4]),volume:Number(x[5]),closeTime:Number(x[6])
    })).filter(x=>x.time<nowMinute&&[x.open,x.high,x.low,x.close,x.volume].every(Number.isFinite)&&x.close>0)
      .sort((a,b)=>a.time-b.time).slice(-240);
    if(bars.length<240)throw new Error("最近4小时已收盘1分钟K线不足240根，暂不输出方向");
    const closes=bars.map(x=>x.close), last=bars.at(-1), prev=bars.at(-2);
    const e9=emaSeries(closes,9),e21=emaSeries(closes,21),e50=emaSeries(closes,50);
    const macd=macdValues(closes),rsi=rsiValue(closes,14);
    const recent=bars.slice(-20),volAvg=average(recent.slice(0,-1).map(x=>x.volume));
    const volRatio=volAvg>0?last.volume/volAvg:0;
    const typical=recent.map(x=>(x.high+x.low+x.close)/3);
    const vwap=recent.reduce((sum,x,i)=>sum+typical[i]*x.volume,0)/
      Math.max(1,recent.reduce((sum,x)=>sum+x.volume,0));
    const bbSlice=closes.slice(-20),bbMid=average(bbSlice),bbStd=stddev(bbSlice);
    const bbUpper=bbMid+2*bbStd,bbLower=bbMid-2*bbStd;
    const tr=bars.slice(-14).map((x,i)=>{
      const prior=bars[bars.length-14+i-1]||x;
      return Math.max(x.high-x.low,Math.abs(x.high-prior.close),Math.abs(x.low-prior.close));
    });
    const atr=average(tr),atrPct=atr/last.close*100;
    const momentum5=(last.close/bars.at(-6).close-1)*100;
    const momentum10=(last.close/bars.at(-11).close-1)*100;

    // Weighted, capped votes. Correlated indicators are grouped to avoid double counting.
    const trend=last.close>e9.at(-1)&&e9.at(-1)>e21.at(-1)&&e21.at(-1)>e50.at(-1)?2:
      last.close<e9.at(-1)&&e9.at(-1)<e21.at(-1)&&e21.at(-1)<e50.at(-1)?-2:0;
    const macdVote=macd.hist>0&&macd.hist>macd.prevHist&&macd.line>macd.signal?2:
      macd.hist<0&&macd.hist<macd.prevHist&&macd.line<macd.signal?-2:0;
    const rsiVote=rsi>=52&&rsi<=68?1:rsi<=48&&rsi>=32?-1:0;
    const volumeVote=volRatio>=1.2?(last.close>last.open?1:last.close<last.open?-1:0):0;
    const vwapVote=last.close>vwap?1:last.close<vwap?-1:0;
    const bbVote=last.close>bbMid&&last.close<bbUpper?1:last.close<bbMid&&last.close>bbLower?-1:0;
    const momentumVote=momentum5>0.025&&momentum10>0.04?1:
      momentum5< -0.025&&momentum10< -0.04?-1:0;
    const score=trend+macdVote+rsiVote+volumeVote+vwapVote+bbVote+momentumVote;
    const maxScore=9;
    const strongLong=score>=6&&trend>0&&macdVote>0&&volumeVote>=0&&rsi<72;
    const strongShort=score<=-6&&trend<0&&macdVote<0&&volumeVote<=0&&rsi>28;
    let side="wait",label="观望",headline="多指标尚未形成一致方向";
    if(strongLong){side="long";label="仅观察：偏涨";headline="多指标共振：上涨倾向（未经回测，仅观察）";}
    else if(strongShort){side="short";label="仅观察：偏跌";headline="多指标共振：下跌倾向（未经回测，仅观察）";}
    tenMinuteMarkerSide=side;renderTenMinuteSignalMarker();
    badge.textContent=label;badge.className="signal "+(side==="long"?"up":side==="short"?"down":"wait");
    title.textContent=headline;
    reason="综合评分 "+score+"/"+maxScore+"（负分偏空）；EMA趋势 "+trend+
      "，MACD "+macdVote+"，RSI "+rsi.toFixed(1)+"，量能 "+volRatio.toFixed(2)+
      "倍，VWAP "+(vwapVote>0?"上方":vwapVote<0?"下方":"附近")+"。"+
      (atrPct>0.45?"当前波动偏高，信号需谨慎。":"");
    if(details){
      const rowsHtml=[
        ["EMA 9/21/50",trend>0?"多头排列":trend<0?"空头排列":"未形成趋势"],
        ["MACD",macd.hist>0?"柱体为正": "柱体为负"],
        ["RSI(14)",rsi.toFixed(1)],
        ["成交量/20均量",volRatio.toFixed(2)+"倍"],
        ["VWAP",last.close>vwap?"价格在上方":"价格在下方"],
        ["布林带(20,2)",last.close>bbUpper?"突破上轨":last.close<bbLower?"跌破下轨":last.close>bbMid?"中轨上方":"中轨下方"],
        ["ATR(14)",atrPct.toFixed(3)+"%"],
        ["5/10分钟动量",momentum5.toFixed(3)+"% / "+momentum10.toFixed(3)+"%"]
      ];
      details.innerHTML=rowsHtml.map(x=>"<div class='indicator-item'><span>"+x[0]+"</span><b>"+x[1]+"</b></div>").join("");
    }
    updated.textContent="数据源："+sourceName+" · 最近4小时 "+bars.length+"根已收盘1分钟K线 · 更新："+new Date().toLocaleTimeString("zh-CN")+" · 评分不是胜率";
  }catch(e){
    badge.textContent="观望";badge.className="signal wait";title.textContent="数据不足，暂不发出交易方向";
    reason=e.message||"指标计算失败";tenMinuteMarkerSide="wait";renderTenMinuteSignalMarker();
    if(details)details.innerHTML="";
    updated.textContent="每分钟自动重试 · 需要完整240根已收盘1分钟K线，不使用未收盘K线";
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
setInterval(loadCandles,15000);
setInterval(loadTenMinuteForecast,15000);
setInterval(()=>{if(chartLastMessageAt&&Date.now()-chartLastMessageAt>20000){setBinanceChartStatus("数据可能过期，正在重连");if(chartInterval)loadBinanceChart(chartInterval);}},10000);


// Binance live candlestick chart: REST history + WebSocket live kline updates.
let binanceChart=null, binanceCandleSeries=null, binanceSocket=null, binanceReconnectTimer=null;
let chartInterval=null, chartLastCandleTime=null, chartReconnectAttempt=0, chartMarkersApi=null, tenMinuteMarkerSide="wait", chartLoadVersion=0, chartLastMessageAt=0;
const chartStatus=$("binanceChartStatus"), chartMeta=$("chartMeta"), chartPrice=$("chartPrice");
function renderTenMinuteSignalMarker(){
  if(!binanceCandleSeries || !window.LightweightCharts || !chartLastCandleTime)return;
  if(!chartMarkersApi && typeof LightweightCharts.createSeriesMarkers==="function"){
    chartMarkersApi=LightweightCharts.createSeriesMarkers(binanceCandleSeries,[]);
  }
  if(!chartMarkersApi || typeof chartMarkersApi.setMarkers!=="function")return;
  const markers=[];
  if(false && (tenMinuteMarkerSide==="long" || tenMinuteMarkerSide==="short")){
    const isLong=tenMinuteMarkerSide==="long";
    markers.push({
      time:chartLastCandleTime,
      position:isLong?"belowBar":"aboveBar",
      color:isLong?"#20d6a2":"#ff6476",
      shape:isLong?"arrowUp":"arrowDown",
      text:isLong?"10分钟观察偏涨":"10分钟观察偏跌",
      size:2
    });
  }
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
  chartLastCandleTime=null;
  setBinanceChartStatus("加载币安历史数据…");
  const sourceInterval=nextInterval==="10m"?"1m":nextInterval;
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600",
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600"
  ];
  let rows=null, errors=[];
  for(const url of urls){
    try{
      const data=await fetchJson(url,12000);
      if(!Array.isArray(data)||!data.length)throw new Error("历史K线为空");
      rows=data;break;
    }catch(e){errors.push(e.message||"请求失败");}
  }
  if(chartInterval!==nextInterval||loadVersion!==chartLoadVersion)return;
  if(rows){
    let chartCandles=rows.map(x=>({time:Math.floor(Number(x[0])/1000),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4])}))
      .filter(x=>Number.isFinite(x.time)&&[x.open,x.high,x.low,x.close].every(Number.isFinite));
    if(nextInterval==="10m")chartCandles=aggregateOHLC(chartCandles,10).slice(-60);
    else chartCandles=chartCandles.slice(-300);
    binanceCandleSeries.setData(chartCandles);
    if(chartCandles.length){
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
+fmt(paperPosition.price)+' · 100 USDT':'暂无';
  $('paperClose').disabled=!paperPosition;
  if(paperPosition&&lastPrice){const pnl=(lastPrice-paperPosition.price)*paperPosition.quantity*(paperPosition.side==='long'?1:-1);$('paperNote').textContent='浮动盈亏：'+(pnl>=0?'+':'')+fmt(pnl)+' USDT · 未平仓';}
}
function restorePaperState(){try{const saved=JSON.parse(localStorage.getItem('btcQuantPaper')||'null');if(saved&&Number.isFinite(saved.balance)&&saved.balance>=0){paperBalance=saved.balance;paperPosition=saved.position||null;}}catch(e){}renderPaperState();}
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
async function getBinanceCandles(requestedInterval){
  const selectedInterval=requestedInterval||interval;
  const sourceInterval=selectedInterval==="10m"?"1m":selectedInterval;
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600",
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600"
  ];
  let rows=null, errors=[];
  for(const url of urls){
    try{
      const data=await fetchJson(url,10000);
      if(!Array.isArray(data)||data.length<30)throw new Error("K线数据不足");
      rows=data;break;
    }catch(e){errors.push(url.includes("data-api")?"公共备用节点："+(e.message||"失败"):"主节点："+(e.message||"失败"));}
  }
  if(!rows)throw new Error(errors.join("；")||"Binance 主备K线接口均不可用");
  const normalized=rows.map(x=>({time:Number(x[0])/1000,open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4])}));
  const intervalMs=selectedInterval==="10m"?600000:selectedInterval==="5m"?300000:selectedInterval==="3m"?180000:60000;
  const closed=normalized.filter(x=>x.time*1000+intervalMs<=Date.now());
  const complete=selectedInterval==="10m"?aggregateOHLC(closed,10).filter(x=>x.time*1000+600000<=Date.now()):closed;
  return complete.slice(-60);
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
async function loadTenMinuteForecast(){
  const badge=$("tenMinSignal"), title=$("tenMinTitle"), reason=$("tenMinReason"), updated=$("tenMinUpdated");
  const details=$("tenMinIndicators");
  if(!badge||!title||!reason||!updated)return;
  title.textContent="正在计算多指标…";
  let rows=null,sourceName="",errors=[];
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=300",
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=300"
  ];
  for(let i=0;i<urls.length;i++){
    try{
      const data=await fetchJson(urls[i],10000);
      if(!Array.isArray(data)||data.length<240)throw new Error("最近4小时1分钟K线不足240根");
      rows=data;sourceName=i===0?"Binance公共数据节点":"Binance主节点";break;
    }catch(e){errors.push(e.message||"请求失败");}
  }
  try{
    if(!rows)throw new Error(errors.join("；")||"没有可用行情数据");
    const nowMinute=Math.floor(Date.now()/60000)*60000;
    const bars=rows.map(x=>({
      time:Number(x[0]),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),
      close:Number(x[4]),volume:Number(x[5]),closeTime:Number(x[6])
    })).filter(x=>x.time<nowMinute&&[x.open,x.high,x.low,x.close,x.volume].every(Number.isFinite)&&x.close>0)
      .sort((a,b)=>a.time-b.time).slice(-240);
    if(bars.length<240)throw new Error("最近4小时已收盘1分钟K线不足240根，暂不输出方向");
    const closes=bars.map(x=>x.close), last=bars.at(-1), prev=bars.at(-2);
    const e9=emaSeries(closes,9),e21=emaSeries(closes,21),e50=emaSeries(closes,50);
    const macd=macdValues(closes),rsi=rsiValue(closes,14);
    const recent=bars.slice(-20),volAvg=average(recent.slice(0,-1).map(x=>x.volume));
    const volRatio=volAvg>0?last.volume/volAvg:0;
    const typical=recent.map(x=>(x.high+x.low+x.close)/3);
    const vwap=recent.reduce((sum,x,i)=>sum+typical[i]*x.volume,0)/
      Math.max(1,recent.reduce((sum,x)=>sum+x.volume,0));
    const bbSlice=closes.slice(-20),bbMid=average(bbSlice),bbStd=stddev(bbSlice);
    const bbUpper=bbMid+2*bbStd,bbLower=bbMid-2*bbStd;
    const tr=bars.slice(-14).map((x,i)=>{
      const prior=bars[bars.length-14+i-1]||x;
      return Math.max(x.high-x.low,Math.abs(x.high-prior.close),Math.abs(x.low-prior.close));
    });
    const atr=average(tr),atrPct=atr/last.close*100;
    const momentum5=(last.close/bars.at(-6).close-1)*100;
    const momentum10=(last.close/bars.at(-11).close-1)*100;

    // Weighted, capped votes. Correlated indicators are grouped to avoid double counting.
    const trend=last.close>e9.at(-1)&&e9.at(-1)>e21.at(-1)&&e21.at(-1)>e50.at(-1)?2:
      last.close<e9.at(-1)&&e9.at(-1)<e21.at(-1)&&e21.at(-1)<e50.at(-1)?-2:0;
    const macdVote=macd.hist>0&&macd.hist>macd.prevHist&&macd.line>macd.signal?2:
      macd.hist<0&&macd.hist<macd.prevHist&&macd.line<macd.signal?-2:0;
    const rsiVote=rsi>=52&&rsi<=68?1:rsi<=48&&rsi>=32?-1:0;
    const volumeVote=volRatio>=1.2?(last.close>last.open?1:last.close<last.open?-1:0):0;
    const vwapVote=last.close>vwap?1:last.close<vwap?-1:0;
    const bbVote=last.close>bbMid&&last.close<bbUpper?1:last.close<bbMid&&last.close>bbLower?-1:0;
    const momentumVote=momentum5>0.025&&momentum10>0.04?1:
      momentum5< -0.025&&momentum10< -0.04?-1:0;
    const score=trend+macdVote+rsiVote+volumeVote+vwapVote+bbVote+momentumVote;
    const maxScore=9;
    const strongLong=score>=6&&trend>0&&macdVote>0&&volumeVote>=0&&rsi<72;
    const strongShort=score<=-6&&trend<0&&macdVote<0&&volumeVote<=0&&rsi>28;
    let side="wait",label="观望",headline="多指标尚未形成一致方向";
    if(strongLong){side="long";label="仅观察：偏涨";headline="多指标共振：上涨倾向（未经回测，仅观察）";}
    else if(strongShort){side="short";label="仅观察：偏跌";headline="多指标共振：下跌倾向（未经回测，仅观察）";}
    tenMinuteMarkerSide=side;renderTenMinuteSignalMarker();
    badge.textContent=label;badge.className="signal "+(side==="long"?"up":side==="short"?"down":"wait");
    title.textContent=headline;
    reason="综合评分 "+score+"/"+maxScore+"（负分偏空）；EMA趋势 "+trend+
      "，MACD "+macdVote+"，RSI "+rsi.toFixed(1)+"，量能 "+volRatio.toFixed(2)+
      "倍，VWAP "+(vwapVote>0?"上方":vwapVote<0?"下方":"附近")+"。"+
      (atrPct>0.45?"当前波动偏高，信号需谨慎。":"");
    if(details){
      const rowsHtml=[
        ["EMA 9/21/50",trend>0?"多头排列":trend<0?"空头排列":"未形成趋势"],
        ["MACD",macd.hist>0?"柱体为正": "柱体为负"],
        ["RSI(14)",rsi.toFixed(1)],
        ["成交量/20均量",volRatio.toFixed(2)+"倍"],
        ["VWAP",last.close>vwap?"价格在上方":"价格在下方"],
        ["布林带(20,2)",last.close>bbUpper?"突破上轨":last.close<bbLower?"跌破下轨":last.close>bbMid?"中轨上方":"中轨下方"],
        ["ATR(14)",atrPct.toFixed(3)+"%"],
        ["5/10分钟动量",momentum5.toFixed(3)+"% / "+momentum10.toFixed(3)+"%"]
      ];
      details.innerHTML=rowsHtml.map(x=>"<div class='indicator-item'><span>"+x[0]+"</span><b>"+x[1]+"</b></div>").join("");
    }
    updated.textContent="数据源："+sourceName+" · 最近4小时 "+bars.length+"根已收盘1分钟K线 · 更新："+new Date().toLocaleTimeString("zh-CN")+" · 评分不是胜率";
  }catch(e){
    badge.textContent="观望";badge.className="signal wait";title.textContent="数据不足，暂不发出交易方向";
    reason=e.message||"指标计算失败";tenMinuteMarkerSide="wait";renderTenMinuteSignalMarker();
    if(details)details.innerHTML="";
    updated.textContent="每分钟自动重试 · 需要完整240根已收盘1分钟K线，不使用未收盘K线";
  }
}

document.querySelectorAll(".tab").forEach(b=>b.addEventListener("click",()=>{
  document.querySelectorAll(".tab").forEach(x=>x.classList.remove("active"));
  b.classList.add("active"); interval=b.dataset.interval; loadCandles(); loadBinanceChart(interval);
}));
function openPaper(side){
  if(!lastPrice){$("paperNote").textContent="当前没有可用行情，暂不能模拟开仓。";return}
  if(paperPosition){$("paperNote").textContent="已有模拟持仓，请先在后续版本中平仓或重置。";return}
  paperPosition={side,price:lastPrice};
  $("position").textContent=(side==="long"?"看涨":"看跌")+" @ $"+fmt(lastPrice);
  $("paperNote").textContent="已记录模拟开仓参考价；本版本尚未计算结算盈亏。";
}
$("paperLong").addEventListener("click",()=>openPaper("long"));
$("paperShort").addEventListener("click",()=>openPaper("short"));
loadTicker(); connectBinanceTickerStream(); loadCandles(); loadTenMinuteForecast();
setInterval(loadTicker,30000); // REST backup; live price comes from Binance WebSocket
setInterval(loadCandles,15000);
setInterval(loadTenMinuteForecast,15000);
setInterval(()=>{if(chartLastMessageAt&&Date.now()-chartLastMessageAt>20000){setBinanceChartStatus("数据可能过期，正在重连");if(chartInterval)loadBinanceChart(chartInterval);}},10000);


// Binance live candlestick chart: REST history + WebSocket live kline updates.
let binanceChart=null, binanceCandleSeries=null, binanceSocket=null, binanceReconnectTimer=null;
let chartInterval=null, chartLastCandleTime=null, chartReconnectAttempt=0, chartMarkersApi=null, tenMinuteMarkerSide="wait", chartLoadVersion=0, chartLastMessageAt=0;
const chartStatus=$("binanceChartStatus"), chartMeta=$("chartMeta"), chartPrice=$("chartPrice");
function renderTenMinuteSignalMarker(){
  if(!binanceCandleSeries || !window.LightweightCharts || !chartLastCandleTime)return;
  if(!chartMarkersApi && typeof LightweightCharts.createSeriesMarkers==="function"){
    chartMarkersApi=LightweightCharts.createSeriesMarkers(binanceCandleSeries,[]);
  }
  if(!chartMarkersApi || typeof chartMarkersApi.setMarkers!=="function")return;
  const markers=[];
  if(false && (tenMinuteMarkerSide==="long" || tenMinuteMarkerSide==="short")){
    const isLong=tenMinuteMarkerSide==="long";
    markers.push({
      time:chartLastCandleTime,
      position:isLong?"belowBar":"aboveBar",
      color:isLong?"#20d6a2":"#ff6476",
      shape:isLong?"arrowUp":"arrowDown",
      text:isLong?"10分钟观察偏涨":"10分钟观察偏跌",
      size:2
    });
  }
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
  chartLastCandleTime=null;
  setBinanceChartStatus("加载币安历史数据…");
  const sourceInterval=nextInterval==="10m"?"1m":nextInterval;
  const urls=[
    "https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600",
    "https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+sourceInterval+"&limit=600"
  ];
  let rows=null, errors=[];
  for(const url of urls){
    try{
      const data=await fetchJson(url,12000);
      if(!Array.isArray(data)||!data.length)throw new Error("历史K线为空");
      rows=data;break;
    }catch(e){errors.push(e.message||"请求失败");}
  }
  if(chartInterval!==nextInterval||loadVersion!==chartLoadVersion)return;
  if(rows){
    let chartCandles=rows.map(x=>({time:Math.floor(Number(x[0])/1000),open:Number(x[1]),high:Number(x[2]),low:Number(x[3]),close:Number(x[4])}))
      .filter(x=>Number.isFinite(x.time)&&[x.open,x.high,x.low,x.close].every(Number.isFinite));
    if(nextInterval==="10m")chartCandles=aggregateOHLC(chartCandles,10).slice(-60);
    else chartCandles=chartCandles.slice(-300);
    binanceCandleSeries.setData(chartCandles);
    if(chartCandles.length){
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

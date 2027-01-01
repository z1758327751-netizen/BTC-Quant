const $ = (id) => document.getElementById(id);
let interval = "1m";
let candles = [];
let lastPrice = null;
let paperPosition = null;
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
async function getBinanceCandles(){
  const sourceInterval=interval==="10m"?"1m":interval;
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
  return interval==="10m"?aggregateOHLC(normalized,10).slice(-60):normalized.slice(-60);
}
async function loadCandles(){
  $("signalTitle").textContent="正在分析币安K线…";
  try{
    candles=await getBinanceCandles();
    $("samples").textContent=candles.length;
    analyze();
  }catch(e){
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

// 10-minute outlook: heuristic vote from 1m closes, not a guaranteed price prediction.
async function loadTenMinuteForecast(){
  const badge=$("tenMinSignal"), title=$("tenMinTitle"), reason=$("tenMinReason"), updated=$("tenMinUpdated");
  if(!badge||!title||!reason||!updated)return;
  title.textContent="正在获取实时K线…";
  let points=null, sourceName="", errors=[];
  // Reuse the page's already-loaded 1m candles first. This avoids a second
  // independent API request failing while the chart/feed is already working.
  if(interval==="1m" && Array.isArray(candles) && candles.length>=12){
    const cached=candles.filter(x=>Number.isFinite(Number(x.time))&&Number.isFinite(Number(x.close))&&Number(x.close)>0);
    if(cached.length>=12){
      points=cached.map(x=>({time:Number(x.time)*1000,close:Number(x.close)}));
      sourceName="页面实时K线缓存";
    }
  }
  const sources=[
    async()=>{
      const rows=await fetchJson("https://data-api.binance.vision/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=20",7000);
      if(!Array.isArray(rows)||rows.length<12)throw new Error("Binance公共数据节点数据不足");
      return rows.map(x=>({time:Number(x[0]),close:Number(x[4])}));
    },
    async()=>{
      const rows=await fetchJson("https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=20",7000);
      if(!Array.isArray(rows)||rows.length<12)throw new Error("Binance主节点数据不足");
      return rows.map(x=>({time:Number(x[0]),close:Number(x[4])}));
    }
  ];
  if(!points){
    for(let i=0;i<sources.length;i++){
      try{points=await sources[i]();sourceName=["Binance","Binance 公共备用节点"][i];break;}
      catch(e){errors.push((e.name==="AbortError"?"超时":e.message||"连接失败"));}
    }
  }
  try{
    if(!points)throw new Error(errors.join("；")||"没有可用行情数据");
    points=points.filter(x=>Number.isFinite(x.time)&&Number.isFinite(x.close)&&x.close>0).sort((a,b)=>a.time-b.time);
    const currentMinute=Math.floor(Date.now()/60000)*60000;
    const c=points.filter(x=>x.time<currentMinute).slice(-15).map(x=>x.close);
    if(c.length<12)throw new Error("已收盘K线不足12根，请等待数据更新");
    const now=c[c.length-1], fiveAgo=c[c.length-6], tenAgo=c[c.length-11];
    const mom5=(now/fiveAgo-1)*100, mom10=(now/tenAgo-1)*100;
    const shortAvg=avg(c.slice(-3)), priorAvg=avg(c.slice(-6,-3)), baseAvg=avg(c.slice(-10,-3));
    const votes=[mom5>0.025?1:mom5< -0.025?-1:0,mom10>0.04?1:mom10< -0.04?-1:0,shortAvg>priorAvg?1:shortAvg<priorAvg?-1:0,shortAvg>baseAvg?1:shortAvg<baseAvg?-1:0];
    const score=votes.reduce((a,b)=>a+b,0);
    badge.className="signal wait";
    tenMinuteMarkerSide=score>=3?"long":score<=-3?"short":"wait";
    renderTenMinuteSignalMarker();
    if(score>=3){
      badge.textContent="偏涨";badge.className="signal up";title.textContent="未来10分钟：上涨倾向";
      reason="最近5分钟 "+mom5.toFixed(3)+"%，最近10分钟 "+mom10.toFixed(3)+"%；动量指标多数向上。";
    }else if(score<=-3){
      badge.textContent="偏跌";badge.className="signal down";title.textContent="未来10分钟：下跌倾向";
      reason="最近5分钟 "+mom5.toFixed(3)+"%，最近10分钟 "+mom10.toFixed(3)+"%；动量指标多数向下。";
    }else{
      badge.textContent="观望";title.textContent="未来10分钟：方向不明确";
      reason="最近5分钟 "+mom5.toFixed(3)+"%，最近10分钟 "+mom10.toFixed(3)+"%；多空信号不一致。";
    }
    updated.textContent="数据源："+sourceName+" · "+c.length+"根已收盘1分钟K线 · 更新："+new Date().toLocaleTimeString("zh-CN")+" · 仅为技术倾向";
  }catch(e){
    badge.textContent="暂不可用";badge.className="signal wait";
    title.textContent="10分钟方向暂无法判断";
    reason="当前没有足够的实时1分钟K线："+(e.message||"行情接口连接失败");
    tenMinuteMarkerSide="wait";renderTenMinuteSignalMarker();
    updated.textContent="每分钟自动重试 · 不使用虚构数据";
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


// Binance live candlestick chart: REST history + WebSocket live kline updates.
let binanceChart=null, binanceCandleSeries=null, binanceSocket=null, binanceReconnectTimer=null;
let chartInterval=null, chartLastCandleTime=null, chartReconnectAttempt=0, chartMarkersApi=null, tenMinuteMarkerSide="wait";
const chartStatus=$("binanceChartStatus"), chartMeta=$("chartMeta"), chartPrice=$("chartPrice");
function renderTenMinuteSignalMarker(){
  if(!binanceCandleSeries || !window.LightweightCharts || !chartLastCandleTime)return;
  if(!chartMarkersApi && typeof LightweightCharts.createSeriesMarkers==="function"){
    chartMarkersApi=LightweightCharts.createSeriesMarkers(binanceCandleSeries,[]);
  }
  if(!chartMarkersApi || typeof chartMarkersApi.setMarkers!=="function")return;
  const markers=[];
  if(tenMinuteMarkerSide==="long" || tenMinuteMarkerSide==="short"){
    const isLong=tenMinuteMarkerSide==="long";
    markers.push({
      time:chartLastCandleTime,
      position:isLong?"belowBar":"aboveBar",
      color:isLong?"#20d6a2":"#ff6476",
      shape:isLong?"arrowUp":"arrowDown",
      text:isLong?"10分钟做多":"10分钟做空",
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
  if(chartInterval!==nextInterval)return;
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
      chartMeta.textContent="历史数据 "+chartCandles.length+" 根 · "+nextInterval+" · 等待实时推送";\n      renderTenMinuteSignalMarker();
      binanceChart.timeScale().fitContent();
    }
  }else{
    chartMeta.textContent="历史数据暂不可用："+errors.join(" / ");\n    showConnection("Binance K线连接失败");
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
    chartReconnectAttempt=0;
    setBinanceChartStatus("币安实时已连接",true);
    chartMeta.textContent="Binance WebSocket · "+nextInterval+" · 实时更新";\n    showConnection("Binance 实时连接正常");
  };
  socket.onmessage=(event)=>{
    if(binanceSocket!==socket)return;
    try{
      const message=JSON.parse(event.data), k=message.k;
      if(!k)return;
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
    if(binanceSocket===socket){binanceSocket=null;showConnection("Binance K线连接中断，正在重连");scheduleBinanceReconnect(nextInterval);}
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

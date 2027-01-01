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
  const providers = [
    async ()=>{
      const d=await fetchJson("https://api.kraken.com/0/public/Ticker?pair=XBTUSD");
      if(d.error?.length) throw new Error("Kraken: "+d.error.join(", "));
      const key=Object.keys(d.result||{})[0], t=d.result?.[key];
      if(!t) throw new Error("Kraken 返回数据无效");
      const last=Number(t.c?.[0]), open=Number(t.o);
      if(!Number.isFinite(last)||!Number.isFinite(open)||last<=0||open<=0) throw new Error("Kraken 价格字段无效");
      return {last,pct:(last-open)/open*100,high:Number(t.h?.[1]),low:Number(t.l?.[1]),name:"Kraken"};
    },
    async ()=>{
      const d=await fetchJson("https://api.exchange.coinbase.com/products/BTC-USD/stats");
      const last=Number(d.last), open=Number(d.open);
      if(!Number.isFinite(last)||!Number.isFinite(open)||last<=0||open<=0) throw new Error("Coinbase 返回数据无效");
      return {last,pct:(last-open)/open*100,high:Number(d.high),low:Number(d.low),name:"Coinbase 备用"};
    },
    async ()=>{
      const d=await fetchJson("https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT");
      const last=Number(d.lastPrice);
      if(!Number.isFinite(last)||last<=0) throw new Error("Binance 返回数据无效");
      return {last,pct:Number(d.priceChangePercent),high:Number(d.highPrice),low:Number(d.lowPrice),name:"Binance 备用"};
    }
  ];
  let errors=[];
  for(const get of providers){
    try{
      const d=await get(); lastPrice=d.last;
      $("price").textContent="$"+fmt(d.last);
      $("change").textContent=(d.pct>=0?"+":"")+d.pct.toFixed(2)+"% · 24小时变化";
      $("change").style.color=d.pct>=0?"#75e3bf":"#ff9ca8";
      $("high").textContent="$"+fmt(d.high); $("low").textContent="$"+fmt(d.low);
      showConnection(d.name); return;
    }catch(e){errors.push(e.name==="AbortError"?"请求超时":e.message||"网络错误");}
  }
  $("connection").textContent="行情连接失败（主备接口均不可用）";
  $("change").textContent="请检查网络后刷新；原因："+errors.join("；");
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
async function getKrakenCandles(){
  const minutes=interval==="5m"?5:1;
  const d=await fetchJson("https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval="+minutes);
  if(d.error?.length) throw new Error("Kraken: "+d.error.join(", "));
  const key=Object.keys(d.result||{}).find(k=>k!=="last"), rows=d.result?.[key];
  if(!Array.isArray(rows)||rows.length<30) throw new Error("Kraken K线数据不足");
  const normalized=rows.map(x=>({time:Number(x[0]),close:Number(x[4])}));
  return interval==="3m"?aggregateThreeMinute(normalized.map(x=>[x.time,0,0,0,x.close])):normalized.slice(-60);
}
async function getCoinbaseCandles(){
  const granularity=interval==="5m"?300:60;
  const rows=await fetchJson("https://api.exchange.coinbase.com/products/BTC-USD/candles?granularity="+granularity);
  if(!Array.isArray(rows)||rows.length<30) throw new Error("Coinbase K线数据不足");
  const normalized=rows.map(x=>({time:Number(x[0]),close:Number(x[4])})).sort((a,b)=>a.time-b.time);
  return interval==="3m"?aggregateThreeMinute(rows):normalized.slice(-60);
}
async function getBinanceCandles(){
  const rows=await fetchJson("https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+interval+"&limit=60");
  if(!Array.isArray(rows)||rows.length<30) throw new Error("Binance K线数据不足");
  return rows.map(x=>({time:Number(x[0])/1000,close:Number(x[4])}));
}
async function loadCandles(){
  $("signalTitle").textContent="正在分析K线…";
  const providers=[getKrakenCandles,getCoinbaseCandles,getBinanceCandles];
  let errors=[];
  for(let i=0;i<providers.length;i++){
    try{
      candles=await providers[i]();
      $("samples").textContent=candles.length; analyze();
      if(i===0) showConnection("Kraken"); else showConnection(i===1?"Coinbase 备用":"Binance 备用");
      return;
    }catch(e){errors.push(e.name==="AbortError"?"请求超时":e.message||"网络错误");}
  }
  $("signal").textContent="观望"; $("signal").className="signal wait";
  $("signalTitle").textContent="暂时无法取得K线";
  $("signalReason").textContent="主备接口均连接失败："+errors.join("；")+"。不会使用虚构价格生成信号。";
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
  title.textContent="正在读取最近1分钟K线…";
  try{
    const d=await fetchJson("https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=1");
    if(d.error?.length) throw new Error(d.error.join(", "));
    const key=Object.keys(d.result||{}).find(k=>k!=="last"), rows=d.result?.[key];
    if(!Array.isArray(rows)||rows.length<15) throw new Error("1分钟K线数量不足");
    const c=rows.slice(-15).map(x=>Number(x[4])).filter(Number.isFinite);
    if(c.length<15||c.some(x=>x<=0)) throw new Error("K线价格数据无效");
    const now=c[c.length-1], fiveAgo=c[c.length-6], tenAgo=c[c.length-11];
    const mom5=(now/fiveAgo-1)*100, mom10=(now/tenAgo-1)*100;
    const shortAvg=avg(c.slice(-3)), priorAvg=avg(c.slice(-6,-3)), baseAvg=avg(c.slice(-10,-3));
    const votes=[mom5>0.025?1:mom5< -0.025?-1:0,mom10>0.04?1:mom10< -0.04?-1:0,shortAvg>priorAvg?1:shortAvg<priorAvg?-1:0,shortAvg>baseAvg?1:shortAvg<baseAvg?-1:0];
    const score=votes.reduce((a,b)=>a+b,0);
    badge.className="signal wait";
    if(score>=3){
      badge.textContent="偏涨"; badge.className="signal up";
      title.textContent="未来10分钟：上涨倾向";
      reason="最近5分钟 "+mom5.toFixed(3)+"%，最近10分钟 "+mom10.toFixed(3)+"%；短线动量指标多数向上。仅为技术倾向，不代表实际涨幅或胜率。";
    }else if(score<=-3){
      badge.textContent="偏跌"; badge.className="signal down";
      title.textContent="未来10分钟：下跌倾向";
      reason="最近5分钟 "+mom5.toFixed(3)+"%，最近10分钟 "+mom10.toFixed(3)+"%；短线动量指标多数向下。仅为技术倾向，不代表实际跌幅或胜率。";
    }else{
      badge.textContent="观望"; title.textContent="未来10分钟：方向不明确";
      reason="最近5分钟 "+mom5.toFixed(3)+"%，最近10分钟 "+mom10.toFixed(3)+"%；多空指标分歧，暂不判断方向。";
    }
    updated.textContent="分析时间："+new Date().toLocaleTimeString("zh-CN")+" · 参考价 $"+fmt(now);
  }catch(e){
    badge.textContent="暂不可用"; badge.className="signal wait";
    title.textContent="10分钟方向暂无法判断";
    reason="获取1分钟K线失败："+(e.message||"网络错误")+"。";
    updated.textContent="等待下次刷新";
  }
}

document.querySelectorAll(".tab").forEach(b=>b.addEventListener("click",()=>{
  document.querySelectorAll(".tab").forEach(x=>x.classList.remove("active"));
  b.classList.add("active"); interval=b.dataset.interval; loadCandles();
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
loadTicker(); loadCandles(); loadTenMinuteForecast();
setInterval(loadTicker,15000);
setInterval(loadCandles,60000);
setInterval(loadTenMinuteForecast,60000);

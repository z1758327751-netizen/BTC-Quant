const $ = (id) => document.getElementById(id);
let interval = "1m";
let candles = [];
let lastPrice = null;
let paperPosition = null;
const fmt = (n) => Number(n).toLocaleString("en-US",{minimumFractionDigits:2,maximumFractionDigits:2});

async function loadTicker(){
  try{
    const r=await fetch("https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT");
    if(!r.ok) throw new Error("行情接口暂不可用");
    const d=await r.json();
    lastPrice=Number(d.lastPrice);
    $("price").textContent="$"+fmt(lastPrice);
    const pct=Number(d.priceChangePercent);
    $("change").textContent=(pct>=0?"+":"")+pct.toFixed(2)+"% · 24小时变化";
    $("change").style.color=pct>=0?"#75e3bf":"#ff9ca8";
    $("high").textContent="$"+fmt(d.highPrice);
    $("low").textContent="$"+fmt(d.lowPrice);
    $("connection").textContent="行情已更新";
  }catch(e){$("connection").textContent="行情连接失败";$("change").textContent="请稍后刷新，或检查网络/地区访问限制。"}
}
async function loadCandles(){
  $("signalTitle").textContent="正在分析K线…";
  try{
    const r=await fetch("https://api.binance.com/api/v3/klines?symbol=BTCUSDT&interval="+interval+"&limit=60");
    if(!r.ok) throw new Error("K线接口暂不可用");
    const d=await r.json();candles=d.map(x=>({close:Number(x[4])}));
    analyze();
  }catch(e){$("signal").textContent="观望";$("signalTitle").textContent="暂时无法取得K线";$("signalReason").textContent="行情服务可能受网络或地区限制；不会用虚构价格生成信号。"}
}
function avg(a){return a.reduce((s,v)=>s+v,0)/a.length}
function analyze(){
  const closes=candles.map(x=>x.close);
  if(closes.length<30)return;
  const fast=avg(closes.slice(-7)),slow=avg(closes.slice(-25)),prevFast=avg(closes.slice(-14,-7));
  $("fastMa").textContent=fmt(fast);$("slowMa").textContent=fmt(slow);$("samples").textContent=closes.length;
  let label="观望",cls="wait",title="暂不满足入场条件",reason="均线方向不够明确，保持观望。";
  if(fast>slow && fast>prevFast){label="偏看涨";cls="up";title="短期动量偏强";reason="短期均线高于长期均线且继续上行；这不是胜率保证。"}
  else if(fast<slow && fast<prevFast){label="偏看跌";cls="down";title="短期动量偏弱";reason="短期均线低于长期均线且继续下行；这不是胜率保证。"}
  $("signal").textContent=label;$("signal").className="signal "+cls;$("signalTitle").textContent=title;$("signalReason").textContent=reason;
}
document.querySelectorAll(".tab").forEach(b=>b.addEventListener("click",()=>{document.querySelectorAll(".tab").forEach(x=>x.classList.remove("active"));b.classList.add("active");interval=b.dataset.interval;loadCandles()}));
function openPaper(side){
  if(!lastPrice){$("paperNote").textContent="当前没有可用行情，暂不能模拟开仓。";return}
  if(paperPosition){$("paperNote").textContent="已有模拟持仓，请先在后续版本中平仓或重置。";return}
  paperPosition={side,price:lastPrice};
  $("position").textContent=(side==="long"?"看涨":"看跌")+" @ $"+fmt(lastPrice);
  $("paperNote").textContent="已记录模拟开仓参考价；本版本尚未计算结算盈亏。";
}
$("paperLong").addEventListener("click",()=>openPaper("long"));
$("paperShort").addEventListener("click",()=>openPaper("short"));
loadTicker();loadCandles();setInterval(loadTicker,15000);

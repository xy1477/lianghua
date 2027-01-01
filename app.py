import asyncio, json, logging, os, time
from contextlib import asynccontextmanager
from typing import Any

import aiohttp
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("binance-monitor")
REST = "https://fapi.binance.com"
WS = "wss://fstream.binance.com/ws/!ticker@arr"
INTERVALS = {"5m", "15m", "1h", "4h", "1d"}
LEVERAGE_REFERENCE = 10
RISK_PER_TRADE = 0.005  # 0.5% account equity risk; illustrative backtest assumption
FEE_RATE = 0.0005      # 5 bps per side; configurable estimate, not an exchange quote
SLIPPAGE_RATE = 0.0002 # 2 bps per side; conservative illustrative assumption

state: dict[str, Any] = {
    "markets": {}, "signals": {}, "symbols": [], "last_scan": None,
    "ws_status": "connecting", "scan_status": "waiting", "errors": []
}
clients: set[WebSocket] = set()
http_session: aiohttp.ClientSession | None = None

async def get_json(path, params=None):
    assert http_session
    async with http_session.get(REST + path, params=params, timeout=aiohttp.ClientTimeout(total=20)) as r:
        if r.status == 429:
            raise RuntimeError("Binance API rate limit (429); cooling down")
        r.raise_for_status()
        return await r.json()

async def load_symbols():
    data = await get_json("/fapi/v1/exchangeInfo")
    state["symbols"] = [s["symbol"] for s in data["symbols"] if s.get("status") == "TRADING" and s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT"]
    log.info("Loaded %s USDT perpetual symbols", len(state["symbols"]))

async def broadcast(payload):
    dead = []
    for ws in list(clients):
        try: await ws.send_json(payload)
        except Exception: dead.append(ws)
    for ws in dead: clients.discard(ws)

async def ticker_loop():
    while True:
        try:
            state["ws_status"] = "connecting"
            async with websockets.connect(WS, ping_interval=20, ping_timeout=20, close_timeout=5, max_size=8_000_000) as sock:
                state["ws_status"] = "connected"
                async for raw in sock:
                    data = json.loads(raw); changed = []
                    for t in data:
                        sym = t.get("s", "")
                        if sym not in state["symbols"]: continue
                        item = {"symbol": sym, "price": float(t.get("c", 0)), "change": float(t.get("P", 0)), "quoteVolume": float(t.get("q", 0)), "high": float(t.get("h", 0)), "low": float(t.get("l", 0)), "eventTime": int(t.get("E", 0))}
                        state["markets"][sym] = item; changed.append(item)
                    if changed and clients: await broadcast({"type":"tickers", "data": changed})
        except Exception as e:
            state["ws_status"] = "reconnecting"; state["errors"] = [str(e)[:180]]
            log.warning("Ticker websocket: %s", e); await asyncio.sleep(3)

# ---------- Indicator and strategy engine ----------
def ema_series(values, period):
    out = [None] * len(values)
    if len(values) < period: return out
    k = 2 / (period + 1); v = sum(values[:period]) / period; out[period-1] = v
    for i in range(period, len(values)):
        v = values[i] * k + v * (1-k); out[i] = v
    return out

def rsi_series(values, period=14):
    out = [None] * len(values)
    if len(values) <= period: return out
    gains=[]; losses=[]
    for i in range(1, len(values)):
        d=values[i]-values[i-1]; gains.append(max(d,0)); losses.append(max(-d,0))
    ag=sum(gains[:period])/period; al=sum(losses[:period])/period
    out[period] = 100 if al == 0 else 100-(100/(1+ag/al))
    for i in range(period+1, len(values)):
        j=i-1; ag=(ag*(period-1)+gains[j])/period; al=(al*(period-1)+losses[j])/period
        out[i] = 100 if al == 0 else 100-(100/(1+ag/al))
    return out

def macd_hist_series(values):
    e12=ema_series(values,12); e26=ema_series(values,26)
    line=[(a-b) if a is not None and b is not None else None for a,b in zip(e12,e26)]
    valid=[x for x in line if x is not None]; sig_valid=ema_series(valid,9)
    out=[None]*len(values); start=len(line)-len(valid)
    for j,v in enumerate(valid):
        if sig_valid[j] is not None: out[start+j]=v-sig_valid[j]
    return out

def atr_series(candles, period=14):
    out=[None]*len(candles); trs=[]
    for i,c in enumerate(candles):
        h,l,prev=float(c[2]),float(c[3]),float(candles[i-1][4]) if i else float(c[1])
        trs.append(max(h-l,abs(h-prev),abs(l-prev)))
    if len(trs)<period: return out
    a=sum(trs[1:period+1])/period; out[period]=a
    for i in range(period+1,len(trs)):
        a=(a*(period-1)+trs[i])/period; out[i]=a
    return out

def closed_candles(raw):
    now=int(time.time()*1000)
    return [x for x in raw if int(x[6]) < now]

def aggregate_15m_to(candles, group):
    # Aggregate on UTC epoch boundaries, dropping partial groups to avoid look-ahead.
    buckets={}; width=group*15*60*1000
    for c in candles: buckets.setdefault(int(c[0])//width, []).append(c)
    out=[]
    for key in sorted(buckets):
        chunk=buckets[key]
        if len(chunk)!=group: continue
        out.append([chunk[0][0],chunk[0][1],max(float(x[2]) for x in chunk),min(float(x[3]) for x in chunk),chunk[-1][4],sum(float(x[5]) for x in chunk),chunk[-1][6]])
    return out

def trend_state(candles):
    if len(candles)<55: return "unknown", None, None
    closes=[float(x[4]) for x in candles]; e20=ema_series(closes,20)[-1]; e50=ema_series(closes,50)[-1]; last=closes[-1]
    if e20 and e50 and last>e50 and e20>e50: return "long",e20,e50
    if e20 and e50 and last<e50 and e20<e50: return "short",e20,e50
    return "neutral",e20,e50

def strategy_signal(c15, c1h, c4h, ticker):
    # Use only completed candles. Higher TFs filter direction; 15m reclaim/breakout triggers entry.
    c15=closed_candles(c15); c1h=closed_candles(c1h); c4h=closed_candles(c4h)
    if len(c15)<60 or len(c1h)<55 or len(c4h)<55: return None
    t1,e1_20,e1_50=trend_state(c1h); t4,e4_20,e4_50=trend_state(c4h)
    closes=[float(x[4]) for x in c15]; highs=[float(x[2]) for x in c15]; lows=[float(x[3]) for x in c15]; vols=[float(x[5]) for x in c15]
    e20=ema_series(closes,20); e50=ema_series(closes,50); rs=rsi_series(closes); mh=macd_hist_series(closes); at=atr_series(c15)
    i=len(c15)-1; prev=i-1
    if any(x[i] is None for x in (e20,rs,mh,at)) or any(x[prev] is None for x in (e20,mh)): return None
    close=closes[i]; atr=at[i]; avgvol=sum(vols[-21:-1])/20 if len(vols)>=21 else 0; vr=vols[i]/avgvol if avgvol else 0
    prior_high=max(highs[i-20:i]); prior_low=min(lows[i-20:i])
    reclaim_long=closes[prev] <= e20[prev] and close > e20[i]
    reclaim_short=closes[prev] >= e20[prev] and close < e20[i]
    breakout_long=close > prior_high and vr>=1.15
    breakout_short=close < prior_low and vr>=1.15
    long_trigger=(reclaim_long or breakout_long) and 50 <= rs[i] <= 70 and mh[i]>0 and vr>=0.85
    short_trigger=(reclaim_short or breakout_short) and 30 <= rs[i] <= 50 and mh[i]<0 and vr>=0.85
    direction="观望"; setup="等待入场触发"; reasons=[]; entry=stop=tp1=tp2=None; rr=2.0; score=0
    if t4=="long": score+=2; reasons.append("4H趋势过滤偏多：EMA20高于EMA50，价格在EMA50上方")
    elif t4=="short": score-=2; reasons.append("4H趋势过滤偏空：EMA20低于EMA50，价格在EMA50下方")
    else: reasons.append("4H趋势不明确，暂不确认方向")
    if t1=="long": score+=2; reasons.append("1H趋势过滤偏多")
    elif t1=="short": score-=2; reasons.append("1H趋势过滤偏空")
    else: reasons.append("1H趋势不明确")
    if t4=="long" and t1=="long" and long_trigger:
        direction="做多候选"; setup="回踩收复/放量突破已确认"; score=5
        entry=close; swing=min(lows[i-10:i+1]); stop=min(entry-1.2*atr,swing-0.15*atr); risk=entry-stop
        tp1=entry+risk; tp2=entry+2*risk
        reasons += ["15M出现EMA20收复或20根K线上破",f"RSI {rs[i]:.1f}，MACD柱体为正",f"成交量为近20根均量的{vr:.2f}倍"]
    elif t4=="short" and t1=="short" and short_trigger:
        direction="做空候选"; setup="反弹失守/放量跌破已确认"; score=-5
        entry=close; swing=max(highs[i-10:i+1]); stop=max(entry+1.2*atr,swing+0.15*atr); risk=stop-entry
        tp1=entry-risk; tp2=entry-2*risk
        reasons += ["15M出现EMA20失守或20根K线下破",f"RSI {rs[i]:.1f}，MACD柱体为负",f"成交量为近20根均量的{vr:.2f}倍"]
    elif t4=="long" and t1=="long": direction="偏多观察"; score=4; reasons.append("大周期同向，但15M尚未给出有效入场触发")
    elif t4=="short" and t1=="short": direction="偏空观察"; score=-4; reasons.append("大周期同向，但15M尚未给出有效入场触发")
    elif t4=="long" and t1=="short": direction="周期分歧"; score=0; reasons.append("4H偏多、1H偏空，等待重新共振")
    elif t4=="short" and t1=="long": direction="周期分歧"; score=0; reasons.append("4H偏空、1H偏多，等待重新共振")
    else: reasons.append("趋势过滤未形成共振")
    if entry and stop:
        risk_pct=abs(entry-stop)/entry*100
        # Example sizing: 0.5% equity risk, capped by 10x notional. User must set actual equity.
        reasons.append(f"止损距离约{risk_pct:.2f}%；10倍仅作名义仓位上限参考")
    return {"symbol":ticker["symbol"],"price":ticker["price"],"change":ticker["change"],"quoteVolume":ticker["quoteVolume"],"direction":direction,"setup":setup,"score":score,"confidence":min(95,50+abs(score)*7+(8 if entry else 0)),"rsi":round(rs[i],1),"volumeRatio":round(vr,2),"ema15m20":e20[i],"ema15m50":e50[i],"trend1h":t1,"trend4h":t4,"entry":entry,"stop":stop,"tp1":tp1,"tp2":tp2,"rr":rr if entry else None,"atr":atr,"support":min(lows[-30:]),"resistance":max(highs[-30:]),"reasons":reasons,"updated":int(time.time()*1000)}

async def fetch_klines(symbol, interval, limit=220):
    return await get_json("/fapi/v1/klines", {"symbol":symbol,"interval":interval,"limit":limit})

async def scan_loop():
    await asyncio.sleep(5)
    while True:
        try:
            state["scan_status"]="scanning"; symbols=list(state["symbols"]); sem=asyncio.Semaphore(8)
            async def one(sym):
                async with sem:
                    try:
                        k15,k1,k4=await asyncio.gather(fetch_klines(sym,"15m",220),fetch_klines(sym,"1h",100),fetch_klines(sym,"4h",100))
                        t=state["markets"].get(sym)
                        if t: return sym,strategy_signal(k15,k1,k4,t)
                    except Exception as e: log.debug("scan %s: %s",sym,e)
                return None
            results=await asyncio.gather(*(one(s) for s in symbols))
            state["signals"]={x[0]:x[1] for x in results if x and x[1]}
            state["last_scan"]=int(time.time()*1000); state["scan_status"]="ready"
            await broadcast({"type":"scan","count":len(state["signals"]),"last_scan":state["last_scan"]})
            log.info("Hybrid scan complete: %s/%s",len(state["signals"]),len(symbols)); await asyncio.sleep(300)
        except Exception as e:
            state["scan_status"]="error"; state["errors"]=[str(e)[:180]]; log.exception("Scan failed"); await asyncio.sleep(30)

# ---------- Backtest ----------
def trend_states_series(candles):
    closes=[float(x[4]) for x in candles]; e20=ema_series(closes,20); e50=ema_series(closes,50); out=[]
    for i,c in enumerate(closes):
        if e20[i] is None or e50[i] is None: out.append("unknown")
        elif c>e50[i] and e20[i]>e50[i]: out.append("long")
        elif c<e50[i] and e20[i]<e50[i]: out.append("short")
        else: out.append("neutral")
    return out

def backtest(c15, initial_equity=10000.0):
    c15=closed_candles(c15)
    if len(c15)<500: raise ValueError("至少需要约500根已收盘15m K线才能进行该策略回测")
    h1=aggregate_15m_to(c15,4); h4=aggregate_15m_to(c15,16)
    h1states=trend_states_series(h1); h4states=trend_states_series(h4)
    closes=[float(x[4]) for x in c15]; highs=[float(x[2]) for x in c15]; lows=[float(x[3]) for x in c15]; vols=[float(x[5]) for x in c15]
    e20=ema_series(closes,20); rs=rsi_series(closes); mh=macd_hist_series(closes); at=atr_series(c15)
    equity=initial_equity; peak=equity; max_dd=0.0; trades=[]; i=260; next_allowed=260; p1=p4=0
    # Precomputed indicators and monotonic higher-timeframe pointers keep this O(n).
    while i < len(c15)-2:
        cutoff=int(c15[i][0])
        while p1+1<len(h1) and int(h1[p1+1][6])<=cutoff: p1+=1
        while p4+1<len(h4) and int(h4[p4+1][6])<=cutoff: p4+=1
        if i < next_allowed: i+=1; continue
        if p1<54 or p4<54 or any(x[i] is None for x in (e20,rs,mh,at)) or e20[i-1] is None:
            i+=1; continue
        t1=h1states[p1]; t4=h4states[p4]
        avg=sum(vols[i-20:i])/20 if i>=20 else 0; vr=vols[i]/avg if avg else 0
        ph=max(highs[i-20:i]); pl=min(lows[i-20:i]); close=closes[i]
        rl=closes[i-1]<=e20[i-1] and close>e20[i]; rsig=closes[i-1]>=e20[i-1] and close<e20[i]
        bl=close>ph and vr>=1.15; bs=close<pl and vr>=1.15
        side=None
        if t1==t4=="long" and (rl or bl) and 50<=rs[i]<=70 and mh[i]>0 and vr>=.85: side="long"
        elif t1==t4=="short" and (rsig or bs) and 30<=rs[i]<=50 and mh[i]<0 and vr>=.85: side="short"
        if not side: i+=1; continue
        entry=close; atr=at[i]
        if side=="long": stop=min(entry-1.2*atr,min(lows[i-10:i+1])-0.15*atr); risk=entry-stop; target=entry+2*risk
        else: stop=max(entry+1.2*atr,max(highs[i-10:i+1])+0.15*atr); risk=stop-entry; target=entry-2*risk
        if risk<=0 or risk/entry>.08: i+=1; continue
        risk_budget=equity*RISK_PER_TRADE; qty=min(risk_budget/risk,(equity*LEVERAGE_REFERENCE)/entry)
        exit_price=None; outcome="未平仓"; exit_i=None
        for k in range(i+1,min(i+97,len(c15))):
            hi=float(c15[k][2]); lo=float(c15[k][3])
            if side=="long":
                if lo<=stop: exit_price=stop; outcome="止损"; exit_i=k; break
                if hi>=target: exit_price=target; outcome="止盈"; exit_i=k; break
            else:
                if hi>=stop: exit_price=stop; outcome="止损"; exit_i=k; break
                if lo<=target: exit_price=target; outcome="止盈"; exit_i=k; break
        if exit_price is None:
            exit_i=min(i+96,len(c15)-1); exit_price=float(c15[exit_i][4]); outcome="时间退出"
        gross=(exit_price-entry)*qty*(1 if side=="long" else -1)
        costs=(entry+exit_price)*qty*(FEE_RATE+SLIPPAGE_RATE); pnl=gross-costs; equity+=pnl
        peak=max(peak,equity); max_dd=max(max_dd,(peak-equity)/peak*100 if peak else 0)
        trades.append({"side":side,"entryTime":int(c15[i][0]),"exitTime":int(c15[exit_i][0]),"entry":entry,"exit":exit_price,"stop":stop,"target":target,"qty":qty,"pnl":pnl,"pnlPct":pnl/initial_equity*100,"outcome":outcome})
        next_allowed=exit_i+1; i=next_allowed
    wins=[x for x in trades if x["pnl"]>0]; losses=[x for x in trades if x["pnl"]<=0]
    gross_profit=sum(x["pnl"] for x in wins); gross_loss=abs(sum(x["pnl"] for x in losses))
    return {"symbol":None,"periodBars":len(c15),"initialEquity":initial_equity,"finalEquity":round(equity,2),"netPnl":round(equity-initial_equity,2),"returnPct":round((equity/initial_equity-1)*100,2),"trades":len(trades),"wins":len(wins),"losses":len(losses),"winRate":round(len(wins)/len(trades)*100,2) if trades else 0,"profitFactor":round(gross_profit/gross_loss,2) if gross_loss else None,"maxDrawdownPct":round(max_dd,2),"assumptions":{"leverageCap":LEVERAGE_REFERENCE,"riskPerTradePct":RISK_PER_TRADE*100,"feePerSidePct":FEE_RATE*100,"slippagePerSidePct":SLIPPAGE_RATE*100,"maxHoldingHours":24,"sameBarStopPriority":True},"recentTrades":trades[-30:]}

@asynccontextmanager
async def lifespan(app: FastAPI):
    global http_session
    http_session=aiohttp.ClientSession(headers={"User-Agent":"Binance-AI-Monitor/2.0"})
    try: await load_symbols()
    except Exception as e: log.exception("Could not load Binance symbols: %s",e)
    tasks=[asyncio.create_task(ticker_loop()),asyncio.create_task(scan_loop())]
    yield
    for t in tasks: t.cancel()
    await asyncio.gather(*tasks,return_exceptions=True)
    await http_session.close()

app=FastAPI(title="Binance AI Market Monitor",version="2.0.0",lifespan=lifespan)
app.mount("/static",StaticFiles(directory=os.path.join(os.path.dirname(__file__),"static")),name="static")
@app.get("/")
async def home(): return FileResponse(os.path.join(os.path.dirname(__file__),"static","index.html"))
@app.get("/api/overview")
async def overview(): return {"symbolCount":len(state["symbols"]),"marketCount":len(state["markets"]),"signalCount":len(state["signals"]),"wsStatus":state["ws_status"],"scanStatus":state["scan_status"],"lastScan":state["last_scan"]}
@app.get("/api/markets")
async def markets(): return list(state["markets"].values())
@app.get("/api/signals")
async def signals(): return list(state["signals"].values())
@app.get("/api/klines/{symbol}")
async def klines(symbol: str, interval: str="15m", limit: int=120):
    if interval not in INTERVALS: raise HTTPException(400,"unsupported interval")
    if symbol not in state["symbols"]: raise HTTPException(404,"unknown USDT perpetual symbol")
    return await fetch_klines(symbol,interval,min(max(limit,20),1500))
@app.get("/api/backtest/{symbol}")
async def run_backtest(symbol: str, initial_equity: float=10000):
    if symbol not in state["symbols"]: raise HTTPException(404,"unknown USDT perpetual symbol")
    if not 100 <= initial_equity <= 10_000_000: raise HTTPException(400,"initial_equity must be between 100 and 10,000,000")
    try:
        raw=await fetch_klines(symbol,"15m",1500)
        result=backtest(raw,initial_equity); result["symbol"]=symbol
        return result
    except ValueError as e: raise HTTPException(422,str(e))
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept(); clients.add(ws)
    try:
        await ws.send_json({"type":"hello","overview":{"symbolCount":len(state["symbols"]),"marketCount":len(state["markets"]),"signalCount":len(state["signals"])}})
        while True: await ws.receive_text()
    except WebSocketDisconnect: pass
    except Exception: pass
    finally: clients.discard(ws)

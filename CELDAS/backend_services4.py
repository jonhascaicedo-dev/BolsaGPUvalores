%%writefile backend_services.py
import asyncio, zmq, zmq.asyncio, json, os, sys, time
import redis.asyncio as aioredis
from shared_adapters import ExchangeFactory
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse
import uvicorn
from multiprocessing import Process

UNIVERSO = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "DOTUSDT", "LINKUSDT", "POLUSDT"]
PERFIL_VOLATILIDAD = {
    "BTCUSDT": 0.005, "ETHUSDT": 0.006, "XRPUSDT": 0.010, "ADAUSDT": 0.012,
    "DOTUSDT": 0.012, "LINKUSDT": 0.014, "SOLUSDT": 0.015, "POLUSDT": 0.015,
    "AVAXUSDT": 0.018, "DOGEUSDT": 0.025
}
PRECIOS_BASE = {
    "BTCUSDT": 68500.0, "ETHUSDT": 2650.0, "SOLUSDT": 175.0, "XRPUSDT": 0.55,
    "ADAUSDT": 0.35, "DOGEUSDT": 0.14, "AVAXUSDT": 28.0, "DOTUSDT": 4.50,
    "LINKUSDT": 11.50, "POLUSDT": 0.38
}

async def ingestion_main():
    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.PUB)
    sock.bind("tcp://127.0.0.1:5555")
    r = aioredis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
    q = asyncio.Queue()
    cvd_tracker = {s: 0.0 for s in UNIVERSO}
    last_prices = {s: 0.0 for s in UNIVERSO}

    await r.hdel('hft_state_telemetry', 'MATICUSDT')
    await r.hdel('hft_state_ai_targets', 'MATICUSDT')
    for sym, px in PRECIOS_BASE.items():
        await r.hset('hft_state_telemetry', sym, json.dumps({"symbol": sym, "price": px, "p_up": 0.50}))

    def cb(sym, bid_px, bid_qty, ask_px, ask_qty):
        try:
            q.put_nowait((sym, bid_px, bid_qty, ask_px, ask_qty))
        except asyncio.QueueFull:
            pass

    async def pub():
        while True:
            sym, bid_px, bid_qty, ask_px, ask_qty = await q.get()
            mid = (bid_px + ask_px) / 2.0
            spread = ask_px - bid_px
            t_vol = bid_qty + ask_qty
            imb = (bid_qty / t_vol) if t_vol > 0 else 0.5

            prev_px = last_prices.get(sym, 0.0)
            if prev_px > 0:
                if mid > prev_px:
                    cvd_tracker[sym] += ask_qty
                elif mid < prev_px:
                    cvd_tracker[sym] -= bid_qty
            last_prices[sym] = mid

            raw_t = await r.hget('hft_state_telemetry', sym)
            p_up = json.loads(raw_t).get("p_up", 0.50) if raw_t else 0.50

            payload = {"symbol": sym, "price": mid, "p_up": p_up}
            await r.hset('hft_state_telemetry', sym, json.dumps(payload))
            await sock.send_string(f"{sym} {json.dumps({'ask': ask_px, 'bid': bid_px})}")
            await r.publish('hft_microflow', json.dumps({
                "symbol": sym, "price": mid, "spread": spread,
                "imbalance": imb, "bid_qty": bid_qty, "ask_qty": ask_qty,
                "cvd": cvd_tracker[sym]
            }))

    await asyncio.gather(ExchangeFactory.crear_adapter().escuchar_stream_publico(UNIVERSO, cb), pub())

def run_ingestion():
    asyncio.run(ingestion_main())

async def execution_main():
    adapter = ExchangeFactory.crear_adapter()
    r = aioredis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
    pubsub = r.pubsub()
    await pubsub.subscribe('hft_signals', 'hft_microflow', 'hft_ai_targets')
    portfolio = {}
    current_prices = {s: 0.0 for s in UNIVERSO}

    async def cerrar(sym, side, qty, px):
        res = await adapter.enviar_orden_real(sym, side, qty, px)
        r_px = res.get("fill_price", px) if res.get("status") == "SUCCESS" else px
        pos = portfolio.get(sym)
        if not pos:
            return
        pos["realized_pnl"] += qty * (r_px - pos["avg_entry"]) if side == "SELL" else qty * (pos["avg_entry"] - r_px)
        pos["qty"], pos["sl"], pos["tp"] = 0.0, 0.0, 0.0
        await r.set('hft_state_portfolio', json.dumps(portfolio))

    async def risk_loop():
        while True:
            await asyncio.sleep(0.02)
            for sym, pos in list(portfolio.items()):
                qty = pos.get("qty", 0.0)
                if qty == 0:
                    continue
                px = current_prices.get(sym, 0.0)
                if px <= 0:
                    continue
                sl, tp, entry = pos.get("sl", 0.0), pos.get("tp", 0.0), pos.get("avg_entry", 0.0)

                if qty > 0:
                    if tp - entry > 0 and (px - entry) >= 0.5 * (tp - entry) and sl < entry:
                        pos["sl"] = entry
                        await r.publish('hft_signals', f"🛡️ [TRAILING STOP] Breakeven en {sym}")
                    if px >= tp and tp > 0:
                        await r.publish('hft_signals', f"🎯 [TAKE-PROFIT] {sym}")
                        await cerrar(sym, "SELL", abs(qty), px)
                    elif px <= sl and sl > 0:
                        await r.publish('hft_signals', f"🛡️ [STOP-LOSS] {sym}")
                        await cerrar(sym, "SELL", abs(qty), px)
                elif qty < 0:
                    if entry - tp > 0 and (entry - px) >= 0.5 * (entry - tp) and sl > entry:
                        pos["sl"] = entry
                        await r.publish('hft_signals', f"🛡️ [TRAILING STOP] Breakeven en {sym}")
                    if px <= tp and tp > 0:
                        await r.publish('hft_signals', f"🎯 [TAKE-PROFIT] {sym}")
                        await cerrar(sym, "BUY", abs(qty), px)
                    elif px >= sl and sl > 0:
                        await r.publish('hft_signals', f"🛡️ [STOP-LOSS] {sym}")
                        await cerrar(sym, "BUY", abs(qty), px)

    async def rx_sigs():
        async for msg in pubsub.listen():
            if msg.get('type') != 'message':
                continue
            channel = msg.get('channel')
            try:
                if channel == 'hft_microflow':
                    data = json.loads(msg['data'])
                    sym = data.get('symbol')
                    px = float(data.get('price', 0.0))
                    if sym and px > 0:
                        current_prices[sym] = px

                elif channel == 'hft_ai_targets':
                    d = json.loads(msg['data'])
                    sym = d.get('symbol')
                    if sym:
                        if d.get("active", True):
                            await r.hset('hft_state_ai_targets', sym, json.dumps(d))
                        else:
                            await r.hdel('hft_state_ai_targets', sym)

                elif channel == 'hft_signals':
                    cmd = str(msg.get('data', ''))
                    await r.lpush('hft_state_logs', f"[{time.strftime('%H:%M:%S')}] {cmd}")
                    await r.ltrim('hft_state_logs', 0, 49)

                    if cmd == "CLOSE_ALL_POSITIONS":
                        await r.publish('hft_signals', "🚨 Liquidando portafolio...")
                        for s, p in list(portfolio.items()):
                            qty = p.get("qty", 0.0)
                            ref_px = current_prices.get(s) or p.get("avg_entry", 0.0)
                            if qty > 0 and ref_px > 0:
                                await cerrar(s, "SELL", abs(qty), ref_px)
                            elif qty < 0 and ref_px > 0:
                                await cerrar(s, "BUY", abs(qty), ref_px)
                        continue

                    clean_cmd = cmd.replace("🤖 [AUTO-EXEC AI] ", "").replace("🧑‍💻 [MANUAL TRADE] ", "")
                    parts = clean_cmd.split(" ")
                    if len(parts) >= 4 and parts[0] in ["LONG", "SHORT"]:
                        action, sym = parts[0], parts[1]
                        px = float(parts[3])
                        if sym not in UNIVERSO or px <= 0:
                            continue
                        if sym not in portfolio:
                            portfolio[sym] = {"qty": 0.0, "avg_entry": 0.0, "realized_pnl": 0.0, "sl": 0.0, "tp": 0.0}
                        pos = portfolio[sym]
                        if pos["qty"] != 0:
                            await r.publish('hft_signals', f"🔒 [POSITION LOCK] {sym} bloqueada.")
                            continue

                        side = "BUY" if action == "LONG" else "SELL"
                        qty = 1.0 if "USD" in sym and not sym.endswith("USDT") else 0.01
                        res = await adapter.enviar_orden_real(sym, side, qty, px)
                        r_px = float(res.get("fill_price") or px) if res.get("status") == "SUCCESS" else px
                        atr = r_px * PERFIL_VOLATILIDAD.get(sym, 0.01)

                        if action == "LONG":
                            pos["qty"] += qty
                            pos["avg_entry"] = r_px
                            pos["sl"] = r_px - (0.9 * atr)
                            pos["tp"] = r_px + (1.8 * atr)
                        else:
                            pos["qty"] -= qty
                            pos["avg_entry"] = r_px
                            pos["sl"] = r_px + (0.9 * atr)
                            pos["tp"] = r_px - (1.8 * atr)
                        await r.set('hft_state_portfolio', json.dumps(portfolio))
                        await r.publish('hft_signals', f"✅ [{sym} {action}] In: {r_px:.4f} | SL: {pos['sl']:.4f} | TP: {pos['tp']:.4f}")
            except Exception as e:
                print(f"⚠️ [rx_sigs] Error procesando mensaje en {channel}: {e}", flush=True)

    await asyncio.gather(risk_loop(), rx_sigs())

def run_execution():
    asyncio.run(execution_main())

app = FastAPI()
r_client = aioredis.Redis(host='127.0.0.1', port=6379, decode_responses=True)

HTML_UI = """
<!DOCTYPE html>
<html lang="es">
<head>
    <meta charset="UTF-8">
    <title>HFT-GPU-CORE V29.3</title>
    <script src="https://cdn.tailwindcss.com"></script>
    <style>body { background-color: #030712; color: #4ade80; font-family: monospace; }</style>
</head>
<body class="p-6">
    <header class="flex justify-between border-b border-green-900 pb-4 mb-4 items-center">
        <h1 class="text-2xl font-bold text-white flex items-center gap-2">💼 HFT-GPU-CORE V29.3</h1>
        <div class="flex gap-4 items-center">
            <button onclick="sendCmd('CLOSE_ALL')" class="bg-red-600 hover:bg-red-500 text-white font-bold text-xs px-3 py-2 rounded cursor-pointer">🚨 CERRAR TODO</button>
            <div class="bg-gray-900 border border-gray-700 px-4 py-2 rounded text-right"><p class="text-xs text-gray-500">REALIZED</p><p id="tReal" class="text-green-500">$0.00</p></div>
            <div class="bg-gray-900 border border-gray-700 px-4 py-2 rounded text-right"><p class="text-xs text-gray-500">UNREALIZED</p><p id="tUnreal" class="text-green-500">$0.00</p></div>
        </div>
    </header>

    <div class="grid grid-cols-1 md:grid-cols-5 gap-4 mb-6" id="cards-container"></div>

    <div class="flex gap-4 h-64">
        <div class="flex-1 bg-[#0a0e17] border border-gray-800 p-4 rounded-xl overflow-y-auto">
            <h2 class="text-gray-300 border-b border-gray-800 pb-2 mb-2 font-bold">🎯 Execution Logs</h2>
            <div id="logs" class="text-xs space-y-1"></div>
        </div>
        <div class="flex-1 bg-[#100b1a] border border-purple-900/50 p-4 rounded-xl overflow-y-auto">
            <h2 class="text-purple-400 border-b border-purple-900/50 pb-2 mb-2 font-bold">🧠 AI Targets Seleccionables</h2>
            <div id="ai-targets" class="text-xs space-y-2"><p class="text-gray-500 text-center py-4">Esperando convergencia Q-EV...</p></div>
        </div>
    </div>

    <script>
        const ORDEN_UNIVERSO = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "DOTUSDT", "LINKUSDT", "POLUSDT"];
        async function fetchState() {
            try {
                const res = await fetch('/api/state');
                const data = await res.json();
                renderCards(data.telemetry || {}, data.portfolio || {});
                renderAiTargets(data.ai_targets || {}, data.portfolio || {});
                renderLogs(data.logs || []);
            } catch(e) {}
        }
        setInterval(fetchState, 500);

        async function sendTrade(sym, action, price) {
            await fetch('/api/trade', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({ action: action, symbol: sym, price: price })
            });
        }

        async function sendCmd(cmd) {
            await fetch('/api/trade', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({ action: cmd })
            });
        }

        function renderCards(metrics, portfolio) {
            const container = document.getElementById('cards-container');
            const symKeys = ORDEN_UNIVERSO.filter(s => metrics[s]);
            if (symKeys.length === 0) return;

            let html = '', uTotal = 0, rTotal = 0;

            symKeys.forEach(sym => {
                const m = metrics[sym];
                const pos = portfolio[sym] || { qty: 0, avg_entry: 0, realized_pnl: 0 };
                rTotal += pos.realized_pnl || 0;

                let uPnl = 0;
                if (pos.qty > 0) uPnl = pos.qty * (m.price - pos.avg_entry);
                else if (pos.qty < 0) uPnl = Math.abs(pos.qty) * (pos.avg_entry - m.price);
                uTotal += uPnl;

                const qty = pos.qty ?? 0;
                const isLocked = qty !== 0;
                const lockBadge = isLocked ? `<span class="bg-blue-900 text-blue-200 text-[10px] px-2 py-0.5 rounded font-bold">🔒 POS: ${qty.toFixed(2)}</span>` : '';
                const btnStyle = isLocked ? 'opacity-30 bg-gray-800 cursor-not-allowed' : 'bg-green-600 hover:bg-green-500 text-white cursor-pointer';
                const btnStyleShort = isLocked ? 'opacity-30 bg-gray-800 cursor-not-allowed' : 'bg-red-600 hover:bg-red-500 text-white cursor-pointer';

                const pUpPercent = ((m.p_up || 0.50) * 100).toFixed(1);
                const probColor = m.p_up > 0.52 ? 'text-green-400' : m.p_up < 0.48 ? 'text-red-400' : 'text-purple-400';

                html += `
                <div class="bg-[#0a0e17] border ${isLocked ? 'border-blue-500' : 'border-gray-800'} p-4 rounded-xl flex flex-col justify-between">
                    <div>
                        <div class="flex justify-between items-center mb-2">
                            <span class="text-white font-bold">${sym}</span>
                            ${lockBadge}
                        </div>
                        <div class="text-xs space-y-1">
                            <p class="flex justify-between text-gray-400">Precio: <span class="text-white font-mono">$${m.price.toFixed(4)}</span></p>
                            <p class="flex justify-between text-gray-400">Entry: <span class="font-mono">$${(pos.avg_entry||0).toFixed(4)}</span></p>
                            <p class="flex justify-between text-gray-400 border-t border-gray-800 pt-1">IA Target (p_up): <span class="font-mono font-bold ${probColor}">${pUpPercent}%</span></p>
                            <p class="flex justify-between text-gray-400">UPnL: <span class="font-mono font-bold ${uPnl>=0?'text-green-400':'text-red-400'}">$${uPnl.toFixed(2)}</span></p>
                        </div>
                    </div>
                    <div class="mt-4 flex gap-2">
                        <button ${isLocked?'disabled':''} onclick="sendTrade('${sym}','LONG',${m.price})" class="flex-1 ${btnStyle} py-1 text-xs rounded font-bold">COMPRAR</button>
                        <button ${isLocked?'disabled':''} onclick="sendTrade('${sym}','SHORT',${m.price})" class="flex-1 ${btnStyleShort} py-1 text-xs rounded font-bold">VENDER</button>
                    </div>
                </div>`;
            });

            container.innerHTML = html;
            document.getElementById('tReal').innerText = '$' + rTotal.toFixed(2);
            document.getElementById('tUnreal').innerText = '$' + uTotal.toFixed(2);
        }

        function renderAiTargets(aiTargets, portfolio) {
            const container = document.getElementById('ai-targets');
            let html = '';
            const items = Object.values(aiTargets).filter(s => ORDEN_UNIVERSO.includes(s.symbol));
            items.forEach(s => {
                const qty = portfolio[s.symbol]?.qty ?? 0;
                const isLocked = qty !== 0;
                html += `
                <div class="p-3 rounded-lg flex justify-between items-center ${s.action==='COMPRAR'?'bg-green-900/20 border border-green-800':'bg-red-900/20 border border-red-800'}">
                    <div>
                        <span class="text-white font-bold">${s.symbol}</span> <span class="text-xs px-2 py-0.5 rounded font-bold ${s.action==='COMPRAR'?'bg-green-600 text-white':'bg-red-600 text-white'}">${s.action}</span>
                        ${s.auto ? '<span class="bg-blue-600 text-white text-[9px] px-1.5 py-0.5 rounded font-bold ml-1">⚡ AUTO</span>' : ''}
                        <div class="text-xs text-gray-400 mt-1">Confianza IA: <span class="text-purple-400 font-bold">${(s.prob*100).toFixed(1)}%</span> | EV: <span class="text-green-400 font-bold">$${s.ev.toFixed(2)}</span></div>
                    </div>
                    <button ${isLocked?'disabled':''} onclick="sendTrade('${s.symbol}', '${s.action==='COMPRAR'?'LONG':'SHORT'}', ${s.price})" class="${isLocked?'opacity-40 bg-gray-700':'bg-purple-600 hover:bg-purple-500'} text-white px-3 py-1.5 rounded text-xs font-bold cursor-pointer">${isLocked?'EN CURSO':'EJECUTAR'}</button>
                </div>`;
            });
            container.innerHTML = html || '<p class="text-gray-500 text-center py-4">Esperando convergencia Q-EV...</p>';
        }

        function renderLogs(logsList) {
            const l = document.getElementById('logs');
            l.innerHTML = logsList.map(log => `<div class="text-gray-300">${log}</div>`).join('');
        }
    </script>
</body>
</html>
"""

@app.get("/")
def read_root():
    return HTMLResponse(HTML_UI)

@app.get("/api/state")
async def get_state():
    raw_telemetry = await r_client.hgetall('hft_state_telemetry')
    raw_ai = await r_client.hgetall('hft_state_ai_targets')
    raw_portfolio = await r_client.get('hft_state_portfolio')
    raw_logs = await r_client.lrange('hft_state_logs', 0, 49)

    telemetry = {k: json.loads(v) for k, v in raw_telemetry.items()} if raw_telemetry else {}
    ai_targets = {k: json.loads(v) for k, v in raw_ai.items()} if raw_ai else {}
    portfolio = json.loads(raw_portfolio) if raw_portfolio else {}

    return JSONResponse({
        "telemetry": telemetry,
        "portfolio": portfolio,
        "ai_targets": ai_targets,
        "logs": raw_logs or []
    })

@app.post("/api/trade")
async def handle_trade(payload: dict):
    action = payload.get("action")
    if action == "CLOSE_ALL":
        await r_client.publish('hft_signals', "CLOSE_ALL_POSITIONS")
    else:
        sym = payload.get("symbol")
        px = float(payload.get("price", 0.0))
        await r_client.publish('hft_signals', f"🧑‍💻 [MANUAL TRADE] {action} {sym} @ {px:.4f}")
    return {"status": "ok"}

def run_telemetry():
    uvicorn.run("backend_services:app", host="0.0.0.0", port=8000, log_level="error")

if __name__ == "__main__":
    Process(target=run_ingestion).start()
    Process(target=run_execution).start()
    Process(target=run_telemetry).start()
%%writefile inference.py
import asyncio, zmq, zmq.asyncio, torch, json, time, os, shutil
import torch.nn as nn
import redis.asyncio as aioredis

CUDA_AVAILABLE = torch.cuda.is_available()
device = torch.device("cuda" if CUDA_AVAILABLE else "cpu")
if not CUDA_AVAILABLE:
    torch.set_num_threads(min(os.cpu_count() or 4, 8))

LOCAL_MODEL_PATH = "modelo_hft.pth"
DRIVE_MODEL_PATH = "/content/drive/MyDrive/HFT_GPU_CORE/modelo_hft.pth"

r = aioredis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
UNIVERSO = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT", "AVAXUSDT", "DOTUSDT", "LINKUSDT", "POLUSDT"]
sym_idx = {sym: idx for idx, sym in enumerate(UNIVERSO)}
PERFIL_VOLATILIDAD = {
    "BTCUSDT": 0.005, "ETHUSDT": 0.006, "XRPUSDT": 0.010, "ADAUSDT": 0.012,
    "DOTUSDT": 0.012, "LINKUSDT": 0.014, "SOLUSDT": 0.015, "POLUSDT": 0.015,
    "AVAXUSDT": 0.018, "DOGEUSDT": 0.025
}


class PredictorLSTM(nn.Module):
    def __init__(self):
        super().__init__()
        self.lstm = nn.LSTM(2, 16, 2, batch_first=True)
        self.fc = nn.Linear(16, 1)

    def forward(self, x):
        out, _ = self.lstm(x)
        return torch.sigmoid(self.fc(out[:, -1, :]))


def resolver_ruta_modelo() -> str | None:
    if os.path.exists(LOCAL_MODEL_PATH):
        return LOCAL_MODEL_PATH
    if os.path.exists(DRIVE_MODEL_PATH):
        try:
            shutil.copy2(DRIVE_MODEL_PATH, LOCAL_MODEL_PATH)
            return LOCAL_MODEL_PATH
        except Exception:
            return DRIVE_MODEL_PATH
    return None


modelo = PredictorLSTM().to(device)
ruta_inicial = resolver_ruta_modelo()
last_mtime = 0.0

if ruta_inicial:
    try:
        modelo.load_state_dict(torch.load(ruta_inicial, map_location=device))
        last_mtime = os.path.getmtime(ruta_inicial)
        print(f"🧠 [IA] Pesos restaurados automáticamente desde {ruta_inicial}", flush=True)
    except Exception as e:
        print(f"⚠️ [IA] Error cargando modelo inicial: {e}", flush=True)
else:
    print("ℹ️ [IA] Sin modelo entrenado aún; usando pesos iniciales hasta generar modelo_hft.pth", flush=True)

modelo.eval()

t_master = torch.zeros((len(UNIVERSO), 10, 2), dtype=torch.float32, device=device)
t_buf = torch.zeros((len(UNIVERSO), 2), dtype=torch.float32).pin_memory() if CUDA_AVAILABLE else torch.zeros((len(UNIVERSO), 2), dtype=torch.float32)
dirty_ticks = [False] * len(UNIVERSO)
micro_st = {sym: {"imb": 0.5} for sym in UNIVERSO}
cooldown = {sym: 0.0 for sym in UNIVERSO}


async def feed_zmq():
    ctx = zmq.asyncio.Context()
    sock = ctx.socket(zmq.SUB)
    sock.connect("tcp://127.0.0.1:5555")
    sock.setsockopt_string(zmq.SUBSCRIBE, "")
    while True:
        try:
            raw = await sock.recv_string()
            sym, pay = raw.split(" ", 1)
            idx = sym_idx.get(sym)
            if idx is not None:
                d = json.loads(pay)
                ask = float(d['ask'])
                bid = float(d['bid'])
                if ask > 0 and bid > 0:
                    t_buf[idx, 0], t_buf[idx, 1] = ask, bid
                    dirty_ticks[idx] = True
        except Exception as e:
            print(f"⚠️ [feed_zmq] Error: {e}", flush=True)
            await asyncio.sleep(0.05)


async def feed_redis():
    pubsub = r.pubsub()
    await pubsub.subscribe('hft_microflow')
    async for msg in pubsub.listen():
        if msg.get('type') == 'message':
            try:
                data = json.loads(msg['data'])
                sym = data.get('symbol')
                if sym in micro_st:
                    micro_st[sym]["imb"] = float(data.get("imbalance", 0.5))
            except Exception:
                pass


def sincronizar_pesos_si_cambiaron():
    global last_mtime
    candidatos = [p for p in [DRIVE_MODEL_PATH, LOCAL_MODEL_PATH] if os.path.exists(p)]
    if not candidatos:
        return
    ruta_mas_reciente = max(candidatos, key=os.path.getmtime)
    cur_mtime = os.path.getmtime(ruta_mas_reciente)
    if cur_mtime > last_mtime:
        try:
            if ruta_mas_reciente == DRIVE_MODEL_PATH:
                shutil.copy2(DRIVE_MODEL_PATH, f"{LOCAL_MODEL_PATH}.tmp")
                os.replace(f"{LOCAL_MODEL_PATH}.tmp", LOCAL_MODEL_PATH)
            modelo.load_state_dict(torch.load(ruta_mas_reciente, map_location=device))
            modelo.eval()
            last_mtime = cur_mtime
            print(f"♻️ [IA] Pesos recargados en caliente desde {ruta_mas_reciente}", flush=True)
        except Exception as e:
            print(f"⚠️ [IA] Error en recarga en caliente: {e}", flush=True)


async def ciclo():
    global t_master
    while True:
        try:
            sincronizar_pesos_si_cambiaron()

            updated_indices = [i for i, flag in enumerate(dirty_ticks) if flag]
            if updated_indices:
                buf_dev = t_buf.to(device, non_blocking=True) if CUDA_AVAILABLE else t_buf
                for i in updated_indices:
                    t_master[i] = torch.roll(t_master[i], shifts=-1, dims=0)
                    t_master[i, -1, :] = buf_dev[i]
                    dirty_ticks[i] = False

            min_v = t_master[:, :, 1].min(dim=1, keepdim=True)[0].unsqueeze(-1)
            max_v = t_master[:, :, 0].max(dim=1, keepdim=True)[0].unsqueeze(-1) + 1e-5
            denom = torch.clamp(max_v - min_v, min=1e-5)
            t_norm = (t_master - min_v) / denom

            with torch.no_grad():
                probs = modelo(t_norm).squeeze()

            precios = t_master[:, -1, 0]
            now = time.time()

            raw_port = await r.get('hft_state_portfolio')
            portfolio = json.loads(raw_port) if raw_port else {}

            for idx, sym in enumerate(UNIVERSO):
                p_up = float(probs[idx].item())
                px = float(precios[idx].item())
                if px <= 0 or float(min_v[idx].item()) <= 0:
                    continue

                raw_t = await r.hget('hft_state_telemetry', sym)
                pay_t = json.loads(raw_t) if raw_t else {"symbol": sym, "price": px}
                pay_t["p_up"] = p_up
                await r.hset('hft_state_telemetry', sym, json.dumps(pay_t))

                if now < cooldown[sym]:
                    continue

                imb = micro_st[sym]["imb"]
                imb_bias = (imb - 0.5) * 0.10
                atr = px * PERFIL_VOLATILIDAD.get(sym, 0.01)
                ev_l = (p_up * (1.8 * atr)) - ((1 - p_up) * (0.9 * atr)) - (px * 0.0019) + (imb_bias * atr)
                ev_s = ((1 - p_up) * (1.8 * atr)) - (p_up * (0.9 * atr)) - (px * 0.0019) - (imb_bias * atr)
                is_open = portfolio.get(sym, {}).get("qty", 0.0) != 0

                if p_up >= 0.525 and ev_l > 0.05:
                    is_auto = (p_up >= 0.62 and ev_l >= 1.5 and not is_open)
                    payload = {
                        "symbol": sym, "action": "COMPRAR", "prob": p_up,
                        "p_up": p_up, "price": px, "ev": ev_l, "auto": is_auto, "active": True
                    }
                    await r.publish('hft_ai_targets', json.dumps(payload))
                    await r.hset('hft_state_ai_targets', sym, json.dumps(payload))
                    if is_auto:
                        await r.publish('hft_signals', f"🤖 [AUTO-EXEC AI] LONG {sym} @ {px:.4f}")
                    cooldown[sym] = now + 5.0
                elif (1.0 - p_up) >= 0.525 and ev_s > 0.05:
                    p_down = 1.0 - p_up
                    is_auto = (p_down >= 0.62 and ev_s >= 1.5 and not is_open)
                    payload = {
                        "symbol": sym, "action": "VENDER", "prob": p_down,
                        "p_up": p_up, "price": px, "ev": ev_s, "auto": is_auto, "active": True
                    }
                    await r.publish('hft_ai_targets', json.dumps(payload))
                    await r.hset('hft_state_ai_targets', sym, json.dumps(payload))
                    if is_auto:
                        await r.publish('hft_signals', f"🤖 [AUTO-EXEC AI] SHORT {sym} @ {px:.4f}")
                    cooldown[sym] = now + 5.0
                else:
                    await r.publish('hft_ai_targets', json.dumps({"symbol": sym, "active": False}))
                    await r.hdel('hft_state_ai_targets', sym)

        except Exception as e:
            print(f"⚠️ [ciclo] Error en iteración: {e}", flush=True)

        await asyncio.sleep(0.05)


async def main():
    await asyncio.gather(feed_zmq(), feed_redis(), ciclo())


if __name__ == "__main__":
    asyncio.run(main())
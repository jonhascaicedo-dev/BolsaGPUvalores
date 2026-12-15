%%writefile data_logger.py
import asyncio, json, os, csv
import redis.asyncio as aioredis
from datetime import datetime, timezone

DATA_FILE = "hft_datalake.csv"
BATCH_SIZE = 100

def _volcar_buffer(buffer: list):
    if not buffer:
        return
    with open(DATA_FILE, 'a', newline='') as f:
        csv.writer(f).writerows(buffer)
    buffer.clear()

async def logger_main():
    r = aioredis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
    pubsub = r.pubsub()
    await pubsub.subscribe('hft_microflow')
    if not os.path.isfile(DATA_FILE):
        with open(DATA_FILE, 'w', newline='') as f:
            csv.writer(f).writerow(["timestamp", "symbol", "price", "spread", "imbalance", "bid_qty", "ask_qty", "cvd"])
    buffer = []
    try:
        async for msg in pubsub.listen():
            if msg.get('type') == 'message':
                try:
                    d = json.loads(msg['data'])
                    buffer.append([
                        datetime.now(timezone.utc).isoformat(),
                        d.get("symbol"), d.get("price"), d.get("spread"),
                        d.get("imbalance"), d.get("bid_qty"), d.get("ask_qty"), d.get("cvd")
                    ])
                    if len(buffer) >= BATCH_SIZE:
                        _volcar_buffer(buffer)
                except Exception as e:
                    print(f"⚠️ [logger] Error procesando tick: {e}", flush=True)
    except asyncio.CancelledError:
        pass
    finally:
        try:
            _volcar_buffer(buffer)
        except Exception as e:
            print(f"⚠️ [logger] Error en flush final: {e}", flush=True)

if __name__ == "__main__":
    asyncio.run(logger_main())
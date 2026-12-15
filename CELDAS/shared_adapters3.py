%%writefile shared_adapters.py
import time, asyncio, json, os, websockets
import ccxt.async_support as ccxt
from abc import ABC, abstractmethod


class BaseExchangeAdapter(ABC):
    @abstractmethod
    async def escuchar_stream_publico(self, symbols: list, market_feed_callback):
        pass

    @abstractmethod
    async def enviar_orden_real(self, symbol: str, side: str, quantity: float, price: float) -> dict:
        pass


def _activar_sandbox_seguro(exchange_obj):
    if not hasattr(exchange_obj, "set_sandbox_mode"):
        return
    test_urls = (exchange_obj.urls or {}).get("test")
    if not test_urls:
        return
    try:
        exchange_obj.set_sandbox_mode(True)
    except Exception:
        pass


class UniversalExchangeAdapter(BaseExchangeAdapter):
    def __init__(self):
        self.exchange_id = os.getenv("EXCHANGE_NAME", "mexc").lower().strip()
        self.api_key = os.getenv("EXCHANGE_API_KEY", "").strip()
        self.api_secret = os.getenv("EXCHANGE_API_SECRET", "").strip()
        self.sandbox = os.getenv("EXCHANGE_SANDBOX", "true").lower() == "true"

        exchange_class = getattr(ccxt, self.exchange_id, ccxt.mexc)
        self.exchange = exchange_class({
            "apiKey": self.api_key,
            "secret": self.api_secret,
            "enableRateLimit": True
        })
        if self.sandbox:
            _activar_sandbox_seguro(self.exchange)

        sec_id = os.getenv("SECONDARY_EXCHANGE_NAME", "bingx").strip().lower()
        sec_key = os.getenv("SECONDARY_API_KEY", "").strip()
        sec_secret = os.getenv("SECONDARY_API_SECRET", "").strip()
        self.secondary_exchange_id = sec_id
        self.secondary_exchange = None

        if sec_id and sec_key and sec_secret and hasattr(ccxt, sec_id):
            sec_class = getattr(ccxt, sec_id)
            self.secondary_exchange = sec_class({
                "apiKey": sec_key,
                "secret": sec_secret,
                "enableRateLimit": True
            })

    async def escuchar_stream_publico(self, symbols: list, cb):
        streams = "/".join([f"{s.lower()}@bookTicker" for s in symbols])
        endpoints = [
            f"wss://stream.binance.us:9443/stream?streams={streams}",
            f"wss://stream.binance.com:9443/stream?streams={streams}"
        ]
        ep_index = 0
        while True:
            try:
                async with websockets.connect(
                    endpoints[ep_index],
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=10
                ) as ws:
                    print(f"✅ [EXCHANGE WS] Stream conectado a {endpoints[ep_index].split('/')[2]}", flush=True)
                    while True:
                        msg = json.loads(await ws.recv())
                        if "data" in msg:
                            d = msg["data"]
                            cb(d["s"], float(d["b"]), float(d["B"]), float(d["a"]), float(d["A"]))
            except Exception as e:
                if "451" in str(e):
                    ep_index = (ep_index + 1) % len(endpoints)
                await asyncio.sleep(2)

    async def enviar_orden_real(self, symbol: str, side: str, qty: float, price: float) -> dict:
        if self.sandbox or not self.api_key or not self.api_secret:
            slippage = price * 0.0005
            fill_px = price + slippage if side == "BUY" else price - slippage
            return {"status": "SUCCESS", "txid": f"SIM-{int(time.time()*1000)}", "fill_price": fill_px}

        try:
            pair = symbol.replace("USDT", "/USDT")
            order = await self.exchange.create_order(pair, "market", side.lower(), qty)
            return {"status": "SUCCESS", "txid": order["id"], "fill_price": order.get("average") or price}
        except Exception as e:
            return {"status": "ERROR", "error": str(e)}

    async def consultar_ticker_secundario(self, symbol: str) -> dict | None:
        if not self.secondary_exchange:
            return None
        try:
            pair = symbol.replace("USDT", "/USDT")
            ticker = await self.secondary_exchange.fetch_ticker(pair)
            return {
                "exchange": self.secondary_exchange_id,
                "symbol": symbol,
                "bid": ticker.get("bid"),
                "ask": ticker.get("ask"),
                "last": ticker.get("last")
            }
        except Exception as e:
            return {"exchange": self.secondary_exchange_id, "symbol": symbol, "error": str(e)}


class ExchangeFactory:
    @staticmethod
    def crear_adapter() -> BaseExchangeAdapter:
        return UniversalExchangeAdapter()
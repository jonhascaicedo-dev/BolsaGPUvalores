import subprocess, time

print("📦 1. Instalando Redis y dependencias de Python...", flush=True)
subprocess.run("apt-get update -qq && apt-get install -y redis-server -qq", shell=True, check=True)
subprocess.run("pip install -q redis pyzmq ccxt fastapi uvicorn websockets torch pandas numpy", shell=True, check=True)

print("🧹 2. Liberando puertos y encendiendo Redis...", flush=True)
subprocess.run("fuser -k -9 5555/tcp 8000/tcp 6379/tcp || true", shell=True)
subprocess.run("pkill -9 -f 'backend_services.py|inference.py|train_model.py|data_logger.py' || true", shell=True)
subprocess.run("redis-server --daemonize yes", shell=True, check=True)
time.sleep(2)
subprocess.run("redis-cli flushall > /dev/null 2>&1", shell=True)

print("✅ Entorno y Redis listos.")
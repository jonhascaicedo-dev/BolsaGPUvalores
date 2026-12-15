import os, subprocess, time
from google.colab import output

os.environ["EXCHANGE_NAME"] = os.getenv("EXCHANGE_NAME", "mexc")
os.environ["EXCHANGE_API_KEY"] = os.getenv("EXCHANGE_API_KEY", "")
os.environ["EXCHANGE_API_SECRET"] = os.getenv("EXCHANGE_API_SECRET", "")
os.environ["EXCHANGE_SANDBOX"] = os.getenv("EXCHANGE_SANDBOX", "true")

os.environ["SECONDARY_EXCHANGE_NAME"] = os.getenv("SECONDARY_EXCHANGE_NAME", "bingx")
os.environ["SECONDARY_API_KEY"] = os.getenv("SECONDARY_API_KEY", "")
os.environ["SECONDARY_API_SECRET"] = os.getenv("SECONDARY_API_SECRET", "")

subprocess.run("fuser -k -9 5555/tcp 8000/tcp || true", shell=True)
subprocess.run("pkill -9 -f 'backend_services.py|inference.py|data_logger.py' || true", shell=True)
subprocess.run("redis-cli HDEL hft_state_telemetry MATICUSDT > /dev/null 2>&1 || true", shell=True)
subprocess.run("redis-cli HDEL hft_state_ai_targets MATICUSDT > /dev/null 2>&1 || true", shell=True)
time.sleep(1)

for logf in ["backend.log", "logger.log", "ai_engine.log"]:
    open(logf, "w").close()

subprocess.Popen("nohup python -u backend_services.py > backend.log 2>&1 &", shell=True)
time.sleep(3)
subprocess.Popen("nohup python -u data_logger.py > logger.log 2>&1 &", shell=True)
subprocess.Popen("nohup python -u inference.py > ai_engine.log 2>&1 &", shell=True)
time.sleep(3)

dashboard_url = output.eval_js("google.colab.kernel.proxyPort(8000)")
modo = "SIMULACIÓN" if (os.environ["EXCHANGE_SANDBOX"].lower() == "true" or not os.environ["EXCHANGE_API_KEY"]) else "PRODUCCIÓN REAL"
print(f"🚀 Sistema iniciado en {modo} con {os.environ['EXCHANGE_NAME'].upper()}.")
print(f"👉 Dashboard: {dashboard_url}", flush=True)
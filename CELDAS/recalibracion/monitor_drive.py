import time, subprocess, shutil, os, redis, json, hashlib
from datetime import datetime
from IPython.display import clear_output

r = redis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
BACKUP_DIR = '/content/drive/MyDrive/HFT_GPU_CORE'
SNAPSHOT_DIR = f'{BACKUP_DIR}/snapshots'

INTERVALO_DATALAKE = 600
INTERVALO_MODELO   = 1800
INTERVALO_SNAPSHOT = 3600

estado_backup = {
    "ultimo_datalake": 0.0,
    "ultimo_modelo": 0.0,
    "ultimo_snapshot": 0.0,
    "hash_modelo": "",
    "mensaje": "Esperando primer ciclo..."
}

def obtener_md5(ruta: str) -> str:
    if not os.path.exists(ruta):
        return ""
    h = hashlib.md5()
    with open(ruta, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()

def copia_atomica(origen: str, destino: str) -> bool:
    if not os.path.exists(origen):
        return False
    tmp_dest = f"{destino}.tmp"
    shutil.copy2(origen, tmp_dest)
    os.replace(tmp_dest, destino)
    return True

def respaldar_artefactos_seguro(ahora_ts: float, ahora_str: str):
    if not os.path.exists('/content/drive/MyDrive'):
        estado_backup["mensaje"] = "⚠️ Google Drive no montado"
        return

    os.makedirs(BACKUP_DIR, exist_ok=True)
    os.makedirs(SNAPSHOT_DIR, exist_ok=True)
    eventos = []

    if ahora_ts - estado_backup["ultimo_datalake"] >= INTERVALO_DATALAKE:
        if copia_atomica("hft_datalake.csv", f"{BACKUP_DIR}/hft_datalake.csv"):
            estado_backup["ultimo_datalake"] = ahora_ts
            eventos.append("CSV")

    hash_actual = obtener_md5("modelo_hft.pth")
    modelo_modificado = (hash_actual != "" and hash_actual != estado_backup["hash_modelo"])
    if modelo_modificado or (ahora_ts - estado_backup["ultimo_modelo"] >= INTERVALO_MODELO):
        if copia_atomica("modelo_hft.pth", f"{BACKUP_DIR}/modelo_hft.pth"):
            estado_backup["ultimo_modelo"] = ahora_ts
            estado_backup["hash_modelo"] = hash_actual
            eventos.append("PTH (Nuevo)" if modelo_modificado else "PTH")

    if ahora_ts - estado_backup["ultimo_snapshot"] >= INTERVALO_SNAPSHOT:
        tag = datetime.now().strftime("%Y%m%d_%H%M")
        copia_atomica("modelo_hft.pth", f"{SNAPSHOT_DIR}/modelo_hft_{tag}.pth")
        copia_atomica("hft_datalake.csv", f"{SNAPSHOT_DIR}/hft_datalake_{tag}.csv")
        estado_backup["ultimo_snapshot"] = ahora_ts
        eventos.append(f"Snapshot {tag}")

        archivos_snap = sorted(os.listdir(SNAPSHOT_DIR))
        if len(archivos_snap) > 12:
            for viejo in archivos_snap[:-12]:
                os.remove(os.path.join(SNAPSHOT_DIR, viejo))

    if eventos:
        estado_backup["mensaje"] = f"✅ Guardado [{', '.join(eventos)}] a las {ahora_str.split()[1]}"
    else:
        prox_csv = max(0, int((INTERVALO_DATALAKE - (ahora_ts - estado_backup["ultimo_datalake"])) / 60))
        estado_backup["mensaje"] = f"OK | Próx. CSV en {prox_csv}m"

print("🛡️ Monitor activo (Ctrl+C para detener)...")

try:
    while True:
        clear_output(wait=True)
        ahora_ts = time.time()
        ahora_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        respaldar_artefactos_seguro(ahora_ts, ahora_str)

        ps = subprocess.getoutput("ps aux | grep -E 'backend_services|inference|data_logger' | grep -v grep")
        n_procs = len(ps.strip().splitlines()) if ps.strip() else 0
        n_ticks = sum(1 for _ in open("hft_datalake.csv")) - 1 if os.path.exists("hft_datalake.csv") else 0
        raw_port = r.get('hft_state_portfolio')
        portfolio = json.loads(raw_port) if raw_port else {}
        pos_abiertas = [s for s, d in portfolio.items() if d.get("qty", 0) != 0]
        gpu_info = subprocess.getoutput("nvidia-smi --query-gpu=name,utilization.gpu,memory.used,memory.total --format=csv,noheader")

        print(f"============================================================")
        print(f"⏱️  MONITOR HFT-GPU-CORE  |  Pulso: {ahora_str}")
        print(f"============================================================")
        print(f"⚙️  Microservicios activos : {n_procs}/3 {'✅' if n_procs == 3 else '⚠️ REVISAR'}")
        print(f"📊 Ticks en Datalake      : {n_ticks:,}")
        print(f"🔒 Posiciones abiertas    : {len(pos_abiertas)} {pos_abiertas if pos_abiertas else ''}")
        print(f"💾 Respaldo Drive         : {estado_backup['mensaje']}")
        print(f"------------------------------------------------------------")
        print(f"🎮 Estado GPU (CUDA)      : {gpu_info if gpu_info else 'CPU Mode (Sin GPU)'}")
        print(f"============================================================")
        time.sleep(30)
except KeyboardInterrupt:
    respaldar_artefactos_seguro(time.time() + INTERVALO_DATALAKE, datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
    print("\n🛑 Monitor detenido. Respaldo final ejecutado.")
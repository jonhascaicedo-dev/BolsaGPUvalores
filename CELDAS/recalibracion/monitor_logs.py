import os, shutil, subprocess

DRIVE_DIR = "/content/drive/MyDrive/HFT_GPU_CORE"
os.makedirs(DRIVE_DIR, exist_ok=True)

for logf in ["backend.log", "logger.log", "ai_engine.log"]:
    print(f"=== {logf} ===")
    if os.path.exists(logf):
        out = subprocess.run(["tail", "-n", "15", logf], capture_output=True, text=True)
        print(out.stdout.strip() or "(vacío)")

for fname in ["hft_datalake.csv", "modelo_hft.pth", "train_model.py"]:
    if os.path.exists(fname):
        tmp_p = os.path.join(DRIVE_DIR, f"{fname}.tmp")
        shutil.copy2(fname, tmp_p)
        os.replace(tmp_p, os.path.join(DRIVE_DIR, fname))
        print(f"✅ Sincronizado a Drive: {fname}")

ps = subprocess.run("ps aux | grep -E 'backend_services|inference|data_logger' | grep -v grep", shell=True, capture_output=True, text=True)
print("\n=== PROCESOS ===")
print(ps.stdout.strip())

wc = subprocess.run(["wc", "-l", "hft_datalake.csv"], capture_output=True, text=True)
print("\nLíneas en hft_datalake.csv:", wc.stdout.strip())
import os, shutil, subprocess
from google.colab import drive

MOUNT_POINT = "/content/drive"
DRIVE_DIR = "/content/drive/MyDrive/HFT_GPU_CORE"

if not os.path.exists("/content/drive/MyDrive"):
    if os.path.isdir(MOUNT_POINT) and os.listdir(MOUNT_POINT):
        subprocess.run(["fusermount", "-u", MOUNT_POINT], check=False)
        if os.listdir(MOUNT_POINT):
            shutil.rmtree(MOUNT_POINT)
    drive.mount(MOUNT_POINT, force_remount=True)

os.makedirs(DRIVE_DIR, exist_ok=True)

for fname in ["train_model.py", "hft_datalake.csv", "modelo_hft.pth"]:
    drive_file = os.path.join(DRIVE_DIR, fname)
    if not os.path.exists(fname) and os.path.exists(drive_file):
        shutil.copy2(drive_file, fname)
        print(f"♻️ Restaurado desde Drive a /content: {fname}")
    elif os.path.exists(fname):
        tmp_path = os.path.join(DRIVE_DIR, f"{fname}.tmp")
        shutil.copy2(fname, tmp_path)
        os.replace(tmp_path, drive_file)
        print(f"✅ Sincronizado hacia Drive: {drive_file}")

print("\n📂 Archivos en Drive:")
subprocess.run(["ls", "-lh", DRIVE_DIR], check=False)
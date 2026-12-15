%%writefile train_model.py
import pandas as pd, numpy as np, torch, torch.nn as nn, os, shutil
from torch.utils.data import TensorDataset, DataLoader

DRIVE_DIR = "/content/drive/MyDrive/HFT_GPU_CORE"

class PredictorLSTM(nn.Module):
    def __init__(self):
        super().__init__()
        self.lstm = nn.LSTM(2, 16, 2, batch_first=True)
        self.fc = nn.Linear(16, 1)
    def forward(self, x):
        out, _ = self.lstm(x)
        return torch.sigmoid(self.fc(out[:, -1, :]))

def sincronizar_a_drive():
    if not os.path.exists("/content/drive/MyDrive"):
        return
    os.makedirs(DRIVE_DIR, exist_ok=True)
    for fname in ["train_model.py", "hft_datalake.csv", "modelo_hft.pth"]:
        if os.path.exists(fname):
            tmp_p = os.path.join(DRIVE_DIR, f"{fname}.tmp")
            shutil.copy2(fname, tmp_p)
            os.replace(tmp_p, os.path.join(DRIVE_DIR, fname))

def train():
    data_path = "hft_datalake.csv"
    drive_data = os.path.join(DRIVE_DIR, "hft_datalake.csv")
    if not os.path.exists(data_path) and os.path.exists(drive_data):
        shutil.copy2(drive_data, data_path)

    if not os.path.exists(data_path):
        print("❌ ERROR: No se encontró 'hft_datalake.csv'")
        return
    df = pd.read_csv(data_path).dropna()
    if len(df) < 150:
        print("⚠️ Pocos datos para entrenar (mínimo 150 ticks).")
        return

    X_list, y_list = [], []
    for sym, group in df.groupby("symbol"):
        prices, spreads = group['price'].values, group['spread'].values
        asks, bids = prices + (spreads / 2), prices - (spreads / 2)
        for i in range(len(group) - 15):
            seq_a, seq_b = asks[i : i + 10], bids[i : i + 10]
            m_p, mx_p = min(seq_b), max(seq_a) + 1e-5
            seq = np.column_stack(((seq_a - m_p) / (mx_p - m_p), (seq_b - m_p) / (mx_p - m_p)))
            target = 1.0 if prices[i + 14] > prices[i + 9] else 0.0
            X_list.append(seq)
            y_list.append(target)

    if not X_list:
        return
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    model = PredictorLSTM().to(device)
    loader = DataLoader(TensorDataset(torch.tensor(np.array(X_list), dtype=torch.float32), torch.tensor(np.array(y_list), dtype=torch.float32).unsqueeze(1)), batch_size=32, shuffle=True)
    opt = torch.optim.Adam(model.parameters(), lr=0.005)

    print(f"🚀 Entrenando modelo en {device.type.upper()}...")
    for ep in range(15):
        for b_X, b_y in loader:
            b_X, b_y = b_X.to(device), b_y.to(device)
            opt.zero_grad()
            nn.BCELoss()(model(b_X), b_y).backward()
            opt.step()

    torch.save(model.state_dict(), "modelo_hft.pth")
    sincronizar_a_drive()
    print("✅ ENTRENAMIENTO EXITOSO. 'modelo_hft.pth' generado y sincronizado.")

if __name__ == '__main__':
    train()
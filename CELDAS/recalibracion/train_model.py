import subprocess

subprocess.run(["python", "train_model.py"], check=True)
subprocess.run(["tail", "-n", "10", "ai_engine.log"], check=False)
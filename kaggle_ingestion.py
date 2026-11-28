# Databricks notebook source
# MAGIC %pip install kagglehub
# MAGIC dbutils.library.restartPython()

# COMMAND ----------

import kagglehub
print("kagglehub OK")


# COMMAND ----------

import os, json
from pathlib import Path

username = "keymaxc"
key      = "KGAT_85d8733b31238b25827cea00feb627a5"

kaggle_dir = Path(os.path.expanduser("~/.kaggle"))
kaggle_dir.mkdir(parents=True, exist_ok=True)

p = kaggle_dir / "kaggle.json"
p.write_text(json.dumps({"username": username, "key": key}))
os.chmod(p, 0o600)

print("Wrote:", p)


# COMMAND ----------

import os
print(os.path.exists(os.path.expanduser("~/.kaggle/kaggle.json")))
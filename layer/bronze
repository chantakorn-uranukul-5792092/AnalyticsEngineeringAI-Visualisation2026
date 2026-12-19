# PROMPT : build bronze layer that load each raw CSV into the database unchanged. name the table as bronze_<name>. 
# Keep every value as text so nothing is changed, add the source file name and load time. And make sure rerun are safe

# Bronze layer: load each raw CSV unchanged and save it as bronze_<name>
import os
from datetime import datetime
import pandas as pd
import config

def build_bronze():
    os.makedirs(config.BRONZE_DIR, exist_ok=True)
    loaded_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")   # one load time per run

    for name, file in config.FILES.items():
        path = f"{config.RAW_DIR}/{file}"

        # dtype=str keeps every value as text; keep_default_na=False stops blanks becoming NaN
        df = pd.read_csv(path, dtype=str, keep_default_na=False)

        # Load information
        df["_source_file"] = path
        df["_loaded_at"] = loaded_at

        # Writing to the same file name overwrites it, so reruns are safe (no duplicates)
        out = f"{config.BRONZE_DIR}/bronze_{name}.csv"
        df.to_csv(out, index=False)
        print(f"bronze_{name}: {len(df)} rows")

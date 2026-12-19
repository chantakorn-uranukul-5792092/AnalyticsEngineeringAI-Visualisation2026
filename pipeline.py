# PROMPT : build a pipeline that read from config and layer/bronze so we can pull everything from github to colab
# PROMPT : update the pipeline.py to include silver layer

# Runs the medallion pipeline in order.
# Settings come from config.py, and the logic for each layer lives in the layer/ folder.
import config
from layer.bronze import build_bronze
from layer.silver import build_silver

print("Raw data folder:", config.RAW_DIR)

print("\n--- Bronze: load raw CSVs unchanged ---")
build_bronze()

print("\n--- Silver: clean using the decision list ---")
build_silver()

# later: from layer.gold import build_gold / build_gold()

# PROMPT : build a pipeline that read from config and layer/bronze so we can pull everything from github to colab
# PROMPT : update the pipeline.py to include silver layer
# PROMPT : update the pipeline.py to include gold table
# PROMPT : update the pipeline.py to run the silver checks before gold

# Runs the medallion pipeline in order.
# Settings come from config.py, and the logic for each layer lives in the layer/ folder.
import config
from layer.bronze import build_bronze
from layer.silver import build_silver, check_silver
from layer.gold import build_gold

print("Raw data folder:", config.RAW_DIR)

print("\n--- Bronze: load raw CSVs unchanged ---")
build_bronze()

print("\n--- Silver: clean using the decision list ---")
build_silver()
print("\n--- Silver checks: stop here if a \"fail\" check finds bad rows ---")
check_silver()

print("\n--- Gold: monthly branch table for 2025 ---")
build_gold()

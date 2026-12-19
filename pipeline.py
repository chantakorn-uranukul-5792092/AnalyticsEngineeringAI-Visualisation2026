# PROMPT : build a pipeline that read from config and layer/bronze so we can pull everything from github to colab

# Runs the pipeline: settings come from config, logic from the layer/ folder
import config
from layer.bronze import build_bronze

print("Raw data folder:", config.RAW_DIR)
build_bronze()
# later: from layer.silver import build_silver / build_silver()
# later: from layer.gold import build_gold / build_gold()

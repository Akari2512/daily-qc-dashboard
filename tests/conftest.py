import os
import sys

# Ensure root directory and plugins directory are in sys.path when running tests
ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
PLUGINS_DIR = os.path.join(ROOT_DIR, "airflow", "plugins")

if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

if PLUGINS_DIR not in sys.path:
    sys.path.insert(0, PLUGINS_DIR)

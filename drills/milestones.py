"""Find a milestone's own code, so that one drill script can be used on every milestone."""

import importlib
import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
FOLDERS = {1: "milestone_1_two_scripts", 2: "milestone_2_kafka", 3: "milestone_3_counted_once", 4: "milestone_4_schemas", 5: "milestone_5_spark", 6: "milestone_6_flink", 7: "milestone_7_live"}


def folder(milestone: int) -> Path:
    if milestone not in FOLDERS:
        raise SystemExit(f"Milestone {milestone} is not built yet. Built so far: {sorted(FOLDERS)}")
    return PROJECT_DIR / "src" / FOLDERS[milestone]


def load(milestone: int, module: str = "marigold_pipeline.pipeline"):
    """Import a module of one milestone's package. Every milestone is its own folder."""
    path = str(folder(milestone))
    if path not in sys.path:
        sys.path.insert(0, path)
    for name in [m for m in sys.modules if m == "marigold_pipeline" or m.startswith("marigold_pipeline.")]:
        if not getattr(sys.modules[name], "__file__", "").startswith(path):
            del sys.modules[name]  # another milestone's code was loaded before. Forget it
    return importlib.import_module(module)

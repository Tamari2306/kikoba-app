"""
run_dev.py: run the Flask backend locally against loopay-dev ONLY.

    .venv\\Scripts\\python dev\\run_dev.py        -> http://localhost:5000

Loads backend/.env.dev and refuses to start unless DATABASE_URL points at loopay-dev.
"""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dev"))
from seed_dev import load_env  # noqa: E402  (same safety checks: refuses live / non-dev URLs)

load_env()
os.environ.setdefault("PYTHONIOENCODING", "utf-8")
sys.path.insert(0, str(ROOT / "backend"))
os.chdir(ROOT / "backend")

from app import app  # noqa: E402

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    app.run(host="0.0.0.0", port=port, debug=False)

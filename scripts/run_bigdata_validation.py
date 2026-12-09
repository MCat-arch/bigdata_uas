"""Bandingkan output pipeline Big Data dengan data/clean dan data/input."""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from bigdata import validate_outputs  # noqa: E402

res = validate_outputs.run()
print(json.dumps({k: {"identical": v.get("identical"), "mismatch": v.get("mismatch_total")}
                  for k, v in res.items()}, indent=2))

"""Verify published reports and reproduce the two provider comparisons."""
import hashlib
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path.insert(0, str(root / "overlay/verification/cross-rti/recovery-resume"))
from compare_runs import compare

files = json.loads((root / "SHA256.json").read_bytes())
for name, item in files.items():
    if hashlib.sha256((root / name).read_bytes()).hexdigest() != item["public_sha256"]:
        raise SystemExit("Digest mismatch: " + name)
for profile in ("primary", "latin1"):
    folder = root / profile
    result = compare(folder / "gorti", folder / "portico")
    if result != json.loads((folder / "cross-comparison.json").read_bytes()):
        raise SystemExit("Comparison mismatch: " + profile)
    print(profile, len(result["arms"]), "cross-provider arm comparisons reproduced")
print(len(files), "recorded file digests verified")

"""Check retained upstream files and the private export namespace (no network)."""
from pathlib import Path
import hashlib
import json
import re

component = Path(__file__).resolve().parents[2] / "components" / "mqtt"
upstream = component / "vendor" / "coreMQTT"
manifest = json.loads((upstream / "UPSTREAM.json").read_text(encoding="utf-8-sig"))
assert manifest["tag"] == "v2.3.1"
assert manifest["commit"] == "2beef04725328923e05e576b884212d53ec97af7"
checked = 0
for entry in manifest["files"]:
    target = (upstream / entry["path"]).resolve()
    assert target.is_relative_to(upstream.resolve()), entry["path"]
    assert hashlib.sha256(target.read_bytes()).hexdigest() == entry["sha256"], entry["path"]
    checked += 1
assert checked >= 14
namespace = (component / "private" / "BackendSymbols.cmake").read_text(encoding="utf-8-sig")
symbols = set()
for header in (upstream / "source").rglob("*.h"):
    for name in re.findall(r"\b(MQTT_[A-Za-z0-9_]+)\s*\(", header.read_text(encoding="utf-8-sig")):
        if re.search(r"[a-z]", name):
            symbols.add(name)
for name in symbols:
    assert f"{name}=ESPOS_MQTT311_{name}" in namespace, name
assert len(symbols) == 46
print(f"MQTT provenance: {checked} unchanged upstream files; {len(symbols)} private symbols")

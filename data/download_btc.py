"""Downloads the 400 Bitcoin files named in the manifest, unchanged, and checks each checksum (about 25 MB)."""
import hashlib
import json
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
BUCKET = "https://aws-public-blockchain.s3.us-east-2.amazonaws.com/"


def fetch(entry):
    target = HERE / "btc-transactions" / entry["name"]
    if not target.exists() or hashlib.sha256(target.read_bytes()).hexdigest() != entry["sha256"]:
        data = urllib.request.urlopen(BUCKET + urllib.parse.quote(entry["key"]), timeout=60).read()
        if hashlib.sha256(data).hexdigest() != entry["sha256"]:
            raise SystemExit(f"{entry['key']} has changed since the experiments")
        target.write_bytes(data)


files = json.loads((HERE / "btc-transactions-manifest.json").read_text())
(HERE / "btc-transactions").mkdir(exist_ok=True)
with ThreadPoolExecutor(16) as pool:
    list(pool.map(fetch, files))
print(len(files), "files ready, all checksums match")

import csv
import json
import os
import re
import sys
from datetime import datetime, timezone
from urllib.request import urlopen, Request
from concurrent.futures import ThreadPoolExecutor, as_completed

API_URL = "https://data.cms.gov/provider-data/api/1/metastore/schemas/dataset/items"

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.path.join(BASE_DIR, "data")
RAW_DIR = os.path.join(DATA_DIR, "raw")
PROCESSED_DIR = os.path.join(DATA_DIR, "processed")
STATE_DIR = os.path.join(BASE_DIR, "state")
STATE_FILE = os.path.join(STATE_DIR, "last_run.json")

MAX_WORKERS = 8  # parallelism


def ensure_dirs():
    os.makedirs(RAW_DIR, exist_ok=True)
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    os.makedirs(STATE_DIR, exist_ok=True)


def load_state():
    if not os.path.exists(STATE_FILE):
        return {"datasets": {}}
    with open(STATE_FILE, "r", encoding="utf-8") as f:
        return json.load(f)


def save_state(state):
    state["last_run_utc"] = datetime.now(timezone.utc).isoformat()
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2, sort_keys=True)


def fetch_json(url):
    req = Request(url, headers={"User-Agent": "cms-hospitals-pipeline/1.0"})
    with urlopen(req) as resp:
        return json.loads(resp.read().decode("utf-8"))


def is_hospitals_theme(dataset):
    themes = dataset.get("theme") or []
    # "theme" is typically a list of strings
    for t in themes:
        if isinstance(t, str) and "hospital" in t.lower():
            return True
    return False


def pick_csv_url(dataset):
    dists = dataset.get("distribution") or []
    for d in dists:
        if (d.get("mediaType") or "").lower() == "text/csv" and d.get("downloadURL"):
            return d["downloadURL"]
    return None


def snake_case(name: str) -> str:
    # lowercase, replace non-alnum with underscores, collapse repeats
    s = name.strip().lower()
    # normalize common curly apostrophes etc.
    s = s.replace("’", "").replace("'", "")
    s = re.sub(r"[^a-z0-9]+", "_", s)
    s = re.sub(r"_+", "_", s)
    s = s.strip("_")
    return s


def download_file(url, out_path):
    req = Request(url, headers={"User-Agent": "cms-hospitals-pipeline/1.0"})
    with urlopen(req) as resp, open(out_path, "wb") as f:
        while True:
            chunk = resp.read(1024 * 1024)
            if not chunk:
                break
            f.write(chunk)


def process_csv_to_snake_case(in_path, out_path):
    with open(in_path, "r", encoding="utf-8", newline="") as fin:
        reader = csv.reader(fin)
        header = next(reader)
        new_header = [snake_case(h) for h in header]

        with open(out_path, "w", encoding="utf-8", newline="") as fout:
            writer = csv.writer(fout)
            writer.writerow(new_header)
            for row in reader:
                writer.writerow(row)


def should_download(dataset_id, modified, state):
    prev = state["datasets"].get(dataset_id)
    if not prev:
        return True
    return prev.get("modified") != modified


def handle_dataset(ds, state):
    dataset_id = ds.get("identifier")
    title = ds.get("title", "")
    modified = ds.get("modified")  # typically YYYY-MM-DD or timestamp-like string
    csv_url = pick_csv_url(ds)

    if not dataset_id or not modified or not csv_url:
        return (dataset_id or "UNKNOWN", "SKIP", "missing required fields")

    if not should_download(dataset_id, modified, state):
        return (dataset_id, "SKIP", "not modified since last run")

    raw_path = os.path.join(RAW_DIR, f"{dataset_id}.csv")
    processed_path = os.path.join(PROCESSED_DIR, f"{dataset_id}_snake.csv")

    download_file(csv_url, raw_path)
    process_csv_to_snake_case(raw_path, processed_path)

    state["datasets"][dataset_id] = {
        "title": title,
        "modified": modified,
        "download_url": csv_url,
        "raw_file": os.path.relpath(raw_path, BASE_DIR),
        "processed_file": os.path.relpath(processed_path, BASE_DIR),
        "downloaded_utc": datetime.now(timezone.utc).isoformat(),
    }
    return (dataset_id, "DOWNLOADED", f"modified={modified}")


def main():
    ensure_dirs()
    state = load_state()

    print(f"Fetching dataset list from: {API_URL}")
    datasets = fetch_json(API_URL)

    hospital_datasets = [d for d in datasets if is_hospitals_theme(d)]
    print(f"Found {len(hospital_datasets)} datasets with theme containing 'Hospital'.")

    results = []
    # parallel download + process
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = [ex.submit(handle_dataset, ds, state) for ds in hospital_datasets]
        for fut in as_completed(futures):
            results.append(fut.result())

    downloaded = [r for r in results if r[1] == "DOWNLOADED"]
    skipped = [r for r in results if r[1] == "SKIP"]

    save_state(state)

    print("\nRun summary:")
    print(f"  Downloaded/processed: {len(downloaded)}")
    print(f"  Skipped:              {len(skipped)}")

    # show a few lines as a “sample output”
    print("\nSample results (first 10):")
    for dataset_id, status, msg in results[:10]:
        print(f"  {dataset_id}: {status} ({msg})")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Cancelled.")
        sys.exit(1)

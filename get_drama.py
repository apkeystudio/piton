import json
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import requests

BASE_URL = "https://vertical-drama-api-micro-dramas-hls-streams-subtitles.p.rapidapi.com/v1"
API_HOST = "vertical-drama-api-micro-dramas-hls-streams-subtitles.p.rapidapi.com"

BASE_DIR = Path(__file__).resolve().parent
RAPID_API_FILE = BASE_DIR / "rapid_api.json"
OUTPUT_DIR = BASE_DIR / "dramas_json"

REQUEST_TIMEOUT = 30
MAX_RETRIES = 3
STREAM_BATCH_SIZE = 5


def load_api_keys(path: Path) -> list[str]:
    """Load RapidAPI keys from rapid_api.json."""
    with path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    keys = [k.strip() for k in data.get("api_keys", []) if isinstance(k, str) and k.strip()]
    if not keys:
        raise ValueError(f"Tidak ada API key valid di {path}")
    return keys


def make_headers(api_key: str) -> dict[str, str]:
    return {
        "x-rapidapi-key": api_key,
        "x-rapidapi-host": API_HOST,
    }


def request_json(
    session: requests.Session,
    endpoint: str,
    api_key: str,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Perform a GET request with retry handling for rate limits and transient errors."""
    url = f"{BASE_URL}{endpoint}"
    headers = make_headers(api_key)

    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = session.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT)
            if resp.status_code == 429 or resp.status_code >= 500:
                wait = 2**attempt
                time.sleep(wait)
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            if attempt == MAX_RETRIES:
                raise RuntimeError(f"Gagal request {url} (params={params}): {exc}") from exc
            time.sleep(2**attempt)

    raise RuntimeError(f"Gagal request {url} setelah {MAX_RETRIES} percobaan")


def extract_items(payload: Any) -> list[dict[str, Any]]:
    """Extract list of items from common API response shapes."""
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("data", "dramas", "episodes", "streams", "items", "results"):
            val = payload.get(key)
            if isinstance(val, list):
                return val
            if isinstance(val, dict):
                for subkey in ("items", "list", "dramas", "episodes", "streams"):
                    subval = val.get(subkey)
                    if isinstance(subval, list):
                        return subval
    return []


def fetch_all_dramas(api_key: str, limit: int = 20) -> list[dict[str, Any]]:
    """Fetch all dramas across all pages."""
    all_dramas: list[dict[str, Any]] = []
    page = 1

    with requests.Session() as session:
        while True:
            print(f"[List Drama] Mengambil halaman {page}...")
            try:
                payload = request_json(
                    session,
                    "/dramas",
                    api_key,
                    params={"page": str(page), "limit": str(limit)},
                )
            except RuntimeError as exc:
                if page > 1 and "400" in str(exc):
                    print(f"[List Drama] Halaman {page} mengembalikan 400 (batas akhir halaman). Berhenti.")
                    break
                raise
            items = extract_items(payload)
            if not items:
                break

            all_dramas.extend(items)
            if len(items) < limit:
                break
            page += 1

    return all_dramas


def fetch_all_episodes(session: requests.Session, drama_id: str, api_key: str, limit: int = 50) -> list[dict[str, Any]]:
    """Fetch all episodes for a drama."""
    episodes: list[dict[str, Any]] = []
    page = 1

    while True:
        try:
            payload = request_json(
                session,
                f"/dramas/{drama_id}/episodes",
                api_key,
                params={"limit": str(limit), "page": str(page)},
            )
        except RuntimeError as exc:
            if page > 1 and "400" in str(exc):
                break
            raise
        items = extract_items(payload)
        if not items:
            break
        episodes.extend(items)
        if len(items) < limit:
            break
        page += 1

    return episodes


def fetch_all_streams(
    session: requests.Session,
    drama_id: str,
    total_episodes: int,
    api_key: str,
) -> list[dict[str, Any]]:
    """Fetch stream URLs in batches using from_episode and to_episode."""
    if total_episodes <= 0:
        return []

    streams: list[dict[str, Any]] = []
    for start in range(1, total_episodes + 1, STREAM_BATCH_SIZE):
        end = min(start + STREAM_BATCH_SIZE - 1, total_episodes)
        try:
            payload = request_json(
                session,
                f"/dramas/{drama_id}/streams",
                api_key,
                params={"from_episode": str(start), "to_episode": str(end)},
            )
            items = extract_items(payload)
            if items:
                streams.extend(items)
            elif isinstance(payload, dict):
                streams.append(payload)
        except RuntimeError as exc:
            if "400" not in str(exc):
                raise
            # Fallback: fetch 1 episode at a time if batch size is rejected
            for ep in range(start, end + 1):
                try:
                    payload = request_json(
                        session,
                        f"/dramas/{drama_id}/streams",
                        api_key,
                        params={"from_episode": str(ep), "to_episode": str(ep)},
                    )
                    items = extract_items(payload)
                    if items:
                        streams.extend(items)
                    elif isinstance(payload, dict):
                        streams.append(payload)
                except RuntimeError as ep_exc:
                    if "400" in str(ep_exc):
                        continue
                    raise

    return streams


def get_drama_id(drama: dict[str, Any]) -> str | None:
    """Resolve drama identifier from common field names."""
    for key in ("id", "dramawave_id", "drama_id", "key"):
        val = drama.get(key)
        if val is not None and str(val).strip():
            return str(val).strip()
    return None


def split_evenly(items: list[Any], n: int) -> list[list[Any]]:
    """Split a list into n nearly-equal chunks."""
    if n <= 0:
        return [items]
    k, m = divmod(len(items), n)
    return [items[i * k + min(i, m) : (i + 1) * k + min(i + 1, m)] for i in range(n)]


def process_chunk(worker_idx: int, api_key: str, dramas: list[dict[str, Any]], output_dir: Path) -> dict[str, int]:
    """Process a chunk of dramas using one dedicated API key."""
    stats = {"saved": 0, "skipped": 0, "failed": 0}
    if not dramas:
        return stats

    with requests.Session() as session:
        for idx, drama in enumerate(dramas, start=1):
            drama_id = get_drama_id(drama)
            if not drama_id:
                stats["failed"] += 1
                continue

            out_file = output_dir / f"{drama_id}.json"
            if out_file.exists():
                stats["skipped"] += 1
                continue

            try:
                detail = request_json(session, f"/dramas/{drama_id}", api_key)
                episodes = fetch_all_episodes(session, drama_id, api_key)

                total_episodes = len(episodes)
                if total_episodes == 0:
                    # Fallback if episode count is present in detail
                    total_episodes = int(
                        detail.get("episode_count")
                        or detail.get("total_episodes")
                        or drama.get("episode_count")
                        or 1
                    )

                streams = fetch_all_streams(session, drama_id, total_episodes, api_key)

                result = {
                    "drama_id": drama_id,
                    "summary": drama,
                    "detail": detail,
                    "episodes": episodes,
                    "streams": streams,
                }

                with out_file.open("w", encoding="utf-8") as f:
                    json.dump(result, f, ensure_ascii=False, indent=2)

                stats["saved"] += 1
                print(f"[Worker {worker_idx}] ({idx}/{len(dramas)}) Tersimpan: {out_file.name}")
            except Exception as exc:
                stats["failed"] += 1
                print(f"[Worker {worker_idx}] Gagal memproses {drama_id}: {exc}")

    return stats


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    api_keys = load_api_keys(RAPID_API_FILE)
    all_dramas_file = OUTPUT_DIR / "_all_dramas.json"
    if all_dramas_file.exists():
        with all_dramas_file.open("r", encoding="utf-8") as f:
            all_dramas = json.load(f)
        print(f"Menggunakan daftar drama dari cache {all_dramas_file.name} ({len(all_dramas)} drama). Hemat credit!")
    else:
        print(f"Ditemukan {len(api_keys)} API key. Mengambil daftar semua drama...")
        all_dramas = fetch_all_dramas(api_keys[0])
        print(f"Total drama ditemukan: {len(all_dramas)}")

        if not all_dramas:
            print("Tidak ada drama untuk diproses.")
            return

        # Simpan daftar lengkap semua drama
        with all_dramas_file.open("w", encoding="utf-8") as f:
            json.dump(all_dramas, f, ensure_ascii=False, indent=2)
        print(f"Daftar semua drama disimpan ke {all_dramas_file.name}")

    chunks = split_evenly(all_dramas, len(api_keys))
    total_stats = {"saved": 0, "skipped": 0, "failed": 0}

    with ThreadPoolExecutor(max_workers=len(api_keys)) as executor:
        futures = [
            executor.submit(process_chunk, i + 1, api_keys[i], chunks[i], OUTPUT_DIR)
            for i in range(len(api_keys))
            if chunks[i]
        ]
        for future in as_completed(futures):
            res = future.result()
            for key in total_stats:
                total_stats[key] += res[key]

    print(
        f"Selesai! Tersimpan: {total_stats['saved']}, "
        f"Dilewati (sudah ada): {total_stats['skipped']}, "
        f"Gagal: {total_stats['failed']}. "
        f"Folder output: {OUTPUT_DIR}"
    )


if __name__ == "__main__":
    main()

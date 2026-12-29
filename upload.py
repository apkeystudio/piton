import json
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import cloudinary
import cloudinary.uploader

BASE_DIR = Path(__file__).resolve().parent
CLOUDINARY_CONFIG_FILE = BASE_DIR / "cloudinary_api.json"
INPUT_DIR = BASE_DIR / "dramas_json"
OUTPUT_DIR = BASE_DIR / "dramas_cloudinary"

MAX_WORKERS = 2


def init_cloudinary(config_path: Path) -> None:
    """Load Cloudinary credentials from cloudinary_api.json and configure SDK."""
    with config_path.open("r", encoding="utf-8") as f:
        data = json.load(f)
    cfg = data.get("cloudinary", data)
    cloudinary.config(
        cloud_name=cfg["cloud_name"],
        api_key=cfg["api_key"],
        api_secret=cfg["api_secret"],
        secure=cfg.get("secure", True),
    )


def upload_episode_to_cloudinary(drama_id: str, episode_item: dict[str, Any]) -> dict[str, Any]:
    """Upload one episode's m3u8 URL directly to Cloudinary as mp4 and return updated item."""
    stream = episode_item.get("stream")
    if not isinstance(stream, dict):
        return episode_item

    m3u8_url = stream.get("url")
    if not m3u8_url or not isinstance(m3u8_url, str):
        return episode_item

    ep_num = episode_item.get("episode_number", "unknown")
    public_id = f"drama_wave/{drama_id}/ep_{ep_num}"

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_mp4 = Path(tmpdir) / f"ep_{ep_num}.mp4"
        cmd = [
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-user_agent",
            "Mozilla/5.0",
            "-reconnect",
            "1",
            "-reconnect_streamed",
            "1",
            "-reconnect_delay_max",
            "5",
            "-i",
            m3u8_url,
            "-c",
            "copy",
            "-bsf:a",
            "aac_adtstoasc",
            str(tmp_mp4),
        ]
        subprocess.run(cmd, check=True)

        result = cloudinary.uploader.upload(
            str(tmp_mp4),
            resource_type="video",
            public_id=public_id,
            overwrite=False,
            unique_filename=False,
        )

    mp4_url = result.get("secure_url") or result.get("url")
    if mp4_url:
        episode_item["stream"] = {
            "format": "mp4",
            "url": mp4_url,
        }

    return episode_item


def process_drama_file(json_file: Path, output_dir: Path) -> str:
    """Process a single drama JSON file and save the Cloudinary mp4 version."""
    out_file = output_dir / json_file.name
    if out_file.exists():
        return f"Dilewati (sudah ada): {json_file.name}"

    with json_file.open("r", encoding="utf-8") as f:
        data = json.load(f)

    drama_id = str(data.get("drama_id") or json_file.stem)
    streams = data.get("streams", [])

    if not streams:
        with out_file.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        return f"Tersimpan (tanpa stream): {json_file.name}"

    updated_streams: list[dict[str, Any]] = [None] * len(streams)  # type: ignore[list-item]

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_idx = {
            executor.submit(upload_episode_to_cloudinary, drama_id, item): idx
            for idx, item in enumerate(streams)
        }
        for future in as_completed(future_to_idx):
            idx = future_to_idx[future]
            ep_item = streams[idx]
            ep_num = ep_item.get("episode_number", idx + 1)
            try:
                updated_streams[idx] = future.result()
                print(f"[{drama_id}] Episode {ep_num} -> MP4 selesai")
            except Exception as exc:
                print(f"[{drama_id}] Episode {ep_num} gagal upload: {exc}")
                updated_streams[idx] = ep_item

    data["streams"] = updated_streams
    with out_file.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)

    return f"Tersimpan: {json_file.name} ({len(updated_streams)} episode)"


def main() -> None:
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    init_cloudinary(CLOUDINARY_CONFIG_FILE)

    json_files = sorted(
        p for p in INPUT_DIR.glob("*.json") if p.name != "_all_dramas.json"
    )
    if not json_files:
        print(f"Tidak ada file drama di {INPUT_DIR}")
        return

    print(f"Ditemukan {len(json_files)} file drama. Memulai upload ke Cloudinary...")
    for json_file in json_files:
        status = process_drama_file(json_file, OUTPUT_DIR)
        print(status)

    print(f"Selesai! Semua hasil disimpan di {OUTPUT_DIR}")


if __name__ == "__main__":
    main()

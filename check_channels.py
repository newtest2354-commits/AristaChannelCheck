import os
import re
import json
import asyncio
import aiohttp
from datetime import datetime, timezone, timedelta
from bs4 import BeautifulSoup

CHANNELS_RAW = os.environ.get("CHANNELS_JSON", "").strip()
CUTOFF_DATE = os.environ.get("CUTOFF_DATE", "2026-11-15").strip()
CONCURRENCY = int(os.environ.get("CONCURRENCY", "50"))

OUTPUT_DIR = "active_channels"
OUTPUT_FILE = os.path.join(OUTPUT_DIR, "active.json")

REQUEST_TIMEOUT = 15
REQUEST_RETRIES = 2

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/124.0 Safari/537.36"
)


def normalize_channel(channel):
    channel = str(channel).strip()
    if not channel:
        return ""
    channel = re.sub(r"^@", "", channel)
    channel = re.sub(r"^https?://t\.me/(s/)?", "", channel)
    return channel.strip("/")


def load_channels():
    if not CHANNELS_RAW:
        return []

    try:
        data = json.loads(CHANNELS_RAW)
    except json.JSONDecodeError:
        return []

    if isinstance(data, list):
        items = data
    elif isinstance(data, dict):
        items = data.get("channels", [])
    else:
        return []

    result = []
    seen = set()
    for item in items:
        norm = normalize_channel(item)
        if norm and norm not in seen:
            seen.add(norm)
            result.append(norm)
    return result


def parse_cutoff():
    try:
        return datetime.strptime(CUTOFF_DATE, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError:
        return datetime.now(timezone.utc) - timedelta(days=30)


def extract_last_post_time(html):
    try:
        soup = BeautifulSoup(html, "html.parser")
        time_tags = soup.find_all("time")
        latest = None
        for tag in time_tags:
            dt_str = tag.get("datetime")
            if not dt_str:
                continue
            try:
                normalized = dt_str.strip()
                if normalized.endswith("Z"):
                    normalized = normalized[:-1] + "+00:00"
                post_time = datetime.fromisoformat(normalized)
                if post_time.tzinfo is None:
                    post_time = post_time.replace(tzinfo=timezone.utc)
                else:
                    post_time = post_time.astimezone(timezone.utc)
                if latest is None or post_time > latest:
                    latest = post_time
            except (ValueError, TypeError):
                continue
        return latest
    except Exception:
        return None


async def fetch_channel(session, channel, semaphore):
    url = f"https://t.me/s/{channel}"
    headers = {"User-Agent": UA}

    async with semaphore:
        for attempt in range(REQUEST_RETRIES + 1):
            try:
                timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)
                async with session.get(url, headers=headers, timeout=timeout) as resp:
                    if resp.status == 200:
                        return await resp.text(), 200
                    if resp.status in (429, 500, 502, 503, 504):
                        if attempt < REQUEST_RETRIES:
                            await asyncio.sleep(2 * (attempt + 1))
                            continue
                    return None, resp.status
            except (aiohttp.ClientError, asyncio.TimeoutError):
                if attempt < REQUEST_RETRIES:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                return None, "timeout"
        return None, "error"


async def check_channel(session, channel, semaphore, cutoff):
    html, status = await fetch_channel(session, channel, semaphore)

    if html is None:
        return {"channel": channel, "status": "dead_http", "last_post": None}

    last_post = extract_last_post_time(html)

    if last_post is None:
        return {"channel": channel, "status": "no_posts", "last_post": None}

    if last_post < cutoff:
        return {
            "channel": channel,
            "status": "dead_old",
            "last_post": last_post.isoformat(),
        }

    return {
        "channel": channel,
        "status": "active",
        "last_post": last_post.isoformat(),
    }


async def main():
    channels = load_channels()

    if not channels:
        print("No channels found in CHANNELS_JSON secret.")
        return

    cutoff = parse_cutoff()
    print(f"Loaded {len(channels)} channels.")
    print(f"Cutoff date: {cutoff.isoformat()}")
    print(f"Concurrency: {CONCURRENCY}")
    print()

    semaphore = asyncio.Semaphore(CONCURRENCY)
    connector = aiohttp.TCPConnector(limit=CONCURRENCY, limit_per_host=20)

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [check_channel(session, ch, semaphore, cutoff) for ch in channels]
        results = await asyncio.gather(*tasks)

    active = []
    dead_old = 0
    no_posts = 0
    dead_http = 0

    for result in results:
        status = result["status"]
        channel = result["channel"]

        if status == "active":
            active.append(f"https://t.me/s/{channel}")
        elif status == "dead_old":
            dead_old += 1
        elif status == "no_posts":
            no_posts += 1
        elif status == "dead_http":
            dead_http += 1

        print(f"[{status.upper():<12}] {channel} | last_post={result['last_post']}")

    os.makedirs(OUTPUT_DIR, exist_ok=True)

    with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
        json.dump(active, f, ensure_ascii=False, indent=4)
        f.write("\n")

    print()
    print("=" * 40)
    print(f"Total: {len(channels)}")
    print(f"Active: {len(active)}")
    print(f"Dead (old): {dead_old}")
    print(f"No posts: {no_posts}")
    print(f"Dead (HTTP): {dead_http}")
    print()
    print(f"Output: {OUTPUT_FILE}")


if __name__ == "__main__":
    asyncio.run(main())

"""Auto-ping keep-alive script to prevent Render free-tier sleep (15 min idle timeout).

Usage:
    python keep_alive.py --url https://cinova-backend.onrender.com/health --interval 540
Or via env vars:
    RENDER_BACKEND_URL=https://cinova-backend.onrender.com PING_INTERVAL_SECONDS=540 python keep_alive.py
"""

import argparse
import logging
import os
import sys
import time
import urllib.error
import urllib.request

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("cinova.keep_alive")


def normalize_health_url(raw_url: str) -> str:
    url = raw_url.strip().rstrip("/")
    if not url.endswith("/health"):
        url = f"{url}/health"
    return url


def ping_once(url: str, timeout: int = 30) -> bool:
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "CINOVA-KeepAlive/1.0"},
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            body = resp.read().decode("utf-8", errors="ignore")[:120]
            logger.info("Ping OK (%s): %s -> %s", status, url, body)
            return 200 <= status < 400
    except urllib.error.HTTPError as e:
        logger.warning("Ping HTTP error %s for %s", e.code, url)
        return False
    except Exception as e:
        logger.warning("Ping failed for %s: %s", url, e)
        return False


def main() -> int:
    parser = argparse.ArgumentParser(description="Keep Render backend awake via periodic HTTP pings.")
    parser.add_argument(
        "--url",
        default=os.getenv("RENDER_BACKEND_URL", "https://cinova-backend.onrender.com"),
        help="Base URL or /health URL of the deployed Render service",
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=int(os.getenv("PING_INTERVAL_SECONDS", "540")),
        help="Ping interval in seconds (default: 540s = 9 minutes)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Send a single ping and exit (0 on success, 1 on failure)",
    )
    args = parser.parse_args()

    target = normalize_health_url(args.url)
    interval = max(60, args.interval)

    if args.once:
        for attempt in range(1, 4):
            if ping_once(target):
                return 0
            if attempt < 3:
                time.sleep(5 * attempt)
        return 1

    logger.info("Starting CINOVA Render keep-alive pinger -> %s every %ds", target, interval)
    while True:
        ping_once(target)
        time.sleep(interval)


if __name__ == "__main__":
    sys.exit(main())

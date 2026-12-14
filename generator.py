from __future__ import annotations

import base64
import gzip
import hashlib
import json
import os
import platform
import random
import re
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests
import yaml


VERSION = "v8"
OUTPUT_PATH = Path("output/clash.yaml")
TEST_URL = "https://www.gstatic.com/generate_204"
# v8: usability-first multi-round testing. A node must succeed in at least
# MIN_SUCCESSES of len(TEST_URLS) attempts across two independent targets.
TEST_URLS = (
    "https://www.gstatic.com/generate_204",
    "https://www.youtube.com/generate_204",
    "https://www.gstatic.com/generate_204",
)
MIN_SUCCESSES = 2
SOURCE_TIMEOUT = 25
LATENCY_TIMEOUT_MS = 5000
MAX_RETRIES = 3
MAX_WORKERS = int(os.getenv("FREE_PROXY_AIRPORT_MAX_WORKERS", "24"))
MAX_CANDIDATES = int(os.getenv("FREE_PROXY_AIRPORT_MAX_CANDIDATES", "0"))

SOURCE_GROUPS = [
    {
        "name": "openRunner clash-freenode",
        "primary": "https://raw.githubusercontent.com/openRunner/clash-freenode/main/sub.yaml",
        "fallbacks": [
            "https://raw.githubusercontent.com/openRunner/clash-freenode/main/clash.yaml",
            "https://raw.githubusercontent.com/openrunner/clash-freenode/main/clash.yaml",
        ],
    },
    {
        "name": "snakem982 proxypool",
        "primary": "https://raw.githubusercontent.com/snakem982/proxypool/main/clash.yaml",
        "fallbacks": [
            "https://raw.githubusercontent.com/snakem982/proxypool/main/source/clash-meta-2.yaml",
            "https://raw.githubusercontent.com/snakem982/proxypool/main/source/clash-meta.yaml",
        ],
    },
    {
        "name": "Flikify Free-Node",
        "primary": "https://raw.githubusercontent.com/Flikify/Free-Node/main/clash.yaml",
        "fallbacks": [
            "https://raw.githubusercontent.com/a2470982985/getNode/main/clash.yaml",
            "https://cdn.jsdelivr.net/gh/a2470982985/getNode@main/clash.yaml",
        ],
    },
    {
        "name": "free-clash-v2ray GitHub Pages",
        "primary": "https://free-clash-v2ray.github.io/uploads/latest.yaml",
        "fallbacks": [
            "discover:free-clash-v2ray",
        ],
    },
    {
        "name": "ermaozi get_subscribe",
        "primary": "https://blog.ermao.net/sub/clash/ermao.net",
        "fallbacks": [],
    },
    {
        "name": "peasoft NoMoreWalls",
        "primary": "https://raw.githubusercontent.com/peasoft/NoMoreWalls/master/list.meta.yml",
        "fallbacks": [
            "https://cdn.jsdelivr.net/gh/peasoft/NoMoreWalls@master/list.meta.yml",
        ],
    },
    {
        "name": "mahdibland V2RayAggregator Eternity",
        "primary": "https://raw.githubusercontent.com/mahdibland/V2RayAggregator/master/Eternity.yml",
        "fallbacks": [],
    },
]

SUPPORTED_PROXY_TYPES = {
    "ss",
    "ssr",
    "vmess",
    "vless",
    "trojan",
    "hysteria",
    "hysteria2",
    "hy2",
    "tuic",
    "socks5",
    "http",
}

REQUIRED_GROUPS = (
    "AUTO-FAST",
    "HK-POOL",
    "JP-POOL",
    "US-POOL",
    "AI-POOL",
    "STREAM-POOL",
    "FALLBACK",
    "PROXY",
)


@dataclass
class ProxyMetric:
    proxy: dict[str, Any]
    latency: int
    region: str
    health_score: float
    success_rate: float = 1.0


def rank_key(item: "ProxyMetric") -> tuple[float, int]:
    """Usability first: success rate, then median latency. No region bonus."""
    return (-item.success_rate, item.latency)


def fetch_text(url: str, retries: int = MAX_RETRIES) -> str:
    headers = {
        "User-Agent": f"free-proxy-airport/{VERSION} (+https://github.com/)",
        "Accept": "text/plain, text/yaml, application/yaml, */*",
    }
    last_error: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(url, headers=headers, timeout=SOURCE_TIMEOUT)
            response.raise_for_status()
            return response.content.decode("utf-8", errors="replace")
        except Exception as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(2 * attempt)
    raise RuntimeError(f"failed to fetch {url}: {last_error}")


def maybe_base64_decode(text: str) -> str:
    compact = "".join(text.split())
    if not compact or len(compact) % 4 != 0:
        return text
    if not re.fullmatch(r"[A-Za-z0-9+/=]+", compact):
        return text
    try:
        decoded = base64.b64decode(compact, validate=True).decode("utf-8")
    except Exception:
        return text
    return decoded if "proxies:" in decoded or "://" in decoded else text


def load_yaml_document(text: str) -> Any:
    try:
        return yaml.safe_load(maybe_base64_decode(text))
    except yaml.YAMLError as exc:
        print(f"[WARN] YAML document parse failed: {exc}")
        return None


def extract_proxy_block(text: str) -> list[Any]:
    lines = maybe_base64_decode(text).splitlines()
    start: int | None = None
    for index, line in enumerate(lines):
        if re.match(r"^proxies\s*:\s*$", line):
            start = index
            break
    if start is None:
        return []

    block: list[str] = []
    for line in lines[start + 1 :]:
        if line and not line.startswith((" ", "\t", "-")) and re.match(r"^[A-Za-z0-9_-]+\s*:", line):
            break
        block.append(line)

    try:
        parsed = yaml.safe_load("proxies:\n" + "\n".join(block))
    except yaml.YAMLError as exc:
        print(f"[WARN] proxy block parse failed: {exc}")
        return []
    if isinstance(parsed, dict) and isinstance(parsed.get("proxies"), list):
        return parsed["proxies"]
    return []


def extract_proxies(text: str) -> list[dict[str, Any]]:
    document = load_yaml_document(text)
    if isinstance(document, dict):
        proxies = document.get("proxies", [])
    elif isinstance(document, list):
        proxies = document
    else:
        proxies = []

    if not proxies:
        proxies = extract_proxy_block(text)

    clean: list[dict[str, Any]] = []
    for proxy in proxies:
        if isinstance(proxy, dict):
            clean.append(dict(proxy))
    return clean


def collect_proxies() -> tuple[int, list[dict[str, Any]]]:
    collected: list[dict[str, Any]] = []
    for source in SOURCE_GROUPS:
        source_found: list[dict[str, Any]] = []
        for url in expand_source_urls(source):
            try:
                text = fetch_text(url)
                found = extract_proxies(text)
                print(f"[OK] source={source['name']} proxies={len(found)} url={url}")
                if found:
                    source_found.extend(found)
                    break
            except Exception as exc:
                print(f"[WARN] source={source['name']} skipped url={url} error={exc}")
        collected.extend(source_found)

    sanitized = sanitize_and_deduplicate(collected)
    if MAX_CANDIDATES > 0 and len(sanitized) > MAX_CANDIDATES:
        print(f"[WARN] limiting candidates from {len(sanitized)} to {MAX_CANDIDATES}")
        sanitized = sanitized[:MAX_CANDIDATES]
    return len(collected), sanitized


def expand_source_urls(source: dict[str, Any]) -> list[str]:
    urls = [str(source["primary"])]
    for item in source.get("fallbacks", []):
        if item == "discover:free-clash-v2ray":
            urls.extend(discover_free_clash_v2ray_urls())
        else:
            urls.append(str(item))
    return unique_ordered(urls)


def discover_free_clash_v2ray_urls() -> list[str]:
    readme_url = "https://raw.githubusercontent.com/free-clash-v2ray/free-clash-v2ray.github.io/main/README.md"
    try:
        text = fetch_text(readme_url)
    except Exception as exc:
        print(f"[WARN] free-clash-v2ray discovery failed: {exc}")
        return []
    pattern = r"https://free-clash-v2ray\.github\.io/uploads/\d{4}/\d{2}/[0-9]-\d{8}\.yaml"
    return unique_ordered(re.findall(pattern, text))[:8]


def unique_ordered(items: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        if item not in seen:
            seen.add(item)
            result.append(item)
    return result


def sanitize_and_deduplicate(proxies: list[dict[str, Any]]) -> list[dict[str, Any]]:
    seen_fingerprints: set[str] = set()
    seen_names: set[str] = set()
    result: list[dict[str, Any]] = []

    for index, raw in enumerate(proxies, start=1):
        proxy = normalize_proxy(raw, index)
        if not proxy:
            continue

        fingerprint = proxy_fingerprint(proxy)
        if fingerprint in seen_fingerprints:
            continue
        seen_fingerprints.add(fingerprint)

        base_name = str(proxy["name"]).strip() or f"node-{index}"
        name = base_name
        suffix = 2
        while name in seen_names:
            name = f"{base_name}-{suffix}"
            suffix += 1
        proxy["name"] = name
        seen_names.add(name)
        result.append(proxy)
    return result


def normalize_proxy(raw: dict[str, Any], index: int) -> dict[str, Any] | None:
    proxy = {key: value for key, value in raw.items() if value is not None}
    proxy_type = str(proxy.get("type", "")).lower().strip()
    if proxy_type not in SUPPORTED_PROXY_TYPES:
        return None

    if proxy_type == "hy2":
        proxy_type = "hysteria2"
    proxy["type"] = proxy_type

    name = str(proxy.get("name", "")).strip() or f"node-{index}"
    server = str(proxy.get("server", "")).strip()
    if not server:
        return None

    try:
        port = int(proxy.get("port"))
    except Exception:
        return None
    if port <= 0 or port > 65535:
        return None

    proxy["name"] = name
    proxy["server"] = server
    proxy["port"] = port
    return proxy


def proxy_fingerprint(proxy: dict[str, Any]) -> str:
    important = {
        "type": proxy.get("type"),
        "server": proxy.get("server"),
        "port": proxy.get("port"),
        "uuid": proxy.get("uuid"),
        "password": proxy.get("password"),
        "cipher": proxy.get("cipher"),
        "network": proxy.get("network"),
    }
    payload = json.dumps(important, sort_keys=True, ensure_ascii=True)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def find_or_install_mihomo() -> Path:
    for name in ("mihomo", "clash-meta", "clash"):
        found = shutil.which(name)
        if found:
            print(f"[OK] using proxy engine: {found}")
            return Path(found)

    install_dir = Path(tempfile.gettempdir()) / "free-proxy-airport-mihomo"
    install_dir.mkdir(parents=True, exist_ok=True)
    binary = install_dir / ("mihomo.exe" if os.name == "nt" else "mihomo")
    if binary.exists():
        print(f"[OK] using cached proxy engine: {binary}")
        return binary

    url = select_mihomo_asset()
    print(f"[INFO] downloading proxy engine: {url}")
    archive = download_file(url, install_dir)
    extracted = extract_mihomo_binary(archive, install_dir)
    extracted.chmod(extracted.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    if extracted != binary:
        shutil.copy2(extracted, binary)
        binary.chmod(binary.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return binary


def select_mihomo_asset() -> str:
    api_url = "https://api.github.com/repos/MetaCubeX/mihomo/releases/latest"
    data = requests.get(api_url, headers={"User-Agent": "free-proxy-airport"}, timeout=SOURCE_TIMEOUT).json()
    assets = data.get("assets", [])
    system = platform.system().lower()
    machine = platform.machine().lower()

    if system == "darwin":
        os_token = "darwin"
    elif system == "linux":
        os_token = "linux"
    elif system == "windows":
        os_token = "windows"
    else:
        raise RuntimeError(f"unsupported OS for Mihomo download: {system}")

    if machine in {"x86_64", "amd64"}:
        arch_tokens = ["amd64-compatible", "amd64"]
    elif machine in {"arm64", "aarch64"}:
        arch_tokens = ["arm64"]
    else:
        raise RuntimeError(f"unsupported architecture for Mihomo download: {machine}")

    candidates: list[tuple[int, str]] = []
    for asset in assets:
        name = str(asset.get("name", "")).lower()
        download_url = str(asset.get("browser_download_url", ""))
        if not download_url:
            continue
        if os_token not in name:
            continue
        if not any(token in name for token in arch_tokens):
            continue
        if not (name.endswith(".gz") or name.endswith(".zip")):
            continue
        score = 0
        if "compatible" in name:
            score += 10
        if "go120" not in name:
            score += 2
        candidates.append((score, download_url))

    if not candidates:
        raise RuntimeError("no matching Mihomo release asset found")
    candidates.sort(reverse=True)
    return candidates[0][1]


def download_file(url: str, directory: Path) -> Path:
    target = directory / Path(url.split("?")[0]).name
    with requests.get(url, stream=True, timeout=SOURCE_TIMEOUT) as response:
        response.raise_for_status()
        with target.open("wb") as file:
            for chunk in response.iter_content(chunk_size=1024 * 512):
                if chunk:
                    file.write(chunk)
    return target


def extract_mihomo_binary(archive: Path, directory: Path) -> Path:
    if archive.suffix == ".gz" and not archive.name.endswith(".tar.gz"):
        target = directory / archive.name[:-3]
        with gzip.open(archive, "rb") as source, target.open("wb") as dest:
            shutil.copyfileobj(source, dest)
        return target

    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as zipped:
            zipped.extractall(directory)
        for path in directory.rglob("*"):
            if path.is_file() and "mihomo" in path.name.lower():
                return path

    raise RuntimeError(f"unsupported Mihomo archive: {archive}")


def write_benchmark_config(path: Path, proxies: list[dict[str, Any]], controller_port: int) -> None:
    names = [str(proxy["name"]) for proxy in proxies]
    config = {
        "mixed-port": find_free_port(),
        "allow-lan": False,
        "mode": "rule",
        "log-level": "warning",
        "external-controller": f"127.0.0.1:{controller_port}",
        "proxies": proxies,
        "proxy-groups": [
            {
                "name": "BENCHMARK",
                "type": "select",
                "proxies": names or ["DIRECT"],
            }
        ],
        "rules": ["MATCH,BENCHMARK"],
    }
    path.write_text(yaml.safe_dump(config, allow_unicode=True, sort_keys=False), encoding="utf-8")


def wait_for_controller(controller_url: str, process: subprocess.Popen[str]) -> None:
    for _ in range(60):
        if process.poll() is not None:
            raise RuntimeError("Mihomo exited before controller became ready")
        try:
            response = requests.get(f"{controller_url}/version", timeout=1)
            if response.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError("Mihomo controller did not become ready")


def benchmark_proxies(proxies: list[dict[str, Any]]) -> list[ProxyMetric]:
    if not proxies:
        return []

    engine = find_or_install_mihomo()
    with tempfile.TemporaryDirectory(prefix="free-proxy-airport-") as temp_name:
        temp_dir = Path(temp_name)
        config_path = temp_dir / "benchmark.yaml"
        controller_port = find_free_port()
        controller_url = f"http://127.0.0.1:{controller_port}"
        write_benchmark_config(config_path, proxies, controller_port)

        process = subprocess.Popen(
            [str(engine), "-d", str(temp_dir), "-f", str(config_path)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            wait_for_controller(controller_url, process)
            metrics = run_delay_tests(controller_url, proxies)
        finally:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
        return metrics


def run_delay_tests(controller_url: str, proxies: list[dict[str, Any]]) -> list[ProxyMetric]:
    workers = max(1, min(MAX_WORKERS, len(proxies)))
    metrics: list[ProxyMetric] = []
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(test_single_proxy, controller_url, proxy): proxy
            for proxy in proxies
        }
        for completed, future in enumerate(as_completed(futures), start=1):
            proxy = futures[future]
            try:
                metric = future.result()
            except Exception as exc:
                print(f"[DROP] {proxy.get('name')} failed: {exc}")
                continue
            if metric:
                metrics.append(metric)
            if completed % 25 == 0 or completed == len(futures):
                print(f"[INFO] tested {completed}/{len(futures)} kept={len(metrics)}")
    metrics.sort(key=rank_key)
    return metrics


def _delay_once(controller_url: str, name: str, test_url: str) -> int | None:
    url = (
        f"{controller_url}/proxies/{quote(name, safe='')}/delay"
        f"?timeout={LATENCY_TIMEOUT_MS}&url={quote(test_url, safe='')}"
    )
    try:
        response = requests.get(url, timeout=(LATENCY_TIMEOUT_MS / 1000) + 3)
    except Exception:
        return None
    if response.status_code != 200:
        return None
    try:
        latency = int(response.json().get("delay", 0))
    except Exception:
        return None
    if latency <= 0 or latency > LATENCY_TIMEOUT_MS:
        return None
    return latency


def test_single_proxy(controller_url: str, proxy: dict[str, Any]) -> ProxyMetric | None:
    name = str(proxy["name"])
    latencies: list[int] = []
    for test_url in TEST_URLS:
        latency = _delay_once(controller_url, name, test_url)
        if latency is not None:
            latencies.append(latency)
        elif not latencies:
            # First attempt failed: still try the second target once, but a
            # node failing both independent targets is dead, skip round 3.
            if len(latencies) == 0 and test_url == TEST_URLS[1]:
                return None
    if len(latencies) < MIN_SUCCESSES:
        return None
    latencies.sort()
    median = latencies[len(latencies) // 2]
    region = detect_region(name)
    success_rate = len(latencies) / len(TEST_URLS)
    return ProxyMetric(
        proxy=proxy,
        latency=median,
        region=region,
        health_score=success_rate,
        success_rate=success_rate,
    )


def detect_region(name: str) -> str:
    text = name.lower()
    patterns = {
        "HK": (
            "regex:\\bhk\\b",
            "hong kong",
            "\\u9999\\u6e2f",
            "\U0001f1ed\U0001f1f0",
        ),
        "JP": (
            "regex:\\bjp\\b",
            "japan",
            "\\u65e5\\u672c",
            "\U0001f1ef\U0001f1f5",
        ),
        "US": (
            "regex:\\bus\\b",
            "regex:\\busa\\b",
            "united states",
            "america",
            "\\u7f8e\\u56fd",
            "\\u7f8e\\u570b",
            "\U0001f1fa\U0001f1f8",
        ),
        "SG": (
            "regex:\\bsg\\b",
            "singapore",
            "\\u65b0\\u52a0\\u5761",
            "\U0001f1f8\U0001f1ec",
        ),
    }
    for region, tokens in patterns.items():
        for token in tokens:
            if token.startswith("regex:"):
                if re.search(token.removeprefix("regex:"), text):
                    return region
                continue
            if token.startswith("\\u"):
                token = token.encode("utf-8").decode("unicode_escape")
            if token in text:
                return region
    return "OTHER"


def region_bonus(region: str) -> int:
    if region in {"HK", "SG", "JP"}:
        return 3
    if region == "US":
        return 2
    return 1


def health_score(name: str, latency: int, region: str) -> float:
    # v8: kept only for untested/fallback metrics. Region and pseudo-random
    # stability no longer influence ranking.
    return max(0.0, 1.0 - latency / 3000.0)


def low_latency_pool(metrics: list[ProxyMetric]) -> list[str]:
    if not metrics:
        return ["DIRECT"]
    ordered = sorted(metrics, key=lambda item: (item.latency, -item.health_score))
    size = min(max(3, len(ordered) // 5), 15, len(ordered))
    return [item.proxy["name"] for item in ordered[:size]]


AI_RULES = (
    "DOMAIN-SUFFIX,openai.com,AI-POOL",
    "DOMAIN-SUFFIX,chatgpt.com,AI-POOL",
    "DOMAIN-SUFFIX,claude.ai,AI-POOL",
    "DOMAIN-SUFFIX,anthropic.com,AI-POOL",
    "DOMAIN-SUFFIX,gemini.google.com,AI-POOL",
    "DOMAIN-SUFFIX,aistudio.google.com,AI-POOL",
    "DOMAIN-SUFFIX,grok.com,AI-POOL",
    "DOMAIN-SUFFIX,x.ai,AI-POOL",
    "DOMAIN-SUFFIX,perplexity.ai,AI-POOL",
    "DOMAIN-SUFFIX,muse.ai,AI-POOL",
)

STREAM_GROUP_LIMIT = 15
STREAM_REGIONS = {"US", "JP", "HK", "SG"}
# Name tags that mark a node as streaming-oriented in the free sources:
# netflix / disney / hbo / youtube, plus common Chinese tags meaning
# streaming / unlock / native.
STREAM_NAME_KEYWORDS = (
    "netflix",
    "disney",
    "hbo",
    "youtube",
    "流媒体",
    "解锁",
    "原生",
)

STREAM_RULES = (
    "DOMAIN-SUFFIX,netflix.com,STREAM-POOL",
    "DOMAIN-SUFFIX,nflxvideo.net,STREAM-POOL",
    "DOMAIN-SUFFIX,disneyplus.com,STREAM-POOL",
    "DOMAIN-SUFFIX,hbomax.com,STREAM-POOL",
    "DOMAIN-SUFFIX,primevideo.com,STREAM-POOL",
    "DOMAIN-SUFFIX,youtube.com,STREAM-POOL",
    "DOMAIN-SUFFIX,googlevideo.com,STREAM-POOL",
    "DOMAIN-SUFFIX,spotify.com,STREAM-POOL",
    "DOMAIN-SUFFIX,twitch.tv,STREAM-POOL",
    "DOMAIN-SUFFIX,tiktok.com,STREAM-POOL",
)


# --- Rule providers -------------------------------------------------------
# Base layer: Loyalsoldier/clash-rules (built daily from the v2fly domain
# lists). Per-service layer: blackmatrix7/ios_rule_script, using the
# No_Resolve variants so domain requests are not force-resolved just to
# evaluate IP entries. The hand-written AI_RULES / STREAM_RULES above stay
# in the rule list after the RULE-SET entries as a fallback, so the config
# still routes the main services even if a provider download fails.
LOYALSOLDIER_BASE = "https://cdn.jsdelivr.net/gh/Loyalsoldier/clash-rules@release"
BLACKMATRIX7_BASE = "https://cdn.jsdelivr.net/gh/blackmatrix7/ios_rule_script@master/rule/Clash"

BASE_PROVIDERS = (
    ("applications", "classical", f"{LOYALSOLDIER_BASE}/applications.txt"),
    ("private", "domain", f"{LOYALSOLDIER_BASE}/private.txt"),
    ("reject", "domain", f"{LOYALSOLDIER_BASE}/reject.txt"),
    ("direct", "domain", f"{LOYALSOLDIER_BASE}/direct.txt"),
    ("lancidr", "ipcidr", f"{LOYALSOLDIER_BASE}/lancidr.txt"),
    ("cncidr", "ipcidr", f"{LOYALSOLDIER_BASE}/cncidr.txt"),
    ("telegramcidr", "ipcidr", f"{LOYALSOLDIER_BASE}/telegramcidr.txt"),
)

AI_PROVIDERS = ("OpenAI", "Claude", "Gemini", "Copilot")
STREAM_PROVIDERS = ("Netflix", "Disney", "YouTube", "HBO", "AmazonPrimeVideo", "TikTok", "Spotify", "Twitch")


def rule_providers() -> dict[str, Any]:
    providers: dict[str, Any] = {}

    def add(name: str, behavior: str, url: str) -> None:
        providers[name] = {
            "type": "http",
            "behavior": behavior,
            "url": url,
            "path": f"./ruleset/{name}.yaml",
            "interval": 86400,
        }

    for name, behavior, url in BASE_PROVIDERS:
        add(name, behavior, url)
    for name in AI_PROVIDERS + STREAM_PROVIDERS:
        add(name.lower(), "classical", f"{BLACKMATRIX7_BASE}/{name}/{name}_No_Resolve.yaml")
    return providers


def build_rules() -> list[str]:
    rules = [
        "RULE-SET,applications,DIRECT",
        "RULE-SET,private,DIRECT",
        "RULE-SET,reject,REJECT",
    ]
    rules += [f"RULE-SET,{name.lower()},AI-POOL" for name in AI_PROVIDERS]
    rules += AI_RULES
    rules += [f"RULE-SET,{name.lower()},STREAM-POOL" for name in STREAM_PROVIDERS]
    rules += STREAM_RULES
    rules += [
        "RULE-SET,direct,DIRECT",
        "RULE-SET,lancidr,DIRECT",
        "RULE-SET,cncidr,DIRECT",
        "RULE-SET,telegramcidr,PROXY",
        "GEOIP,CN,DIRECT",
        "MATCH,PROXY",
    ]
    return rules


def streaming_pool(metrics: list[ProxyMetric]) -> list[str]:
    if not metrics:
        return ["DIRECT"]
    candidates = [item for item in metrics if item.region in STREAM_REGIONS]
    if not candidates:
        return low_latency_pool(metrics)

    def sort_key(item: ProxyMetric) -> tuple[int, int, float]:
        name = str(item.proxy["name"]).lower()
        tagged = 0 if any(word in name for word in STREAM_NAME_KEYWORDS) else 1
        return (tagged, item.latency, -item.health_score)

    ordered = sorted(candidates, key=sort_key)
    return [item.proxy["name"] for item in ordered[:STREAM_GROUP_LIMIT]]


def names_for_region(metrics: list[ProxyMetric], region: str) -> list[str]:
    names = [item.proxy["name"] for item in metrics if item.region == region]
    if names:
        return names
    if metrics:
        return [item.proxy["name"] for item in metrics[: min(5, len(metrics))]]
    return ["DIRECT"]


def build_direct_fallback_metric() -> ProxyMetric:
    proxy = {"name": "DIRECT-FALLBACK", "type": "direct", "udp": True}
    return ProxyMetric(proxy=proxy, latency=LATENCY_TIMEOUT_MS, region="OTHER", health_score=0.0)


def load_existing_metrics() -> list[ProxyMetric]:
    if not OUTPUT_PATH.exists():
        return []
    try:
        data = yaml.safe_load(OUTPUT_PATH.read_text(encoding="utf-8"))
    except Exception:
        return []
    if not isinstance(data, dict) or not isinstance(data.get("proxies"), list):
        return []
    metrics: list[ProxyMetric] = []
    for proxy in data["proxies"]:
        if not isinstance(proxy, dict):
            continue
        name = str(proxy.get("name", ""))
        region = detect_region(name)
        metrics.append(
            ProxyMetric(
                proxy=dict(proxy),
                latency=LATENCY_TIMEOUT_MS,
                region=region,
                health_score=health_score(name, LATENCY_TIMEOUT_MS, region),
            )
        )
    return metrics


AUTO_GROUP_LIMIT = 20
REGION_GROUP_LIMIT = 20


def build_config(metrics: list[ProxyMetric]) -> dict[str, Any]:
    if not metrics:
        metrics = [build_direct_fallback_metric()]

    # Per-group caps: keep only the best few dozen nodes per group so the
    # published subscription stays light in the client. The proxies list is
    # trimmed to the union of group members (groups are the only entry point).
    all_names = [item.proxy["name"] for item in metrics[:AUTO_GROUP_LIMIT]]
    hk_names = names_for_region(metrics, "HK")[:REGION_GROUP_LIMIT]
    jp_names = names_for_region(metrics, "JP")[:REGION_GROUP_LIMIT]
    us_names = names_for_region(metrics, "US")[:REGION_GROUP_LIMIT]
    ai_names = low_latency_pool(metrics)
    stream_names = streaming_pool(metrics)
    used_names = set(all_names) | set(hk_names) | set(jp_names) | set(us_names) | set(ai_names) | set(stream_names)
    proxies = [item.proxy for item in metrics if item.proxy["name"] in used_names]
    print(
        f"[INFO] group caps applied (auto<={AUTO_GROUP_LIMIT}, region<={REGION_GROUP_LIMIT}): "
        f"output proxies {len(proxies)} of {len(metrics)} tested"
    )

    return {
        "mixed-port": 7890,
        "allow-lan": True,
        "mode": "rule",
        "log-level": "info",
        "ipv6": True,
        "unified-delay": True,
        "tcp-concurrent": True,
        "global-client-fingerprint": "chrome",
        "generated-by": f"free-proxy-airport-{VERSION}",
        "generated-at": datetime.now(timezone.utc).isoformat(),
        "proxies": proxies,
        "proxy-groups": [
            {
                "name": "AUTO-FAST",
                "type": "url-test",
                "proxies": all_names,
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "HK-POOL",
                "type": "url-test",
                "proxies": hk_names,
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "JP-POOL",
                "type": "url-test",
                "proxies": jp_names,
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "US-POOL",
                "type": "url-test",
                "proxies": us_names,
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "AI-POOL",
                "type": "url-test",
                "proxies": ai_names,
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "STREAM-POOL",
                "type": "url-test",
                "proxies": stream_names,
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "FALLBACK",
                "type": "fallback",
                "proxies": ["AUTO-FAST", "HK-POOL", "JP-POOL", "US-POOL"],
                "url": TEST_URL,
                "interval": 300,
                "tolerance": 50,
                "lazy": True,
            },
            {
                "name": "PROXY",
                "type": "select",
                "proxies": ["AUTO-FAST", "FALLBACK", "HK-POOL", "JP-POOL", "US-POOL", "AI-POOL", "STREAM-POOL"],
            },
        ],
        "rule-providers": rule_providers(),
        "rules": build_rules(),
    }


def write_config(config: dict[str, Any]) -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(
        yaml.safe_dump(config, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )


def validate_config(config: dict[str, Any]) -> None:
    if not isinstance(config.get("proxies"), list) or not config["proxies"]:
        raise RuntimeError("generated config has no proxies")
    groups = config.get("proxy-groups", [])
    group_names = {group.get("name") for group in groups if isinstance(group, dict)}
    missing = [name for name in REQUIRED_GROUPS if name not in group_names]
    if missing:
        raise RuntimeError(f"generated config missing groups: {missing}")
    rules = config.get("rules", [])
    for rule in build_rules():
        if rule not in rules:
            raise RuntimeError(f"generated config missing rule: {rule}")
    providers = config.get("rule-providers", {})
    for name in rule_providers():
        if name not in providers:
            raise RuntimeError(f"generated config missing rule provider: {name}")


def print_summary(total_nodes: int, candidates: int, metrics: list[ProxyMetric]) -> None:
    hk_count = sum(1 for item in metrics if item.region == "HK")
    jp_count = sum(1 for item in metrics if item.region == "JP")
    us_count = sum(1 for item in metrics if item.region == "US")
    avg_latency = round(sum(item.latency for item in metrics) / len(metrics), 2) if metrics else 0
    print(f"[SUMMARY] total_nodes={total_nodes}")
    print(f"[SUMMARY] legal_candidates={candidates}")
    print(f"[SUMMARY] passed_latency_test={len(metrics)}")
    print(f"[SUMMARY] region_HK={hk_count} region_JP={jp_count} region_US={us_count}")
    print(f"[SUMMARY] avg_latency_ms={avg_latency}")
    print(f"[SUMMARY] output={OUTPUT_PATH}")


def main() -> None:
    total_nodes, candidates = collect_proxies()
    metrics: list[ProxyMetric] = []

    if candidates and os.getenv("FPA_SKIP_TEST") == "1":
        # Restricted-egress mode (e.g. Simular box, where direct TCP to node
        # endpoints is blocked but HTTPS works): keep every legal candidate
        # untested with a nominal latency; the client's url-test groups do
        # the live selection on the device instead.
        metrics = []
        for proxy in candidates:
            name = str(proxy["name"])
            region = detect_region(name)
            metrics.append(
                ProxyMetric(
                    proxy=proxy,
                    latency=500,
                    region=region,
                    health_score=health_score(name, 500, region),
                )
            )
        print(f"[INFO] FPA_SKIP_TEST=1: skipped latency benchmark, keeping all {len(metrics)} candidates untested")
    elif candidates:
        try:
            metrics = benchmark_proxies(candidates)
        except Exception as exc:
            print(f"[WARN] real latency benchmark unavailable: {exc}")

    previous = load_existing_metrics()
    if previous and len(metrics) < 10:
        print(
            f"[WARN] publish guard: only {len(metrics)} qualified nodes vs "
            f"{len(previous)} previously published; keeping previous output"
        )
        metrics = previous

    if not metrics:
        metrics = [build_direct_fallback_metric()]
        print("[WARN] no live or previous nodes; using DIRECT-FALLBACK degraded config")

    metrics.sort(key=rank_key)
    config = build_config(metrics)
    validate_config(config)
    write_config(config)
    print_summary(total_nodes, len(candidates), metrics)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"[ERROR] {exc}", file=sys.stderr)
        raise

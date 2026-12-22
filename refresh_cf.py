import os
import sys
import time
import shutil
import socket
import logging
from pathlib import Path
from urllib.parse import urlparse
from patchright.sync_api import sync_playwright

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

BASE_DIR = Path(__file__).parent
ENV_PATH = BASE_DIR / ".env"
PROFILE_DIR = BASE_DIR / "cf_profile"
DEBUG_DIR = BASE_DIR / "cf_debug"
ROOT_URL = os.getenv("CF_ROOT_URL", "https://www.khmertimeskh.com/").strip()
TARGET_URL = os.getenv("CF_TARGET_URL", "https://www.khmertimeskh.com/category/national/").strip()
MAX_WAIT_SEC = int(os.getenv("CF_MAX_WAIT_SEC", "75"))


def update_env_values(env_path: Path, updates: dict[str, str]) -> None:
    lines = env_path.read_text(encoding="utf-8").splitlines() if env_path.exists() else []
    updated_keys = set()
    new_lines: list[str] = []

    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in line:
            new_lines.append(line)
            continue
        key = line.split("=", 1)[0].strip()
        if key in updates:
            val = updates[key].replace("\r", "").replace("\n", "").strip()
            new_lines.append(f"{key}={val}")
            updated_keys.add(key)
        else:
            new_lines.append(line)

    for key, val in updates.items():
        if key not in updated_keys:
            clean_val = val.replace("\r", "").replace("\n", "").strip()
            new_lines.append(f"{key}={clean_val}")

    env_path.write_text("\n".join(new_lines) + "\n", encoding="utf-8")


def _tcp_port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _resolve_browser_proxy() -> dict | None:
    if os.getenv("CF_DISABLE_PROXY", "").strip().lower() in ("1", "true", "yes"):
        return None

    raw_proxy = os.getenv("EGRESS_PROXY", "").strip()
    if raw_proxy:
        parsed = urlparse(raw_proxy if "://" in raw_proxy else f"socks5://{raw_proxy}")
        if parsed.hostname and parsed.port:
            server = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"
            cfg = {"server": server}
            if parsed.username:
                cfg["username"] = parsed.username
            if parsed.password:
                cfg["password"] = parsed.password
            return cfg

    warp_port = int(os.getenv("CF_WARP_PORT", "40000"))
    if _tcp_port_open("127.0.0.1", warp_port):
        return {"server": f"socks5://127.0.0.1:{warp_port}"}

    return None


def _reset_profile_dir(profile_dir: Path) -> None:
    try:
        if profile_dir.exists():
            shutil.rmtree(profile_dir, ignore_errors=True)
        profile_dir.mkdir(parents=True, exist_ok=True)
        logging.info("🧹 Профиль cf_profile полностью очищен")
    except Exception as e:
        logging.warning(f"⚠️ Не удалось очистить cf_profile: {e}")


def _dump_debug_artifacts(page, context) -> None:
    try:
        DEBUG_DIR.mkdir(parents=True, exist_ok=True)
        png_path = DEBUG_DIR / "cf_debug.png"
        html_path = DEBUG_DIR / "cf_debug.html"
        page.screenshot(path=str(png_path), full_page=True)
        html_path.write_text(page.content() or "", encoding="utf-8")
        frame_urls = [f.url for f in page.frames if f.url]
        cookie_names = [c.get("name") for c in context.cookies() if c.get("name")]
        logging.info(f"🩺 Диагностика сохранена в {DEBUG_DIR} | frames={frame_urls} | cookies={cookie_names}")
    except Exception as e:
        logging.warning(f"⚠️ Не удалось сохранить диагностику: {e}")


def _page_has_real_content(page) -> bool:
    try:
        title = (page.title() or "").strip().lower()
        body_text = (page.inner_text("body") or "").strip().lower()
    except Exception:
        return False

    challenge_markers = (
        "just a moment",
        "один момент",
        "attention required",
        "checking your browser",
        "verify you are human",
        "cf-browser-verification",
        "ddos-guard",
        "stuck looping",
    )
    if any(m in title or m in body_text[:1000] for m in challenge_markers):
        return False

    try:
        links_count = page.locator("a[href*='khmertimeskh.com']").count()
    except Exception:
        links_count = 0

    return len(body_text) > 400 and links_count >= 5


def _is_stuck_looping(page) -> bool:
    try:
        body_text = (page.inner_text("body") or "").lower()
        return "stuck looping" in body_text
    except Exception:
        return False


def _try_click_turnstile(page) -> bool:
    for frame in page.frames:
        f_url = frame.url or ""
        if "challenges.cloudflare.com" in f_url or "turnstile" in f_url:
            try:
                frame_el = frame.frame_element()
                box = frame_el.bounding_box()
                if box and box["width"] > 0 and box["height"] > 0:
                    target_x = box["x"] + 30
                    target_y = box["y"] + box["height"] / 2
                    logging.info(
                        f"📐 Turnstile box={box} -> клик ({target_x:.1f}, {target_y:.1f})"
                    )
                    page.mouse.move(target_x, target_y, steps=20)
                    time.sleep(0.35)
                    page.mouse.click(target_x, target_y)
                    return True
            except Exception as e:
                logging.warning(f"⚠️ Ошибка чтения box для фрейма {f_url}: {e}")
    return False


def _dedupe_cookies(cookies: list[dict]) -> dict[str, str]:
    """Оставляет по одному актуальному значению на каждое имя cookie (без дублей cf_clearance)."""
    jar: dict[str, str] = {}
    for c in cookies:
        name = (c.get("name") or "").strip()
        value = c.get("value")
        if name and value is not None:
            jar[name] = value
    return jar


def _wait_for_pass(page, max_wait_sec: int) -> tuple[bool, str]:
    start_time = time.time()
    deadline = start_time + max_wait_sec
    last_log = 0.0
    last_click_time = 0.0
    click_attempts = 0
    stuck_seen_at: float | None = None

    while time.time() < deadline:
        now = time.time()
        try:
            cur_title = page.title() or ""
            cur_url = page.url or ""
        except Exception:
            cur_title, cur_url = "", ""

        if now - last_log >= 10:
            logging.info(f"⏳ Ждём... URL={cur_url} | Title={cur_title!r}")
            last_log = now

        if "attention required" in cur_title.strip().lower():
            logging.error(f"🛑 Жёсткий WAF-блок Cloudflare: Title={cur_title!r}")
            return False, "waf_block"

        if _page_has_real_content(page):
            return True, "ok"

        if _is_stuck_looping(page):
            if stuck_seen_at is None:
                stuck_seen_at = now
                logging.warning("⚠️ Обнаружено 'Stuck looping?' — ждём ещё 12 сек и выходим для смены IP")
            elif now - stuck_seen_at >= 12:
                return False, "stuck_loop"

        elapsed = now - start_time
        if elapsed > 12 and click_attempts < 2 and (now - last_click_time) >= 16:
            if _try_click_turnstile(page):
                click_attempts += 1
                last_click_time = now
                logging.info(f"🖱️ Клик по виджету Turnstile (#{click_attempts})")
                try:
                    page.wait_for_load_state("networkidle", timeout=8000)
                except Exception:
                    pass

        time.sleep(1.5)

    return False, "timeout"


def refresh_cloudflare(
    root_url: str = ROOT_URL,
    target_url: str = TARGET_URL,
    max_wait_sec: int = MAX_WAIT_SEC,
) -> bool:
    _reset_profile_dir(PROFILE_DIR)

    proxy_cfg = _resolve_browser_proxy()
    if proxy_cfg:
        logging.info(f"🌐 Старт через прокси {proxy_cfg['server']} (лимит {max_wait_sec} сек)...")
    else:
        logging.info(f"🌐 Старт напрямую (лимит {max_wait_sec} сек)...")

    with sync_playwright() as p:
        launch_kwargs = {
            "user_data_dir": str(PROFILE_DIR),
            "headless": False,
            "no_viewport": True,
            "locale": "en-US",
            "timezone_id": "Asia/Phnom_Penh",
            "args": ["--no-sandbox", "--disable-dev-shm-usage", "--lang=en-US"],
        }
        if proxy_cfg:
            launch_kwargs["proxy"] = proxy_cfg

        context = p.chromium.launch_persistent_context(**launch_kwargs)
        should_reset = False

        try:
            page = context.pages[0] if context.pages else context.new_page()
            page.set_default_timeout(45000)

            logging.info(f"🚪 Прогрев через корень: {root_url}")
            page.goto(root_url, wait_until="domcontentloaded")
            passed, reason = _wait_for_pass(page, max_wait_sec)

            if not passed:
                should_reset = True
                logging.error(f"❌ Не прошли Cloudflare на {root_url} (причина: {reason})")
                _dump_debug_artifacts(page, context)
                update_env_values(ENV_PATH, {"CF_COOKIE": "", "CF_USER_AGENT": ""})
                return False

            if target_url and target_url.rstrip("/") != root_url.rstrip("/"):
                logging.info(f"➡️ Переход на целевую страницу: {target_url}")
                page.goto(target_url, wait_until="domcontentloaded", referer=root_url)
                passed_target, reason_target = _wait_for_pass(page, 45)
                if not passed_target:
                    should_reset = True
                    logging.error(f"❌ Не прошли на целевую страницу (причина: {reason_target})")
                    _dump_debug_artifacts(page, context)
                    update_env_values(ENV_PATH, {"CF_COOKIE": "", "CF_USER_AGENT": ""})
                    return False

            time.sleep(2)

            cookies = context.cookies()
            domain_cookies = [
                c for c in cookies
                if c.get("name") and "khmertimeskh.com" in (c.get("domain") or "")
            ]
            chosen = domain_cookies if domain_cookies else [c for c in cookies if c.get("name")]
            jar = _dedupe_cookies(chosen)
            cookie_str = "; ".join(f"{k}={v}" for k, v in jar.items())
            user_agent = page.evaluate("navigator.userAgent") or ""

            if not cookie_str:
                should_reset = True
                logging.error(f"❌ Cookies не найдены. Всего в контексте: {len(cookies)}")
                _dump_debug_artifacts(page, context)
                update_env_values(ENV_PATH, {"CF_COOKIE": "", "CF_USER_AGENT": ""})
                return False

            update_env_values(ENV_PATH, {
                "CF_COOKIE": cookie_str,
                "CF_USER_AGENT": user_agent,
            })
            logging.info(f"✅ Записаны {len(jar)} уникальных cookies ({list(jar.keys())}) и CF_USER_AGENT в {ENV_PATH}")
            return True
        finally:
            try:
                context.close()
            except Exception:
                pass
            if should_reset:
                _reset_profile_dir(PROFILE_DIR)


if __name__ == "__main__":
    ok = refresh_cloudflare()
    sys.exit(0 if ok else 1)

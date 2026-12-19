import os
import sys
import time
import logging
from pathlib import Path
from patchright.sync_api import sync_playwright

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

BASE_DIR = Path(__file__).parent
ENV_PATH = BASE_DIR / ".env"
PROFILE_DIR = BASE_DIR / "cf_profile"
TARGET_URL = os.getenv("CF_TARGET_URL", "https://www.khmertimeskh.com/category/national/").strip()
MAX_WAIT_SEC = int(os.getenv("CF_MAX_WAIT_SEC", "90"))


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


def _cleanup_profile_locks(profile_dir: Path) -> None:
    for lock_name in ("SingletonLock", "SingletonCookie", "SingletonSocket", "DevToolsActivePort"):
        lock_file = profile_dir / lock_name
        if lock_file.exists():
            try:
                lock_file.unlink()
            except Exception:
                pass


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
    )
    if any(m in title or m in body_text[:1000] for m in challenge_markers):
        return False

    try:
        links_count = page.locator("a[href*='khmertimeskh.com']").count()
    except Exception:
        links_count = 0

    return len(body_text) > 400 and links_count >= 5


def _try_click_turnstile(page) -> bool:
    for frame in page.frames:
        if "challenges.cloudflare.com" in (frame.url or ""):
            try:
                frame_el = frame.frame_element()
                box = frame_el.bounding_box()
                if box and box["width"] > 0 and box["height"] > 0:
                    target_x = box["x"] + 30
                    target_y = box["y"] + box["height"] / 2
                    page.mouse.move(target_x, target_y, steps=20)
                    time.sleep(0.35)
                    page.mouse.click(target_x, target_y)
                    return True
            except Exception:
                pass
    return False


def refresh_cloudflare(
    url: str = TARGET_URL,
    max_wait_sec: int = MAX_WAIT_SEC,
) -> bool:
    PROFILE_DIR.mkdir(parents=True, exist_ok=True)
    _cleanup_profile_locks(PROFILE_DIR)

    logging.info(f"🌐 Открываем {url} (ожидание до {max_wait_sec} сек)...")

    with sync_playwright() as p:
        context = p.chromium.launch_persistent_context(
            user_data_dir=str(PROFILE_DIR),
            headless=False,
            no_viewport=True,
            args=["--no-sandbox", "--disable-dev-shm-usage"],
        )

        try:
            page = context.pages[0] if context.pages else context.new_page()
            page.set_default_timeout(60000)
            page.goto(url, wait_until="domcontentloaded")

            start_time = time.time()
            deadline = start_time + max_wait_sec
            passed = False
            last_log = 0.0
            last_click_time = 0.0
            click_attempts = 0
            reloaded_once = False
            reload_budget_sec = max(35.0, min(55.0, max_wait_sec * 0.5))

            while time.time() < deadline:
                now = time.time()
                try:
                    cur_title = page.title() or ""
                    cur_url = page.url or url
                except Exception:
                    cur_title, cur_url = "", url

                if now - last_log >= 10:
                    logging.info(f"⏳ Ждём загрузки/проверки... URL={cur_url} | Title={cur_title!r}")
                    last_log = now

                title_lower = cur_title.strip().lower()
                if "attention required" in title_lower:
                    logging.error(f"🛑 Жёсткий WAF-блок Cloudflare: URL={cur_url!r}, Title={cur_title!r}")
                    break

                if _page_has_real_content(page):
                    passed = True
                    break

                elapsed = now - start_time
                if elapsed > 15 and click_attempts < 3 and (now - last_click_time) >= 16:
                    if _try_click_turnstile(page):
                        click_attempts += 1
                        last_click_time = now
                        logging.info(f"🖱️ Выполнен запасной клик по виджету Turnstile (#{click_attempts})")

                if (not reloaded_once) and elapsed >= reload_budget_sec and (deadline - now) >= 20:
                    reloaded_once = True
                    click_attempts = 0
                    last_click_time = now
                    logging.info("🔄 Страница зависла на проверке — перезагружаем вкладку...")
                    try:
                        page.reload(wait_until="domcontentloaded")
                    except Exception:
                        pass

                time.sleep(1.5)

            if not passed:
                logging.error(
                    f"❌ Не дождались загрузки контента за {max_wait_sec} сек. "
                    f"URL={page.url!r}, Title={page.title()!r}"
                )
                return False

            time.sleep(3)

            cookies = context.cookies()
            domain_cookies = [
                c for c in cookies
                if c.get("name") and "khmertimeskh.com" in (c.get("domain") or "")
            ]
            chosen = domain_cookies if domain_cookies else [c for c in cookies if c.get("name")]
            cookie_str = "; ".join(f"{c['name']}={c['value']}" for c in chosen)
            user_agent = page.evaluate("navigator.userAgent") or ""

            if not cookie_str:
                logging.error(
                    f"❌ Cookies не найдены. Всего в контексте: {len(cookies)}, URL={page.url!r}"
                )
                return False

            update_env_values(ENV_PATH, {
                "CF_COOKIE": cookie_str,
                "CF_USER_AGENT": user_agent,
            })
            logging.info(f"✅ Записаны {len(chosen)} cookies и CF_USER_AGENT в {ENV_PATH}")
            return True
        finally:
            try:
                context.close()
            except Exception:
                pass


if __name__ == "__main__":
    ok = refresh_cloudflare()
    sys.exit(0 if ok else 1)

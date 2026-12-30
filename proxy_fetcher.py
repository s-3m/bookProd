import os
import random
import re
import threading
import time
from collections import deque
from pathlib import Path
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup
from loguru import logger
from requests.exceptions import ConnectionError as ReqConnError
from requests.exceptions import Timeout

try:
    from curl_cffi import requests as cffi_requests
    from curl_cffi.requests import exceptions as cffi_exc

    _HAVE_CFFI = True
except Exception:  # curl_cffi не установлен
    cffi_requests = cffi_exc = None
    _HAVE_CFFI = False

# ---------- переключатели гипотез ----------
USE_CURL_CFFI = True  # TLS-отпечаток Chrome (нужен curl_cffi)
ROTATE_UA = True  # свой User-Agent у каждой сессии (режим requests)

# ---------- проверка возраста (moscowbooks.ru) ----------
AGE_MARK = "age_verification_form"  # id формы в HTML
AGE_URL = "https://www.moscowbooks.ru/submit/userage/"  # куда уходит POST
AGE_ORIGIN = "https://www.moscowbooks.ru"
AGE_DOMAIN = "www.moscowbooks.ru"
AGE_DATE = {"Day": "1", "Month": "1", "Year": "1990"}  # имена полей как в Payload
# Переиспользовать cookie после прохождения формы в новых сессиях (экономит 2 запроса
# после каждого сброса сессии). Включайте после проверки: если форма начнёт
# "не проходиться" - выключите. При сбое кэш сам сбрасывается.
CACHE_AGE_COOKIES = False

# ---------- параметры под 1 ротируемый прокси ----------
MAX_PER_PROXY = 2  # сколько параллельных запросов может идти через 1 прокси
PAUSE = (0.6, 1.0)  # пауза перед запросом, с
BATCH_MIN, BATCH_MAX = (
    40,
    50,
)  # запросов на сессию до пересоздания (сброс cookie/сессии)
FIRST_BATCH = (20, 45)  # первая пачка короче: сессии не обновляются одновременно
RESET_SESSION_AFTER_BATCH = True  # пересоздавать сессию после пачки (без паузы)
REST_PLANNED = 0  # плановый отдых после пачки, с (0 = выключен)
FREEZE = 120  # заморозка при блокировке, с, если НЕТ ссылки смены IP
CONNECT_TIMEOUT = 4  # таймаут установки соединения, с
READ_TIMEOUT = 6  # таймаут ответа, с (запрос, пойманный ротацией IP, висит ровно столько)
# После сетевой ошибки слот закрывается, и один поток опрашивает прокси лёгким запросом,
# пока канал не оживёт (смена IP завершилась); тогда слот сразу открывается для всех.
PROBE_URL = "https://www.moscowbooks.ru/robots.txt"  # годится любой ответ сайта, даже 404
PROBE_INTERVAL = 1.0  # пауза между неудачными пробами при обрыве сети, с
RECOVER_MAX = 25  # сколько максимум ждать возвращения прокси при обрыве, с
# Умное ожидание смены IP при /userconfirm (капча)
BLOCK_PROBE_INTERVAL = 7.0  # пауза между пробами смены IP при /userconfirm, с
BLOCK_RECOVER_MAX = 150  # сколько максимум ждать смены IP при /userconfirm, с
# Раздельные (connect, read) таймауты для curl_cffi. Если на вашей версии curl_cffi
# падает с TypeError/другой ошибкой на таймаутах - поставьте False (будет 8 с общий).
CFFI_SPLIT_TIMEOUT = True
MAX_REDIRECT_FAILS = 3  # сколько блоков поймал URL, прежде чем его пропустят
MAX_ERR_FAILS = 5  # повторов URL при сетевых/5xx ошибках
MAX_WAIT = 10 * 60  # сколько один URL готов ждать свободный слот, с
MAX_HOPS = 5  # максимум редиректов в одной цепочке
WAIT_LOG = 60  # если все слоты заняты/на отдыхе дольше, пишем в лог (не чаще раза в WAIT_LOG с)

# ---------- принудительная смена IP при блоке ----------
# Ссылка смены IP берётся из переменной окружения PROXY_ROTATE_URL (.env).
# Если переменная пуста - при блоке слот замораживается на FREEZE секунд.
ROTATE_MIN_INTERVAL = 30  # не дёргать ссылку чаще, чем раз в N секунд (лимит провайдера)
ROTATE_WAIT = 8  # пауза слота после смены IP, с

REDIRECT_CODES = (301, 302, 303, 307, 308)
BLOCK_CODES = (403, 429)

_USE_CFFI = USE_CURL_CFFI and _HAVE_CFFI
if USE_CURL_CFFI and not _HAVE_CFFI:
    logger.warning(
        "curl_cffi не установлен (pip install curl_cffi), работаю через requests"
    )

_UA_LIST = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/129.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36 Edg/128.0.0.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.5 Safari/605.1.15",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:131.0) Gecko/20100101 Firefox/131.0",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
]
_CFFI_PREFERRED = [
    "chrome131",
    "chrome124",
    "chrome123",
    "chrome120",
    "chrome119",
    "chrome116",
    "chrome110",
]


def _cffi_targets() -> list[str]:
    try:
        from curl_cffi.requests import BrowserType

        names = {b.value for b in BrowserType}
    except Exception:
        return ["chrome"]
    return [t for t in _CFFI_PREFERRED if t in names] or ["chrome"]


_CFFI_TARGETS = _cffi_targets() if _USE_CFFI else []

_NET_ERRORS: tuple = (ReqConnError, Timeout)
if _HAVE_CFFI:
    _NET_ERRORS += tuple(
        getattr(cffi_exc, n)
        for n in (
            "ConnectionError",
            "Timeout",
            "ProxyError",
            "SSLError",
            "ConnectTimeout",
            "ReadTimeout",
        )
        if hasattr(cffi_exc, n)
    )


def _normalize(url: str) -> str:
    """Без двойных слешей и со слешем в конце: иначе сайт делает лишний 301 (2 запроса вместо 1)."""
    scheme, sep, rest = url.partition("://")
    if not sep:
        return url
    rest = re.sub(r"/{2,}", "/", rest)
    if "?" not in rest and "#" not in rest and not rest.endswith("/"):
        rest += "/"
    return f"{scheme}://{rest}"


def _mask(proxy: str) -> str:
    return proxy.split("@")[-1]  # без логина и пароля


def _timeout():
    if _USE_CFFI:
        return (CONNECT_TIMEOUT, READ_TIMEOUT) if CFFI_SPLIT_TIMEOUT else 8
    return (CONNECT_TIMEOUT, 15)


class _WorkerSession:
    """Изолированная сессия потока, чтобы параллельные запросы на 1 прокси не конфликтовали."""

    __slots__ = ("session", "used", "limit", "ua", "target")

    def __init__(self, proxy: str, cookies: dict | None = None, first: bool = False):
        self.used = 0
        self.limit = (
            random.randint(*FIRST_BATCH)
            if first
            else random.randint(BATCH_MIN, BATCH_MAX)
        )
        self.ua = None
        self.target = None
        proxies = {"http": proxy, "https": proxy}
        if _USE_CFFI:
            self.target = random.choice(_CFFI_TARGETS)
            self.session = cffi_requests.Session(
                impersonate=self.target, proxies=proxies
            )
        else:
            self.ua = random.choice(_UA_LIST)
            s = requests.Session()
            s.proxies.update(proxies)
            self.session = s

        if cookies:
            try:
                for k, v in cookies.items():
                    self.session.cookies.set(k, v, domain=AGE_DOMAIN)
            except Exception as e:
                logger.debug(f"Не удалось подставить cookie: {type(e).__name__}")

    def close(self):
        if self.session is not None:
            try:
                self.session.close()
            except Exception:
                pass
            self.session = None


class _Slot:
    __slots__ = (
        "proxy",
        "avail_at",
        "active",
        "net_errors",
        "epoch",
        "age_cookies",
        "recovering",
        "_local",
    )

    def __init__(self, proxy: str):
        self.proxy = proxy
        self.avail_at = 0.0
        self.active = 0
        self.net_errors = 0
        self.epoch = 0
        self.recovering = False
        self.age_cookies: dict | None = None
        self._local = threading.local()

    def get_worker_session(self) -> _WorkerSession:
        ws: _WorkerSession | None = getattr(self._local, "ws", None)
        ws_epoch: int = getattr(self._local, "epoch", -1)
        if ws is None or ws_epoch != self.epoch:
            first = ws is None and ws_epoch == -1
            if ws is not None:
                ws.close()
            cookies = self.age_cookies if CACHE_AGE_COOKIES else None
            ws = _WorkerSession(self.proxy, cookies, first=first)
            self._local.ws = ws
            self._local.epoch = self.epoch
        return ws

    def reset_worker_session(self):
        ws: _WorkerSession | None = getattr(self._local, "ws", None)
        if ws is not None:
            ws.close()
            self._local.ws = None


class ProxyFetcher:
    def __init__(self, proxies: list[str], max_per_proxy: int = MAX_PER_PROXY):
        proxies = [p.strip() for p in proxies if p.strip()]
        self._slots = deque(_Slot(p) for p in proxies)
        self._max_per_proxy = max_per_proxy
        self._cond = threading.Condition()
        self._last_wait_log = 0.0
        self._rot_lock = threading.Lock()
        self._last_rotate = 0.0
        mode = (
            f"curl_cffi {_CFFI_TARGETS}"
            if _USE_CFFI
            else f"requests, ROTATE_UA={ROTATE_UA}"
        )
        logger.info(
            f"ProxyFetcher: {len(proxies)} прокси (до {max_per_proxy} потоков на прокси), режим: {mode}"
        )

    def _resting(self) -> str:
        """Сколько прокси сейчас на отдыхе/в блоке: '1/1'."""
        with self._cond:
            now = time.time()
            n = sum(1 for sl in self._slots if sl.avail_at > now)
            return f"{n}/{len(self._slots)}"

    # ---------- смена IP после блока ----------
    def _after_block(self) -> float:
        """Возвращает паузу слота после блока. Если есть ссылка смены IP - меняем IP."""
        rotate_url = os.getenv("PROXY_ROTATE_URL", "").strip()
        if not rotate_url:
            return FREEZE
        with self._rot_lock:
            now = time.time()
            if now - self._last_rotate >= ROTATE_MIN_INTERVAL:
                try:
                    r = requests.get(rotate_url, timeout=15)
                    self._last_rotate = time.time()
                    logger.warning(f"Смена IP по ссылке -> HTTP {r.status_code}")
                except Exception as e:
                    logger.error(f"Не удалось сменить IP: {type(e).__name__}")
                    return FREEZE
        return ROTATE_WAIT

    # ---------- восстановление после обрыва ----------
    def _recover(self, slot: _Slot):
        """Закрывает слот и ждёт, пока прокси снова начнёт отвечать (новый IP), затем открывает его.

        Если первая же проба успешна, это был одиночный таймаут: ничего не ломаем.
        Если проб не прошла хотя бы одна, считаем, что была смена IP, и все потоки
        пересоздают сессии (старые соединения мертвы).
        """
        with self._cond:
            if slot.recovering:  # другой поток уже проверяет канал
                return
            slot.recovering = True
            prev_avail = slot.avail_at
            slot.avail_at = time.time() + RECOVER_MAX  # пока идёт проверка, слот закрыт
        started = time.time()
        outage = False
        dead=False
        timeout = (3, 5) if (not _USE_CFFI or CFFI_SPLIT_TIMEOUT) else 5
        try:
            while time.time() - started < RECOVER_MAX:
                probe = None
                try:
                    probe = _WorkerSession(slot.proxy)
                    probe.session.get(PROBE_URL, timeout=timeout, allow_redirects=False)
                    break  # любой HTTP-ответ означает, что канал жив
                except _NET_ERRORS:
                    outage = True
                    time.sleep(PROBE_INTERVAL)
                except Exception as e:
                    logger.warning(f"Проба прокси: {type(e).__name__}")
                    break
                finally:
                    if probe is not None:
                        probe.close()
            else:
                dead = True
                logger.error(
                    f"Прокси {_mask(slot.proxy)} не ответил за {RECOVER_MAX} c"
                )
        finally:
            with self._cond:
                slot.recovering = False
                if dead:
                    slot.avail_at = time.time() + 300
                else:
                    slot.avail_at = prev_avail if prev_avail > time.time() else 0.0
                if outage:
                    slot.epoch += 1
                    slot.net_errors = 0
                self._cond.notify_all()
        if outage:
            logger.warning(
                f"Прокси {_mask(slot.proxy)} снова отвечает через {time.time() - started:.0f} c"
            )

    # ---------- умное ожидание смены IP при /userconfirm ----------
    def _wait_ip_change(self, slot: _Slot, probe_url: str, headers: dict | None, cookies):
        """Закрывает слот и раз в BLOCK_PROBE_INTERVAL с проверяет, пропал ли /userconfirm.

        Как только редирект на /userconfirm исчез (провайдер сменил IP), сразу открывает
        слот для всех потоков и сбрасывает сессии.
        """
        with self._cond:
            if slot.recovering:  # другой поток уже ждёт смену IP
                return
            slot.recovering = True
            slot.avail_at = time.time() + BLOCK_RECOVER_MAX
        started = time.time()
        recovered = False
        timeout = _timeout()
        logger.warning(
            f"Ждём смену IP (проба каждые {BLOCK_PROBE_INTERVAL:.0f} c) | {_mask(slot.proxy)}"
        )
        try:
            while time.time() - started < BLOCK_RECOVER_MAX:
                time.sleep(BLOCK_PROBE_INTERVAL)
                probe = None
                try:
                    probe = _WorkerSession(slot.proxy)
                    hdrs = self._headers_for(probe, headers)
                    r = probe.session.get(
                        probe_url,
                        headers=hdrs,
                        cookies=cookies,
                        timeout=timeout,
                        allow_redirects=False,
                    )
                    if r.status_code in BLOCK_CODES:
                        continue
                    if r.status_code in REDIRECT_CODES:
                        loc = r.headers.get("Location", "")
                        nxt = urljoin(probe_url, loc) if loc else ""
                        if "/userconfirm" in nxt.lower():
                            continue
                        if "/book/" in probe_url and "/book/" not in nxt:
                            continue
                    # 200 / 404 / нормальный редирект внутри /book/ — IP чистый
                    recovered = True
                    break
                except _NET_ERRORS:
                    # Во время самой смены IP возможен кратковременный обрыв — это хороший знак
                    continue
                except Exception as e:
                    logger.warning(f"Проба смены IP: {type(e).__name__}")
                    continue
                finally:
                    if probe is not None:
                        probe.close()
            else:
                logger.error(
                    f"Прокси {_mask(slot.proxy)} не вышел из /userconfirm за {BLOCK_RECOVER_MAX} c"
                )
        finally:
            with self._cond:
                slot.recovering = False
                slot.avail_at = 0.0
                slot.epoch += 1
                slot.net_errors = 0
                self._cond.notify_all()
        if recovered:
            logger.success(
                f"IP сменился (выход из /userconfirm) за {time.time() - started:.0f} c | {_mask(slot.proxy)}"
            )

    # ---------- выдача прокси ----------
    def _acquire(self, deadline: float) -> _Slot | None:
        started = time.time()
        with self._cond:
            while True:
                now = time.time()
                for _ in range(len(self._slots)):
                    slot = self._slots[0]
                    self._slots.rotate(-1)
                    if slot.active < self._max_per_proxy and slot.avail_at <= now:
                        slot.active += 1
                        return slot
                if now >= deadline:
                    return None
                if now - started >= WAIT_LOG and now - self._last_wait_log >= WAIT_LOG:
                    self._last_wait_log = now
                    active_total = sum(sl.active for sl in self._slots)
                    resting = sum(1 for sl in self._slots if sl.avail_at > now)
                    logger.warning(
                        f"Поток ждёт свободный слот {now - started:.0f} c | "
                        f"активных запросов: {active_total}, прокси на отдыхе: {resting} из {len(self._slots)}"
                    )
                self._cond.wait(timeout=min(5, deadline - now))

    def _release(self, slot: _Slot, rest: float = 0.0):
        with self._cond:
            slot.active = max(0, slot.active - 1)
            if rest:
                # max: несколько потоков падают одновременно, самый длинный отдых не должен
                # перезатираться более коротким
                slot.avail_at = max(slot.avail_at, time.time() + rest)
                slot.epoch += 1  # все потоки пересоздадут сессии после отдыха/блока
            self._cond.notify_all()

    # ---------- заголовки ----------
    @staticmethod
    def _headers_for(ws: _WorkerSession, headers: dict | None) -> dict:
        h = dict(headers or {})
        if _USE_CFFI:
            # User-Agent и порядок заголовков задаёт имитация браузера; свой UA = расхождение с TLS
            h = {k: v for k, v in h.items() if k.lower() != "user-agent"}
        elif ROTATE_UA and ws.ua:
            h = {k: v for k, v in h.items() if k.lower() != "user-agent"}
            h["user-agent"] = ws.ua
        return h

    # ---------- проверка возраста ----------
    def _pass_age_gate(
        self, slot: _Slot, ws: _WorkerSession, html, page_url, hdrs, cookies, timeout
    ) -> bool:
        """Отправляет форму проверки возраста. Cookie сохраняется в сессии потока."""
        form = BeautifulSoup(html, "html.parser").find("form", id=AGE_MARK)
        if form is None:
            return False

        # скрытые поля формы: __RequestVerificationToken, url
        data = {}
        for inp in form.find_all("input"):
            name = inp.get("name")
            if name and inp.get("type") not in ("button", "submit"):
                data[name] = inp.get("value", "")

        # запасной вариант, если токена нет внутри формы
        if "__RequestVerificationToken" not in data:
            m = re.search(
                r'name="__RequestVerificationToken"[^>]*value="([^"]+)"', html
            )
            if m:
                data["__RequestVerificationToken"] = m.group(1)

        data.update(AGE_DATE)
        data.setdefault("url", "")

        h = dict(hdrs)
        h["referer"] = page_url
        h["origin"] = AGE_ORIGIN
        h["x-requested-with"] = "XMLHttpRequest"
        h["accept"] = "*/*"

        r = ws.session.post(
            AGE_URL,
            data=data,
            headers=h,
            cookies=cookies,
            timeout=timeout,
            allow_redirects=False,
        )
        logger.debug(
            f"userage -> {r.status_code} {r.text[:100]} | {_mask(slot.proxy)} | keys: {list(data)}"
        )
        return r.status_code == 200

    @staticmethod
    def _remember_age_cookies(slot: _Slot, ws: _WorkerSession):
        if not CACHE_AGE_COOKIES:
            return
        try:
            slot.age_cookies = dict(ws.session.cookies.items())
        except Exception:
            slot.age_cookies = None

    # ---------- один запрос через выбранный прокси ----------
    def _request(self, slot: _Slot, url, headers, cookies):
        """Возвращает (outcome, payload, rest). outcome: ok | 404 | userconfirm | block | net | other."""
        ws = slot.get_worker_session()
        if PAUSE[1] > 0:
            time.sleep(random.uniform(*PAUSE))
        hdrs = self._headers_for(ws, headers)
        timeout = _timeout()
        cur, hops = url, []
        age_done = False
        try:
            while True:
                r = ws.session.get(
                    cur,
                    headers=hdrs,
                    cookies=cookies,
                    timeout=timeout,
                    allow_redirects=False,
                )
                if r.status_code not in REDIRECT_CODES:
                    # страница с формой возраста: отправляем форму и повторяем GET уже с cookie
                    if r.status_code == 200 and not age_done and AGE_MARK in r.text:
                        age_done = True
                        if self._pass_age_gate(
                            slot, ws, r.text, cur, hdrs, cookies, timeout
                        ):
                            self._remember_age_cookies(slot, ws)
                        else:
                            slot.age_cookies = None
                        continue
                    break
                loc = r.headers.get("Location")
                if not loc:
                    break
                nxt = urljoin(cur, loc)
                if "/userconfirm" in nxt.lower():
                    ws.used += 1
                    logger.warning(
                        f"БЛОК /userconfirm | {_mask(slot.proxy)} | запросов в сессии: {ws.used} | {url}"
                    )
                    return "userconfirm", None, 0.0
                hops.append(f"{r.status_code} {cur}")
                if nxt == cur or len(hops) > MAX_HOPS:
                    ws.used += 1
                    logger.warning(
                        f"БЛОК цикл редиректов | {_mask(slot.proxy)} | запросов до блока: {ws.used} "
                        f"| прокси на отдыхе: {self._resting()} | цепочка: {' -> '.join(hops)} -> {nxt}"
                    )
                    return "block", None, self._after_block()
                cur = nxt
        except _NET_ERRORS as e:
            with self._cond:
                slot.net_errors += 1
                err_cnt = slot.net_errors
            slot.reset_worker_session()
            logger.warning(
                f"{type(e).__name__} ({err_cnt}) | {_mask(slot.proxy)} | {url}"
            )
            # Отдыхом слота теперь управляет _recover() (проба канала), вызывается из fetch().
            return "net", None, 0.0
        except Exception as e:
            logger.warning(f"{type(e).__name__} | {_mask(slot.proxy)} | {url}")
            return "other", None, 0.0

        with self._cond:
            slot.net_errors = 0
        ws.used += 1
        if r.status_code == 200:
            if "/book/" in url and "/book/" not in cur:
                logger.warning(
                    f"Редирект со страницы книги | {_mask(slot.proxy)} | {url} -> {cur}"
                )
                return "userconfirm", None, 0.0
            if AGE_MARK in r.text:
                logger.warning(
                    f"Возрастная форма не пройдена | {_mask(slot.proxy)} | {url}"
                )
                slot.age_cookies = None
                return "other", None, 0.0
            return "ok", r.text, 0.0
        if r.status_code == 404:
            return "404", "404", 0.0
        if r.status_code in BLOCK_CODES:
            logger.warning(
                f"БЛОК HTTP {r.status_code} | {_mask(slot.proxy)} | запросов до блока: {ws.used} "
                f"| прокси на отдыхе: {self._resting()} | {url}"
            )
            return "block", None, self._after_block()
        return "other", None, 0.0

    # ---------- публичный метод ----------
    def fetch(self, url, headers, cookies=None, max_wait: float = MAX_WAIT):
        """Возвращает html, "404" или None (не удалось / страница-ловушка)."""
        url = _normalize(url)
        deadline = time.time() + max_wait
        block_fails = err_fails = 0

        while time.time() < deadline:
            slot = self._acquire(deadline)
            if slot is None:
                break
            rest = 0.0
            ep0 = slot.epoch  # если эпоха сменилась, пока шёл запрос, обрыв уже обработан другим потоком
            try:
                outcome, payload, rest = self._request(slot, url, headers, cookies)
                if outcome in ("ok", "404"):
                    ws = slot.get_worker_session()
                    if (REST_PLANNED or RESET_SESSION_AFTER_BATCH) and ws.used >= ws.limit:
                        slot.reset_worker_session()
                    return payload
                if outcome == "userconfirm":
                    block_fails += 1
                    slot.reset_worker_session()
                    if slot.epoch == ep0:
                        self._wait_ip_change(slot, url, headers, cookies)
                elif outcome == "block":
                    block_fails += 1
                else:
                    err_fails += 1
                    if outcome == "net" and slot.epoch == ep0:
                        self._recover(slot)
            finally:
                if rest:
                    slot.reset_worker_session()
                self._release(slot, rest)

            if block_fails >= MAX_REDIRECT_FAILS:
                logger.error(f"блок на {block_fails} попытках, пропуск: {url}")
                return None
            if err_fails >= MAX_ERR_FAILS:
                logger.error(f"слишком много ошибок, пропуск: {url}")
                return None

        logger.error(f"Прокси недоступен {max_wait:.0f} c, пропуск: {url}")
        return None


# ---------- синглтон на процесс ----------
_fetcher: ProxyFetcher | None = None
_init_lock = threading.Lock()


def _get_fetcher() -> ProxyFetcher:
    global _fetcher
    if _fetcher is None:
        with _init_lock:
            if _fetcher is None:
                with open(Path(__file__).parent / "proxy.txt") as f:
                    _fetcher = ProxyFetcher(f.readlines())
    return _fetcher


def fetch_html(url, headers, cookies=None):
    return _get_fetcher().fetch(url, headers, cookies)

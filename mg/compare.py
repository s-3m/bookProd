import sys, os
import threading
from concurrent.futures import ThreadPoolExecutor
import time

import requests
import schedule
import pandas.io.formats.excel
from bs4 import BeautifulSoup as bs
from fake_useragent import UserAgent
import aiohttp
import asyncio
import pandas as pd
from loguru import logger
from dotenv import load_dotenv

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from tg_sender import tg_send_files, tg_send_msg
from utils import (
    sync_fetch_request,
    give_me_sample,
    quantity_checker,
    article_adapter,
    check_religions_book,
)
from wb.wb_utils import prepare_to_daily_parse, push_stock_to_wb
from ozon.ozon_api import (
    separate_records_to_client_id,
    start_push_to_ozon,
    get_items_list,
    archive_items_stock_to_zero,
)
from ozon.ozon_utils import logger_filter

pandas.io.formats.excel.ExcelFormatter.header_style = None

BASE_URL = "https://www.dkmg.ru"
USER_AGENT = UserAgent()
MAX_WORKERS = 5
AJAX_RETRIES = 4
AJAX_TIMEOUT = (10, 15)

headers = {
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.9",
    "user-agent": USER_AGENT.random,
}
ajax_headers = {
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "ru,en;q=0.9",
    "Connection": "keep-alive",
    # 'Cookie': '_ym_uid=1720808089691784096; _ym_d=1736077150; BITRIX_SM_mguser=45ca9715-54f6-4479-869b-35e199121449; BX_USER_ID=6e50fcb9b721e584b1f4ec678c7886f1; PHPSESSID=c356f1bd469eb954d806af6ad4d5e53e',
    "Referer": "https://www.dkmg.ru/",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-origin",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 YaBrowser/25.2.0.0 Safari/537.36",
    "X-Requested-With": "XMLHttpRequest",
    "sec-ch-ua": '"Not A(Brand";v="8", "Chromium";v="132", "YaBrowser";v="25.2.0.0", "Yowser";v="2.5"',
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": '"Windows"',
}

_thread_local = threading.local()


def _get_session() -> requests.Session:
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update(ajax_headers)
        _thread_local.session = session
    return session


def _reset_session():
    session = getattr(_thread_local, "session", None)
    if session is not None:
        try:
            session.close()
        except Exception:
            pass
        _thread_local.session = None


count = 1
DEBUG = True if sys.platform.startswith("win") else False
BASE_LINUX_DIR = "/media/source/mg/every_day" if not DEBUG else "source/every_day"
logger.add(
    f"{BASE_LINUX_DIR}/error.log", format="{time} {level} {message}", level="ERROR"
)
logger.add(
    f"{BASE_LINUX_DIR}/log.json",
    level="WARNING",
    serialize=True,
    filter=logger_filter,
)
error_items_count = 0
unique_article: dict[str, tuple] = {}  # article: (stock, price)


def get_id_from_ajax(item):
    ajax_url = "https://www.dkmg.ru/ajax/ajax_search.php"
    term = (
        item["article"][:-2]
        if item["article"].endswith(".0")
        else item["article"]
    )
    params = {"term": term}

    for attempt in range(1, AJAX_RETRIES + 1):
        try:
            response = _get_session().get(
                ajax_url,
                params=params,
                timeout=AJAX_TIMEOUT,
            )
            response.raise_for_status()
            ajax_result = response.json()

            if ajax_result:
                item_id = ajax_result[0].get("value")
                if item_id and item_id != "#":
                    item["id"] = item_id.split("/")[-1].strip()
            # Сервер ответил валидным JSON (нашёл или нет) — повторять 10 раз не нужно
            return None
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            _reset_session()
            logger.warning(
                f"AJAX {type(e).__name__} ({attempt}/{AJAX_RETRIES}) | term={term}"
            )
            time.sleep(2 * attempt)
        except requests.exceptions.HTTPError as e:
            logger.warning(
                f"AJAX HTTPError ({attempt}/{AJAX_RETRIES}) | term={term} | {e}"
            )
            time.sleep(3 * attempt)
        except ValueError as e:
            logger.warning(
                f"AJAX JSON error ({attempt}/{AJAX_RETRIES}) | term={term} | {e}"
            )
            time.sleep(2 * attempt)

    return "RequestError"


def get_item_data(item):
    global count
    global error_items_count
    global unique_article

    universal_article = article_adapter(item["article"])

    try:
        if universal_article in unique_article:  # check on parse was
            item["stock"] = unique_article[universal_article][0]
            item["price"] = unique_article[universal_article][1]
            count += 1
            return
        elif item["article"] in unique_article:
            item["stock"] = unique_article[item["article"]][0]
            item["price"] = unique_article[item["article"]][1]
            count += 1
            return

        if "-" not in item["article"]:
            item["id"] = item["article"][1:]
        if not item["id"]:
            err = get_id_from_ajax(item)
            if err:
                item["stock"] = "error"
                error_items_count += 1
                count += 1
                return

        if not item["id"]:
            item["stock"] = "0"
            item["price"] = None
            count += 1
            return

        full_url = f"{BASE_URL}/tovar/{item['id']}"
        response = sync_fetch_request(full_url, headers)
        if response == "404":
            item["stock"] = "0"
            item["price"] = None
            count += 1
            return

        elif not response or response == "ReadTimeout":
            item["stock"] = "error"
            item["price"] = None
            error_items_count += 1
            count += 1
            return
        soup = bs(response, "lxml")

        book_title = soup.find("h1").text.strip()
        if check_religions_book(book_title):
            item["stock"] = "0"
            item["price"] = None
            count += 1
            return

        buy_btn = soup.find("a", class_="btn_red wish_list_btn add_to_cart")
        if not buy_btn:
            item["stock"] = "0"
            item["price"] = None
        else:
            item["stock"] = "2"

            price = (
                soup.find("div", class_="basket_prise")
                .find("div", class_="product_item_price")
                .text.strip()
                .split(".")[0]
                .replace(" ", "")
            )

            item["price"] = price

        unique_article[universal_article] = (item["stock"], item["price"])
        if "-" in item["article"]:
            unique_article[f"g{item['id']}"] = (item["stock"], item["price"])
        count += 1
    except Exception as e:
        item["stock"] = "error"
        error_items_count += 1
        logger.exception(item)
        with open(f"{BASE_LINUX_DIR}/error.txt", "a+") as file:
            file.write(f"{item['article']} --- {e}\n")
    finally:
        print(f"\rDone - {count} | Error - {error_items_count}", end="")


def get_gather_data(sample):
    global error_items_count

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        tasks = []
        for item in sample:
            task = executor.submit(get_item_data, item)
            tasks.append(task)

    if any(i["stock"] == "error" for i in sample):
        logger.info("\nStart reparse error")
        error_items_count = 0
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            reparse_tasks = []
            for item in sample:
                if item["stock"] == "error":
                    reparse_tasks.append(executor.submit(get_item_data, item))

    print()
    logger.info(f"Success parse - {count} | Not reparse - {error_items_count} errors")

    for i in sample:
        if i["stock"] == "error":
            i["stock"] = "0"


def main():
    logger.info("Start MG parsing")
    # Ozon данные
    books_in_sale = get_items_list("mg", ibra="all")
    books_in_sale = [
        i
        for i in books_in_sale
        if i["Артикул"].endswith(".0") or not i["Артикул"].startswith("a")
    ]
    sample = give_me_sample(
        BASE_LINUX_DIR, prefix="mg", merge_obj="id", ozon_in_sale=books_in_sale
    )

    # WB данные
    wb_sample = prepare_to_daily_parse("mg")

    sample.extend(wb_sample)
    get_gather_data(sample)

    checker = quantity_checker(sample)

    if checker:
        wb_items = []
        ozon_items = []
        for i in sample:
            if i.get("marketplace") == "wb":
                wb_items.append(i)
            else:
                ozon_items.append(i)

        # Push to OZON with API
        separate_records = separate_records_to_client_id(ozon_items)
        print()
        logger.info("Start push to ozon")
        start_push_to_ozon(
            separate_records, prefix="mg", warehouse_id="1020005020229570"
        )
        logger.success("Data was pushed to ozon")

        # Push to WB
        push_stock_to_wb(wb_items)
    else:
        print()
        logger.warning("Detected too many ZERO items")
        asyncio.run(tg_send_msg("'Гвардия'"))

    df_result = pd.DataFrame(sample)
    df_del = df_result.loc[df_result["stock"] == "0"][["article"]]
    del_file = f"{BASE_LINUX_DIR}/mg_del.xlsx"
    df_del.to_excel(del_file, index=False)

    df_without_del = df_result.loc[df_result["stock"] != "0"]
    stock_file = f"{BASE_LINUX_DIR}/mg_new_stock.xlsx"
    df_without_del.to_excel(stock_file, index=False)

    global count
    global error_items_count
    global unique_article
    error_items_count = 0
    count = 1
    unique_article.clear()

    time.sleep(5)
    asyncio.run(tg_send_files([stock_file, del_file], subject="Гвардия"))
    archive_items_stock_to_zero(prefix="mg")
    print(f"\n{'----------' * 5}\n")


def super_main():
    load_dotenv("../.env")
    schedule.every().day.at("09:00").do(main)
    schedule.every().day.at("20:00").do(main)

    while True:
        schedule.run_pending()
        time.sleep(1)


if __name__ == "__main__":
    start_time = time.time()
    # main()
    super_main()
    print()
    print(time.time() - start_time)

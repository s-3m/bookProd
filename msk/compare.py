import asyncio
import gzip
import pickle
import sys
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import schedule
from dotenv import load_dotenv
from loguru import logger
import pandas as pd
from pandas.io.formats import excel
from fake_useragent import UserAgent
from bs4 import BeautifulSoup as bs

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from wb.wb_utils import prepare_to_daily_parse, push_stock_to_wb
from tg_sender import tg_send_files, tg_send_msg
from utils import (
    give_me_sample,
    quantity_checker,
    article_adapter,
    check_religions_book,
)
from ozon.ozon_api import (
    separate_records_to_client_id,
    start_push_to_ozon,
    get_items_list,
)
from ozon.ozon_utils import logger_filter
from proxy_fetcher import fetch_html


DEBUG = True if sys.platform.startswith("win") else False
BASE_URL = "https://www.moscowbooks.ru/"
USER_AGENT = UserAgent()
PATH_TO_FILES = "/media/source/msk/every_day" if not DEBUG else "source/every_day"
logger.add(
    f"{PATH_TO_FILES}/error.log", format="{time} {level} {message}", level="ERROR"
)
logger.add(
    f"{PATH_TO_FILES}/log.json",
    level="WARNING",
    serialize=True,
    filter=logger_filter,
)

headers = {
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.9",
    "user-agent": USER_AGENT.random,
}

excel.ExcelFormatter.header_style = None

count = 1
error_count = 0
unique_article: dict[str, tuple] = {}  # article: (stock, price, confirmed, zero_reason)


def _is_positive_stock(stock) -> bool:
    try:
        return int(stock) > 0
    except (TypeError, ValueError):
        return False


def to_check_item(item):
    global count
    global error_count
    global unique_article

    link = ""
    try:
        universal_article = article_adapter(item["article"])

        if universal_article in unique_article:  # check on parse was
            (
                item["stock"],
                item["price"],
                item["confirmed"],
                item["_zero_reason"],
            ) = unique_article[universal_article]
            return

        link = f"{BASE_URL}/book/{universal_article[:-2]}"

        response = fetch_html(url=link, headers=headers)
        if response == "404":
            item["stock"] = "0"
            item["price"] = None
            item["confirmed"] = True
            item["_zero_reason"] = "404"
            unique_article[universal_article] = (
                item["stock"],
                item["price"],
                item["confirmed"],
                item["_zero_reason"],
            )
            return
        if not isinstance(response, str):
            item["stock"] = "error"
            item["confirmed"] = False
            item["_zero_reason"] = "proxy_error"
            error_count += 1
            return

        soup = bs(response, "lxml")
        script_index = 1

        h1 = soup.find("h1")
        if not h1 and "window.MbPageInfo =" not in response:
            title_tag = soup.find("title")
            page_title = title_tag.text.strip() if title_tag else "no_title"
            logger.warning(
                f"Не карточка книги (200 OK) | title={page_title!r} | len={len(response)} | {link}"
            )
            item["stock"] = "error"
            item["confirmed"] = False
            item["_zero_reason"] = "bad_html"
            error_count += 1
            return

        if not soup.find("div", class_="book__buy"):
            item["stock"] = "0"
            item["price"] = None
            item["confirmed"] = True
            item["_zero_reason"] = "no_book_buy"
            unique_article[universal_article] = (
                item["stock"],
                item["price"],
                item["confirmed"],
                item["_zero_reason"],
            )
            return

        book_title = h1.text.strip() if h1 else ""
        if check_religions_book(book_title):
            item["stock"] = "0"
            item["price"] = None
            item["confirmed"] = True
            item["_zero_reason"] = "religion"
            unique_article[universal_article] = (
                item["stock"],
                item["price"],
                item["confirmed"],
                item["_zero_reason"],
            )
            return

        need_element = soup.find_all("script")
        for index, i in enumerate(need_element):
            if "window.MbPageInfo =" in i.text:
                script_index = index
                break
        a = (
            need_element[script_index]
            .text.split("MbPageInfo = ")[1]
            .replace("false", "False")
            .replace("true", "True")
        )
        need_data_dict = eval(a[:-1])["Products"][0]
        stock = need_data_dict["Stock"]
        status_in_stock = soup.find("span", class_="instock1")
        zero_reason = None
        if stock == 9999:
            item["stock"] = "0"
            zero_reason = "stock_9999"
        elif not status_in_stock:
            item["stock"] = "0"
            zero_reason = "no_instock1"
        elif stock == 9999999:
            item["stock"] = "1"
        else:
            item["stock"] = stock

        price = soup.find("div", class_="book__price")
        if price:
            price = price.text.strip().replace("\xa0", "")
            item["price"] = price
            if int(price) >= 40_000:
                item["stock"] = "0"
                zero_reason = "price_40k"
        else:
            item["price"] = None

        item["confirmed"] = True
        item["_zero_reason"] = zero_reason
        unique_article[universal_article] = (
            item["stock"],
            item["price"],
            item["confirmed"],
            item["_zero_reason"],
        )

    except Exception as e:
        item["stock"] = "error"
        item["confirmed"] = False
        item["_zero_reason"] = "parse_exception"
        error_count += 1
        logger.exception(f"ERROR with {link}")
    finally:
        count += 1
        print(f"\r{count} | Error book - {error_count}", end="")


async def get_compare():
    # ozon sample

    books_in_sale = get_items_list("msk", ibra="all")
    sample = give_me_sample(
        base_dir=PATH_TO_FILES,
        prefix="msk",
        without_merge=True,
        ozon_in_sale=books_in_sale,
    )

    # Забираем книги, которые есть в других магазинах из файла (раскомментировать, если когда-то будут)
    # with gzip.open(f"{Path(__file__).parent.parent}/msk_books.pkl.gz", "rb") as f:
    #     msk_books = pickle.load(f)
    # sample.extend(msk_books)

    # wb sample
    wb_sample = prepare_to_daily_parse(prefix="msk")
    sample.extend(wb_sample)

    with ThreadPoolExecutor(max_workers=8) as executor:
        for item in sample:
            executor.submit(to_check_item, item)

    print()  # empty print for clear info visualization
    logger.warning("Start reparse error")

    with ThreadPoolExecutor(max_workers=8) as executor:
        for item in sample:
            if item["stock"] == "error":
                executor.submit(to_check_item, item)
    global count
    global unique_article
    global error_count
    count = 1
    error_count = 0
    unique_article.clear()

    zero_reasons: Counter = Counter()
    for item in sample:
        if item["stock"] == "error" or item["stock"] == "" or item["stock"] is None:
            item["stock"] = "0"
            item["price"] = None
            item["confirmed"] = False
            if not item.get("_zero_reason"):
                item["_zero_reason"] = "proxy_error"
        if str(item["stock"]) == "0":
            zero_reasons[item.get("_zero_reason") or "other"] += 1

    checker = quantity_checker(sample)
    if checker:
        items_to_push = sample
    else:
        logger.warning(
            "Detected too many ZERO items — pushing only positive and confirmed zero stocks"
        )
        await tg_send_msg(
            "'Москва' (частичный пуш: положительные + подтверждённые нули)"
        )
        items_to_push = [
            i
            for i in sample
            if _is_positive_stock(i["stock"]) or i.get("confirmed", False)
        ]

    # Убираем служебные флаги, чтобы не попали в API или Excel
    for item in sample:
        item.pop("confirmed", None)
        item.pop("_zero_reason", None)

    wb_items = []
    msk_ozon_items = []
    # chit_msk_ozon_items = []
    for i in items_to_push:
        if i.get("marketplace") == "wb":
            wb_items.append(i)
        # elif "link" in i.keys():
        #     chit_msk_ozon_items.append(i)
        else:
            msk_ozon_items.append(i)

    # Push to OZON with API
    if msk_ozon_items:
        separate_records = separate_records_to_client_id(msk_ozon_items)
        # msk_in_chit_gor_separate_records = separate_records_to_client_id(
        #     chit_msk_ozon_items
        # )
        logger.info(f"Start push to ozon ({len(msk_ozon_items)} items)")
        start_push_to_ozon(separate_records, prefix="msk")
        # start_push_to_ozon(msk_in_chit_gor_separate_records, prefix="chit_gor")
        logger.success("Data was pushed to ozon")

    # Push to WB with API
    # for i in wb_items:
    #     if i["stock"] in ("1", "0", 1, 0):
    #         i["stock"] = 0
    if wb_items:
        logger.info(f"Start push to wb ({len(wb_items)} items)")
        push_stock_to_wb(wb_items)

    # TG send
    logger.info("Preparing files for sending")
    df_result = pd.DataFrame(sample)
    df_without_del = df_result.loc[df_result["stock"] != "0"]
    without_del_path = f"{PATH_TO_FILES}/msk_new_stock.xlsx"
    df_without_del.to_excel(without_del_path, index=False)

    df_del = df_result.loc[df_result["stock"] == "0"][["article"]]
    del_path = f"{PATH_TO_FILES}/msk_del.xlsx"
    df_del.to_excel(del_path, index=False)

    logger.info("Start sending files")
    await tg_send_files([without_del_path, del_path], subject="Москва")

    # archive_items_stock_to_zero(prefix="msk")
    reasons_summary = ", ".join(
        f"{k}={zero_reasons.get(k, 0)}"
        for k in (
            "404",
            "no_book_buy",
            "no_instock1",
            "stock_9999",
            "religion",
            "price_40k",
            "bad_html",
            "proxy_error",
            "parse_exception",
        )
    )
    logger.info(
        f"Нули по причинам (всего {sum(zero_reasons.values())}): {reasons_summary}"
    )
    print(f"\n{'----------' * 5}\n")


def main():
    load_dotenv("../.env")
    logger.info("Start parsing Moscow")
    asyncio.run(get_compare())


def super_main():
    # schedule.every().day.at("12:00").do(main)
    schedule.every().day.at("00:00").do(main)

    while True:
        schedule.run_pending()
        time.sleep(1)


if __name__ == "__main__":
    super_main()

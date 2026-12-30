import time
from typing import Any, Literal

import requests
from loguru import logger


class Wildberries:
    def __init__(self, api_token):
        self.headers = {
            "Authorization": f"{api_token}",
            "Content-Type": "application/json",
        }

    def _request_with_retry(
        self, endpoint, body, max_retries=5, method: Literal["GET", "POST"] = "POST"
    ):
        last_exception = None

        for attempt in range(max_retries):
            try:
                if method == "POST":
                    response = requests.post(
                        endpoint,
                        headers=self.headers,
                        json=body,
                        timeout=(10, 30),  # (connect_timeout, read_timeout)
                    )
                elif method == "GET":
                    response = requests.get(
                        endpoint,
                        headers=self.headers,
                        params=body,
                        timeout=(10, 30),
                    )

                try:
                    data = response.json()
                except ValueError:
                    data = {"error": True, "raw_text": response.text[:500]}

                if response.status_code == 200 and not data.get("error"):
                    return data

                wait = min(2**attempt, 30)
                print(
                    f"WB API error (попытка {attempt + 1}/{max_retries}): "
                    f"status={response.status_code}, body={data}. Ретрай через {wait}с"
                )

            except requests.exceptions.RequestException as e:
                last_exception = e
                wait = min(2**attempt, 30)
                print(
                    f"WB API connection error (попытка {attempt + 1}/{max_retries}): "
                    f"{type(e).__name__}: {e}. Ретрай через {wait}с"
                )

            time.sleep(wait)

        if last_exception:
            raise RuntimeError(
                f"Не удалось получить список карточек после {max_retries} попыток"
            ) from last_exception

        raise RuntimeError(
            f"Не удалось получить список карточек после {max_retries} попыток"
        )

    def get_items_list(self) -> list[dict[str, Any]]:
        endpoint = "https://content-api.wildberries.ru/content/v2/get/cards/list"
        result = []
        body = {
            "settings": {
                "sort": {"ascending": True},
                "filter": {
                    "withPhoto": -1,
                    "allowedCategoriesOnly": False,
                },
                "cursor": {"limit": 100},
            }
        }

        while True:
            raw_list = self._request_with_retry(endpoint, body)
            result.extend(raw_list["cards"])

            if raw_list["cursor"]["total"] < 100:
                break

            body["settings"]["cursor"]["updatedAt"] = raw_list["cursor"]["updatedAt"]
            body["settings"]["cursor"]["nmID"] = raw_list["cursor"]["nmID"]
            time.sleep(0.8)

        return result

    def get_trash_items_list(self) -> list[dict[str, Any]]:
        endpoint = "https://content-api.wildberries.ru/content/v2/get/cards/trash"
        result = []
        limit = 100
        body = {
            "settings": {
                "sort": {"ascending": True},
                "filter": {
                    "textSearch": "",
                },
                "cursor": {"limit": limit},
            }
        }

        while True:
            raw_list = self._request_with_retry(endpoint, body)
            cards = raw_list.get("cards") or []
            result.extend(cards)

            cursor = raw_list.get("cursor") or {}
            total = cursor.get("total", 0)
            if total < limit or not cards:
                break

            body["settings"]["cursor"]["trashedAt"] = cursor["trashedAt"]
            body["settings"]["cursor"]["nmID"] = cursor["nmID"]
            time.sleep(0.8)

        return result

    def get_items_list_with_prices(
        self, article: str | None = None
    ) -> list[dict[str, Any]]:
        """
        Метод возвращает информацию о товарах: цены, валюту, общие скидки.
        Чтобы получить информацию обо всех товарах продавца, не указывая артикулы, установите limit=1000,
        в параметре offset установите смещение по количеству записей.
        Количество нужно рассчитать по формуле: offset плюс limit из предыдущего запроса.
        Повторяйте запрос, пока вы не получите ответ с пустым массивом.
        :param article: Артикул товара ВБ, если он не указан, тогда возвращаются все товары
        :return: список из словарей с товарами
        """
        endpoint = (
            "https://discounts-prices-api.wildberries.ru/api/v2/list/goods/filter"
        )
        result = []
        if article is None:

            body = {
                "limit": 1000,
                "offset": 0,
            }

            while True:
                response = self._request_with_retry(
                    endpoint=endpoint, body=body, method="GET"
                )
                time.sleep(0.8)
                if response["data"]["listGoods"] == []:
                    break
                result.extend(response["data"]["listGoods"])
                body["offset"] += 1000
                logger.info(f"Получено карточек - {len(result)}")
        else:
            body = {
                "limit": 1,
                "offset": 0,
                "filterNmID": article,
            }
            response = self._request_with_retry(endpoint=endpoint, body=body)
            result.extend(response["data"]["listGoods"])

        logger.info(f"----> Всего карточек собрано - {len(result)}")
        return result

    def update_cards(self, items_list: list[dict[str, Any]]) -> None:
        for i in range(0, len(items_list), 500):
            body = items_list[i : i + 500]
            try:
                time.sleep(10)
                response = requests.post(
                    "https://content-api.wildberries.ru/content/v2/cards/update",
                    headers=self.headers,
                    json=body,
                )
                if response.status_code != 200:
                    logger.warning(response.json())
            except Exception as e:
                logger.exception(e)
                continue

    def update_price(self, items_list: list[dict[str, Any]]) -> None:
        """
        :param items_list: [{"nmID": 1234567, "price": 123},]
        :return:
        """
        success_count = 0
        for i in range(0, len(items_list), 1000):
            body = {"data": items_list[i : i + 1000]}
            try:
                response = requests.post(
                    "https://discounts-prices-api.wildberries.ru/api/v2/upload/task",
                    headers=self.headers,
                    json=body,
                    timeout=30,
                )
                if response.status_code != 200:
                    logger.warning(response.text)
                    continue
                success_count += 1000
                logger.info(f"Обновлено {success_count}")
            finally:
                time.sleep(1)

    def update_stocks(self, array_of_items: list[dict[str, str]] = None):
        body_data = [
            {"chrtId": int(i["chrtID"]), "amount": int(i["stock"] or 0)}
            for i in array_of_items
        ]
        shop = array_of_items[0].get("shop")

        warehouses = self.get_warehouses()
        if len(warehouses) > 1:
            warehouse_id = [wrh for wrh in warehouses if wrh["name"] == "КНИГИ"][0][
                "id"
            ]
        else:
            warehouse_id = warehouses[0]["id"]
        session = requests.Session()

        for i in range(0, len(body_data), 1000):
            body = {"stocks": body_data[i : i + 1000]}
            for request in range(5):
                try:
                    time.sleep(1)
                    response = session.put(
                        f"https://marketplace-api.wildberries.ru/api/v3/stocks/{warehouse_id}",
                        headers=self.headers,
                        json=body,
                    )
                    if response.status_code == 204:
                        break
                    if response.status_code == 429:
                        time.sleep(5)
                        continue

                    logger.warning(
                        f"Ошибка обновления остатков WB - {response.json()} | seller - {shop}"
                    )
                    break

                except Exception as e:
                    logger.exception(e)
                    time.sleep(5)

    def get_warehouses(self):
        response = requests.get(
            "https://marketplace-api.wildberries.ru/api/v3/warehouses",
            headers=self.headers,
        )
        result = response.json()
        return result

    def get_items_stocks(self):
        response = requests.post(
            "https://marketplace-api.wildberries.ru/api/v3/stocks/1658946",
            headers=self.headers,
            json={"chrtIds": []},
        )
        result = response.json()
        return result

    def delete_items(self, items_list: list[str | int]) -> None:
        """
        :param items_list: Список из артикулов WB
        :return:
        """
        for i in range(0, len(items_list), 1000):
            body = {"nmIDs": items_list[i : i + 1000]}
            response = requests.post(
                "https://content-api.wildberries.ru/content/v2/cards/delete/trash",
                headers=self.headers,
                json=body,
                timeout=30,
            )
            time.sleep(1)
            if response.status_code != 200:
                logger.warning(response.text)
            else:
                logger.success(response.text)

    def delete_stock(self, items_list: list[str | int]) -> None:
        warehouse = self.get_warehouses()[0].get("id")
        for i in range(0, len(items_list), 1000):
            body = {"nmIDs": items_list[i : i + 1000]}
            response = requests.delete(
                f"https://marketplace-api.wildberries.ru/api/v3/stocks/{warehouse}",
                headers=self.headers,
                json=body,
                timeout=30,
            )
            time.sleep(8)
            if response.status_code != 204:
                logger.warning(response.text)
            else:
                logger.success(response.text)

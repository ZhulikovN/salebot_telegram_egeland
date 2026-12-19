"""Клиент для работы с Salebot API."""
import asyncio
import json
import logging
from typing import Any

import aiohttp

from app.settings import settings

logger = logging.getLogger(__name__)


class RetryableSalebotError(aiohttp.ClientError):
    """Временная ошибка Salebot (502/503/504) — запрос можно повторить."""
    pass


# Временные сбои при отправке в Salebot, при которых сообщение нужно повторить,
# а не выбрасывать:
#  - RetryableSalebotError: 5xx и 400 "ERROR" от Salebot;
#  - TimeoutError, ClientConnectorError: нет ответа / не удалось подключиться;
#  - ServerDisconnectedError, ClientOSError, ClientPayloadError: соединение закрыто /
#    сброшено (Errno 104) / ответ оборван (TransferEncodingError).
# Обрыв тела ответа после уже полученного статуса обрабатывается отдельно в
# send_message: 2xx считается успехом (без повтора, чтобы не было дубля),
# 4xx/5xx повторяется. Остальные обрывы (до статуса) могли дойти до Salebot, так что
# при повторе возможен дубль сообщения у клиента. Это сознательный выбор:
# дубль лучше потери.
_SALEBOT_TRANSIENT_ERRORS = (
    RetryableSalebotError,
    asyncio.TimeoutError,
    aiohttp.ClientConnectorError,
    aiohttp.ClientPayloadError,
    aiohttp.ServerDisconnectedError,
    aiohttp.ClientOSError,
)


class SalebotClient:
    """Клиент для отправки сообщений через Salebot API."""

    def __init__(self) -> None:
        """Инициализация клиента Salebot."""
        self.base_url = settings.salebot_api_url
        self.project_id = settings.SALEBOT_PROJECT_ID

    async def send_message(
        self,
        client_id: int,
        message: str,
        attachment_url: str | None = None,
        attachment_type: str | None = None,
        retry: int = 3,
    ) -> dict[str, Any]:
        """
        Отправить сообщение клиенту через Salebot API.

        POST https://chatter.salebot.pro/api/{API_KEY}/message

        Body:
        {
            "client_id": "836058546",
            "project_id": 424757,
            "message": "Текст сообщения",
            "attachment_url": "https://...",   # опционально
            "attachment_type": "image/audio/video/file"  # обязателен если передан attachment_url
        }

        Salebot периодически отдаёт 502/503/504 — это временные сбои на их
        стороне. Без ретрая такое сообщение терялось бы безвозвратно, поэтому
        эти ошибки повторяем с экспоненциальной задержкой. Таймауты (asyncio.TimeoutError)
        и ошибки установки соединения (aiohttp.ClientConnectorError — включая TLS/SSL,
        например самоподписанный сертификат от DDoS-Guard перед chatter.salebot.pro,
        и DNS/TCP-connect) также считаются временными и ретраятся: на этом этапе
        тело запроса ещё не отправлено, поэтому Salebot ничего не получает и повтор
        не может привести к задвоению сообщения на их стороне. Если все внутренние
        попытки исчерпаны — ошибка пробрасывается как RetryableSalebotError, чтобы
        воркер (worker.py) поставил сообщение на внешний requeue (до 5 раундов с
        паузой 30 сек), а не терял его молча. Ошибки вида 4xx с содержательным ответом
        от Salebot (например 404 client_not_found) не ретраим — они не временные,
        повтор их не исправит.

        Args:
            client_id: salebot_client_id из БД (это client.id из webhook, НЕ platform_id!)
            message: текст сообщения (необязателен если передан attachment_url)
            attachment_url: URL медиафайла (опционально)
            attachment_type: тип вложения — image, audio, video, file (обязателен если передан attachment_url)
            retry: количество попыток при временных ошибках (502/503/504)

        Returns:
            Ответ от Salebot API

        Raises:
            aiohttp.ClientError: При ошибке запроса после всех попыток
        """
        if attachment_url:
            logger.info(
                "Sending media to Salebot: client_id=%s, type=%s, url=%s",
                client_id,
                attachment_type,
                attachment_url,
            )
        else:
            logger.info("Sending message to Salebot: client_id=%s", client_id)

        url = f"{self.base_url}/message"

        payload: dict[str, Any] = {
            "client_id": str(client_id),
            "project_id": self.project_id,
            "message": message,
        }

        if attachment_url and attachment_type:
            payload["attachment_url"] = attachment_url
            payload["attachment_type"] = attachment_type

        last_error: Exception | None = None

        for attempt in range(retry):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        url, json=payload, timeout=aiohttp.ClientTimeout(total=30)
                    ) as response:
                        try:
                            text = await response.text()
                        except (
                            aiohttp.ClientPayloadError,
                            aiohttp.ServerDisconnectedError,
                            aiohttp.ClientOSError,
                        ) as body_error:
                            # Статус ответа уже получен, оборвалось только тело.
                            if response.status < 400:
                                # 2xx: Salebot принял сообщение. Повтор дал бы дубль
                                # у клиента, поэтому считаем отправку успешной.
                                logger.warning(
                                    "Salebot accepted message (status %s) but response "
                                    "body was cut off, not retrying: client_id=%s, %r",
                                    response.status,
                                    client_id,
                                    body_error,
                                )
                                return {"status": "ok", "response": ""}
                            # 4xx/5xx: сообщение не принято, тело потеряно — повторяем.
                            raise RetryableSalebotError(
                                f"Salebot API error {response.status}: "
                                f"response body cut off ({body_error!r})"
                            ) from body_error

                        if response.status >= 500:
                            raise RetryableSalebotError(
                                f"Salebot API error {response.status}: {text[:200]}"
                            )

                        # 400 с голым телом "ERROR" (без описания причины) наблюдается
                        # как временное/непонятное состояние на стороне Salebot: один и тот
                        # же client_id может через некоторое время снова начать принимать
                        # сообщения без каких-либо изменений с нашей стороны. Причину они
                        # не объясняют, поэтому даём шанс на повтор вместо немедленного
                        # безвозвратного дропа. Остальные 4xx с содержательным телом
                        # (реальная ошибка валидации запроса) по-прежнему не повторяем.
                        if response.status == 400 and text.strip() == "ERROR":
                            raise RetryableSalebotError(
                                f"Salebot API error {response.status}: {text[:200]}"
                            )

                        if response.status >= 400:
                            logger.error("Salebot API error %s: %s", response.status, text)
                            raise aiohttp.ClientError(
                                f"Salebot API error {response.status}: {text}"
                            )

                        logger.info("Message sent to Salebot: %s", response.status)
                        logger.info("Salebot response body: %s", text)

                        try:
                            return json.loads(text)
                        except json.JSONDecodeError:
                            return {"status": "ok", "response": text}

            except _SALEBOT_TRANSIENT_ERRORS as e:
                # aiohttp.ClientConnectorError (включая ClientConnectorCertificateError,
                # ClientConnectorSSLError, ошибки DNS/TCP-connect) возникает на этапе
                # установки соединения — до отправки тела запроса. Salebot в этот
                # момент ничего не получает, поэтому повтор не может привести к
                # задвоению сообщения на их стороне. Наблюдалось на практике как
                # кратковременные (минуты-часы) сбои DDoS-Guard перед chatter.salebot.pro
                # с самоподписанным сертификатом — без ретрая такие сообщения
                # терялись безвозвратно после одной единственной попытки.
                last_error = e
                logger.error(
                    "Salebot temporary error sending message (attempt %d/%d): client_id=%s, %s",
                    attempt + 1,
                    retry,
                    client_id,
                    e,
                )
                if attempt < retry - 1:
                    delay = 2**attempt
                    logger.info("Retrying Salebot send in %d seconds...", delay)
                    await asyncio.sleep(delay)
                    continue
                logger.error(
                    "All %d retry attempts to Salebot failed: client_id=%s", retry, client_id
                )
                # После исчерпания внутренних попыток пробрасываем как
                # RetryableSalebotError, чтобы worker.py поймал её в своём
                # except RetryableSalebotError и поставил сообщение в requeue
                # (до 5 раундов с паузой 30 сек), а не потерял молча. Без этого
                # asyncio.TimeoutError/ClientConnectorError пробросились бы как
                # есть и не попали бы под внешний requeue (RetryableSalebotError
                # пробрасываем как есть — она уже нужного типа).
                if isinstance(e, RetryableSalebotError):
                    raise
                raise RetryableSalebotError(str(e)) from e
            except Exception as e:
                logger.error("Error sending message to Salebot (non-retryable): %s", e)
                raise

        if last_error:
            raise last_error
        return {}

    async def get_history(self, client_id: int) -> dict[str, Any]:
        """
        Получить историю сообщений клиента из Salebot.

        GET https://chatter.salebot.pro/api/{API_KEY}/get_history?client_id={CLIENT_ID}

        Args:
            client_id: salebot_client_id (это client.id из webhook)

        Returns:
            Словарь с историей сообщений:
            {
                "messages": [
                    {
                        "text": "...",
                        "sender": "client" | "manager",
                        "timestamp": 1234567890,
                        "client_name": "...",
                        "username": "..."
                    },
                    ...
                ]
            }

        Raises:
            aiohttp.ClientError: При ошибке запроса
        """
        logger.info("Getting Salebot history: client_id=%s", client_id)

        url = f"{self.base_url}/get_history"
        params = {"client_id": client_id}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    url, params=params, timeout=aiohttp.ClientTimeout(total=30)
                ) as response:
                    text = await response.text()

                    if response.status >= 400:
                        logger.error("Salebot API error %s: %s", response.status, text)
                        raise aiohttp.ClientError(
                            f"Salebot API error {response.status}: {text}"
                        )

                    logger.info("Salebot history received: %s", response.status)
                    logger.debug("Salebot response: %s", text[:200])

                    try:
                        import json
                        result = json.loads(text)
                        return result
                    except json.JSONDecodeError:
                        return {"error": "Invalid JSON response", "raw": text}

        except Exception as e:
            logger.error("Error getting Salebot history: %s", e)
            raise

    async def load_client(self, platform_id: int, group_id: str) -> dict[str, Any]:
        """
        Загрузить клиента из Salebot по platform_id (Telegram ID).

        POST https://chatter.salebot.pro/api/{API_KEY}/load_clients

        Body:
        [
            {
                "platform_id": 6253651200,
                "group_id": "ElAuthBot",
                "client_type": 1
            }
        ]

        Args:
            platform_id: Telegram ID клиента
            group_id: Название бота (bot_name)

        Returns:
            Словарь с данными клиента:
            {
                "status": "success",
                "items": [
                    {
                        "platform_id": 6253651200,
                        "group_id": "ElAuthBot",
                        "client_type": 1,
                        "status": "success",
                        "id": 836058546  # salebot_client_id
                    }
                ]
            }

        Raises:
            aiohttp.ClientError: При ошибке запроса
        """
        logger.info("Loading Salebot client: platform_id=%s, group_id=%s", platform_id, group_id)

        url = f"{self.base_url}/load_clients"
        payload = [
            {
                "platform_id": platform_id,
                "group_id": group_id,
                "client_type": 1,  # 1 = Telegram
            }
        ]

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    url, json=payload, timeout=aiohttp.ClientTimeout(total=30)
                ) as response:
                    text = await response.text()

                    if response.status >= 400:
                        logger.error("Salebot API error %s: %s", response.status, text)
                        raise aiohttp.ClientError(
                            f"Salebot API error {response.status}: {text}"
                        )

                    logger.info("Salebot client loaded: %s", response.status)
                    logger.debug("Salebot response: %s", text)

                    try:
                        import json
                        result = json.loads(text)
                        return result
                    except json.JSONDecodeError:
                        return {"error": "Invalid JSON response", "raw": text}

        except Exception as e:
            logger.error("Error loading Salebot client: %s", e)
            raise

    async def get_variables(self, client_id: int) -> dict[str, Any]:
        """
        Получить текущие переменные клиента из Salebot.

        GET https://chatter.salebot.pro/api/{API_KEY}/get_variables?client_id={CLIENT_ID}

        Возвращает актуальный снимок переменных на момент запроса (в отличие от
        данных вебхука, которые фиксируют состояние на момент входящего сообщения).
        Используется для дозаполнения UTM-меток, которые Salebot мог выставить
        позже первого сообщения.

        Требует у API-ключа право "Разрешение на чтение информации о клиентах".

        Args:
            client_id: salebot_client_id (client.id из вебхука, НЕ platform_id!)

        Returns:
            Словарь переменных клиента (плоский JSON, ключи — имена переменных)

        Raises:
            aiohttp.ClientError: При ошибке запроса
        """
        logger.debug("Getting Salebot variables: client_id=%s", client_id)

        url = f"{self.base_url}/get_variables"
        params = {"client_id": client_id}

        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    url, params=params, timeout=aiohttp.ClientTimeout(total=15)
                ) as response:
                    text = await response.text()

                    if response.status >= 400:
                        logger.warning(
                            "Salebot get_variables error %s: %s", response.status, text[:200]
                        )
                        raise aiohttp.ClientError(
                            f"Salebot API error {response.status}: {text}"
                        )

                    try:
                        return json.loads(text)
                    except json.JSONDecodeError:
                        logger.warning("Salebot get_variables returned non-JSON: %s", text[:200])
                        return {}

        except Exception as e:
            logger.warning("Error getting Salebot variables (client_id=%s): %s", client_id, e)
            raise

    async def save_variables(
        self,
        client_id: int,
        variables: dict[str, str],
        retry: int = 3,
    ) -> None:
        """
        Сохранить переменные в профиль клиента Salebot.

        POST https://chatter.salebot.pro/api/{API_KEY}/save_variables
        Body: {"client_id": 12345, "variables": {"amo_lead_id": "40547727"}}

        Best-effort: после всех попыток ошибка только логируется как warning,
        исключение наружу не поднимается — не прерывает основной поток.

        Salebot периодически отдаёт 502/503/504 на этом эндпоинте — это
        временные сбои на их стороне, а не ошибка формата запроса (проверено
        отдельным изолированным тестом 16.10.2026: тот же самый запрос с тем
        же телом, повторённый сразу после прод-502, отрабатывает нормально).
        Поэтому, как и в send_message(), повторяем такие ошибки с
        экспоненциальной задержкой — без ретрая запись amo_lead_id терялась
        бы безвозвратно при каждом временном сбое на их стороне.

        Args:
            client_id: salebot_client_id (client.id из webhook, НЕ platform_id!)
            variables: словарь переменных для сохранения
            retry: количество попыток при временных ошибках (502/503/504)
        """
        logger.info("Saving Salebot variables: client_id=%s, keys=%s", client_id, list(variables))

        url = f"{self.base_url}/save_variables"
        payload = {
            "client_id": client_id,
            "variables": variables,
        }

        for attempt in range(retry):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        url, json=payload, timeout=aiohttp.ClientTimeout(total=15)
                    ) as response:
                        text = await response.text()

                        if response.status >= 500:
                            raise RetryableSalebotError(
                                f"Salebot save_variables error {response.status}: {text[:200]}"
                            )

                        # 400 с голым телом "ERROR" (без описания причины) — то же
                        # непонятное состояние на стороне Salebot, что и в send_message():
                        # через некоторое время тот же запрос может пройти. Даём шанс на
                        # повтор вместо немедленного отказа. Остальные 4xx с содержательным
                        # телом (реальная ошибка запроса) по-прежнему не повторяем.
                        if response.status == 400 and text.strip() == "ERROR":
                            raise RetryableSalebotError(
                                f"Salebot save_variables error {response.status}: {text[:200]}"
                            )

                        if response.status >= 400:
                            logger.warning(
                                "Salebot save_variables error %s: client_id=%s, "
                                "variables=%s, %s",
                                response.status,
                                client_id,
                                variables,
                                text,
                            )
                            return

                        logger.info("Salebot variables saved: %s", response.status)
                        return

            except (RetryableSalebotError, asyncio.TimeoutError) as e:
                logger.warning(
                    "Salebot save_variables temporary error (attempt %d/%d): client_id=%s, %s",
                    attempt + 1,
                    retry,
                    client_id,
                    e,
                )
                if attempt < retry - 1:
                    delay = 2**attempt
                    await asyncio.sleep(delay)
                    continue
                # variables в логе — чтобы можно было найти клиента и сделку и
                # поправить значение в Salebot вручную (например, amo_lead_id
                # для ссылки на оплату).
                logger.warning(
                    "Error saving Salebot variables (non-critical, all %d attempts failed): "
                    "client_id=%s, variables=%s, %s",
                    retry,
                    client_id,
                    variables,
                    e,
                )
                return
            except Exception as e:
                logger.warning("Error saving Salebot variables (non-critical): %s", e)
                return

    async def close(self) -> None:
        """Закрыть соединения (для совместимости, SalebotClient не держит постоянных соединений)."""
        pass

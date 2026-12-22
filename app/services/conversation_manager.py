"""Менеджер диалогов Salebot ↔ amoCRM."""
import asyncio
import logging
import time
from datetime import datetime
from uuid import uuid4

import aiohttp

from app.config.bot_routing import (
    EL_OGE_DIAGNOSTIKA_CONSULT_PIPELINE_ID,
    EL_OGE_DIAGNOSTIKA_CONSULT_STATUS_ID,
    SALEBOT_PRO_TAG_ID,
    get_bot_config,
)
from app.services.partner_notify import notify_lead_created
from app.db.storage import Conversation, get_conversation_storage
from app.services.amocrm_client import (
    AmoCRMClient,
    LeadNotFoundError,
    RateLimitAmoCRMError,
    RetryableAmoCRMError,
)
from app.services.amojo_client import AmojoClient, AmojoNotFoundError
from app.services.media_proxy import download_and_proxy, download_media_bytes
from app.services.salebot_client import SalebotClient
from app.services.telegram_relay_client import (
    CAPTION_LIMIT,
    TelegramRelayClient,
    TelegramSendError,
    supports_media_type,
)
from app.settings import settings
from app.utils.redis_connection import get_redis

logger = logging.getLogger(__name__)

# Кэш входных блоков (приветствий) по ботам: bot_name -> (время загрузки, {block_id}).
# ConversationManager создаётся заново на каждую пачку сообщений, поэтому кэш
# живёт на уровне процесса. Нужен, чтобы не считать статистику в БД на каждое
# сообщение бота.
_ENTRY_BLOCKS_CACHE_TTL_SEC = 300
_entry_blocks_cache: dict[str, tuple[float, set[int]]] = {}

# amoCRM иногда присылает видео (например .mov) с message_type="file" вместо
# "video" — тогда relay пробует только sendDocument и клиент получает видео
# файлом без превью. Если расширение явно видео — переопределяем тип, чтобы
# сначала пробовался sendVideo.
_VIDEO_EXTENSIONS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".m4v", ".3gp"}

# Поиск сделки-наследника после слияния NOVA (_resolve_lead_after_merge):
# всего 3 попытки (первая + 2 повтора) с паузой 2 с — максимум +4 с ожидания,
# и только если поиск вернул пустой результат.
_RESOLVE_LEAD_SEARCH_ATTEMPTS = 3
_RESOLVE_LEAD_SEARCH_DELAY_SEC = 2.0


def _is_valid_media_url(value: str) -> bool:
    """
    Проверить, что значение похоже на настоящую ссылку на файл.

    Salebot иногда кладёт в attachments не ссылку, а текстовую заглушку
    (например "File is too big", если клиентский файл превысил лимит
    размера самого Salebot) — такие значения нельзя пересылать в amojo как
    media_url, amojo их отвергает с ошибкой валидации.
    """
    return isinstance(value, str) and value.startswith(("http://", "https://"))



class ConversationManager:
    """
    Менеджер для управления диалогами между Salebot и amoCRM.

    При первом сообщении клиента:
    - Ищет или создаёт контакт в AMO
    - Проверяет дубль сделки в текущей воронке
    - Создаёт сделку если дубля нет
    - Создаёт чат в amojo и привязывает к контакту
    - Сохраняет маппинг в БД

    При повторных сообщениях:
    - Находит диалог в БД по (platform_id, bot_name)
    - Отправляет сообщение в уже существующий чат amojo
    """

    def __init__(self) -> None:
        """Инициализация менеджера."""
        self.storage = get_conversation_storage()
        self.amocrm = AmoCRMClient()
        self.amojo = AmojoClient()
        self.salebot = SalebotClient()

    async def handle_salebot_message(
        self,
        platform_id: str,
        bot_name: str,
        salebot_client_id: int,
        client_name: str,
        message_text: str | None,
        attachments: list | None = None,
        tg_username: str | None = None,
        utm_data: dict | None = None,
    ) -> str | None:
        """
        Обработать входящее сообщение от Salebot.

        Алгоритм:
        1. Найти диалог по (platform_id, bot_name)
        2. Если диалог есть → отправить сообщение в amojo
        3. Если диалога нет → создать контакт+сделку+чат → сохранить → отправить

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            salebot_client_id: client.id из Salebot для ответов
            client_name: Имя клиента (уже с fallback на tg_username)
            message_text: Текст сообщения
            tg_username: Telegram username (без @)

        Returns:
            conversation_id чата или None при ошибке
        """
        conversation = await self.storage.get_by_platform_id(platform_id, bot_name)

        # Извлекаем diag_start, если пользователь пришёл через deeplink
        # ?start=diag_* из диагностического бота коллеги (только el_personal_bot).
        # Проверка и перенос сделки диагностики — БЕЗУСЛОВНЫЕ, не только для
        # первого сообщения: если диалог el_personal_bot уже существовал
        # (например, старый клиент, ранее что-то писавший этому боту), но
        # клиент сейчас пришёл именно по diag-deeplink — сделку диагностики
        # всё равно нужно перенести. Раньше это было внутри "if not
        # conversation" и не срабатывало для reopen/уже существующих
        # диалогов — баг, найденный на тесте 25.09.2026 (см. лог: "Duplicate
        # lead found on reopen" без единой строки diag_start — блок просто
        # не выполнялся, потому что диалог el_personal_bot уже существовал).
        diag_start: str | None = None
        if bot_name == "el_personal_bot":
            text = (message_text or "").strip()
            # Salebot передаёт параметр start без префикса "/start",
            # например "diag_oge" или "diagoge" (зависит от версии Salebot).
            # Проверяем обе формы: со слешем и без.
            candidate = text.removeprefix("/start").strip()
            if candidate.startswith("diag"):
                diag_start = candidate

        if diag_start:
            # Клиент пришёл в el_personal_bot по deeplink из
            # el_oge_diagnostika_bot (в первый раз или повторно — не важно).
            # el_personal_bot создаст/переиспользует свою сделку в воронке
            # БОТы (тот же контакт) — и AmoCRM сам склеит её со сделкой
            # диагностики, потому что та старше и активна (выживает более
            # старая сделка, см. правило склейки, договорённость с
            # Григорием Коневым 25.09.2026). Чтобы итоговая (выжившая)
            # сделка оказалась в воронке БОТы, а не осталась в тестовой
            # воронке диагностики — переносим сделку диагностики в БОТы
            # заранее. move_lead — best-effort, сам не бросает исключений
            # при ошибке AmoCRM. Весь блок в try/except — это доп. перенос,
            # а не обязательный шаг: сбой поиска/БД здесь не должен мешать
            # созданию/доставке сообщения клиента.
            try:
                diag_conversation = await self.storage.get_by_platform_id(
                    platform_id, "el_oge_diagnostika_bot"
                )
                if diag_conversation and diag_conversation.lead_id:
                    logger.info(
                        "diag_start=%r: moving el_oge_diagnostika_bot lead %s to "
                        "БОТы pipeline (platform_id=%s)",
                        diag_start,
                        diag_conversation.lead_id,
                        platform_id,
                    )
                    await self.amocrm.move_lead(
                        lead_id=diag_conversation.lead_id,
                        pipeline_id=EL_OGE_DIAGNOSTIKA_CONSULT_PIPELINE_ID,
                        status_id=EL_OGE_DIAGNOSTIKA_CONSULT_STATUS_ID,
                    )

                    # Уведомляем партнёрскую аналитику здесь же, сразу после
                    # переноса — а не в момент создания сделки el_personal_bot.
                    # Причина: цель переноса — чтобы собственная проверка
                    # дублей el_personal_bot (check_duplicate_lead по
                    # pipeline_id=БОТы) нашла именно эту перенесённую сделку
                    # и переиспользовала её, а не создала новую. Поэтому в
                    # норме create_lead для el_personal_bot вообще не
                    # вызывается — а значит "уведомлять только при создании
                    # новой сделки" означало бы почти никогда не уведомлять,
                    # хотя diag_start успешно сработал. Проверено логами на
                    # тесте 25.09.2026: все 3 попытки нашли дубль и
                    # переиспользовали перенесённую сделку, "New lead
                    # created" для el_personal_bot не появлялось ни разу.
                    asyncio.create_task(
                        notify_lead_created(
                            tg_id=platform_id,
                            start=diag_start,
                            amo_lead_id=diag_conversation.lead_id,
                        )
                    )
                else:
                    logger.info(
                        "diag_start=%r: no el_oge_diagnostika_bot conversation with "
                        "lead_id found for platform_id=%s, nothing to move",
                        diag_start,
                        platform_id,
                    )
            except Exception as e:
                logger.warning(
                    "diag_start=%r: failed to move el_oge_diagnostika_bot lead for "
                    "platform_id=%s, continuing without it: %s",
                    diag_start,
                    platform_id,
                    e,
                )

        # current_lead — данные сделки из get_lead, переиспользуются для pipeline_triggers
        # чтобы не делать лишний GET-запрос.
        current_lead: dict | None = None

        # Если диалог найден — проверяем, что привязанная сделка ещё открыта.
        # Если сделка закрыта (142/143) или недоступна (слита/удалена через merge) —
        # удаляем запись и создаём новый диалог.
        if conversation and conversation.lead_id:
            lead = await self.amocrm.get_lead(conversation.lead_id)
            logger.info(
                "get_lead(%s) returned: status_id=%s, lead=%s",
                conversation.lead_id,
                lead.get("status_id") if lead else None,
                "None" if lead is None else "absorbed(204)" if lead == {} else "dict",
            )
            if lead is None or lead == {}:
                # None  → 404 / API-ошибка: сделка удалена или недоступна.
                # {} → 204: сделка поглощена через NOVA merge.
                # В обоих случаях переоткрываем диалог.
                reason = "absorbed (204)" if lead == {} else "not found (404/error)"
                logger.info(
                    "Lead %s %s, reopening conversation for platform_id=%s, bot=%s",
                    conversation.lead_id,
                    reason,
                    platform_id,
                    bot_name,
                )
                conversation = await self._reopen_conversation(
                    conversation=conversation,
                    platform_id=platform_id,
                    bot_name=bot_name,
                    salebot_client_id=salebot_client_id,
                    client_name=client_name,
                    tg_username=tg_username,
                    utm_data=utm_data,
                )
                # После reopen новая сделка создана в начальной воронке бота.
                # Устанавливаем current_lead чтобы pipeline_triggers могли сработать.
                if conversation:
                    bot_config_reopen = get_bot_config(bot_name)
                    current_lead = {
                        "pipeline_id": bot_config_reopen.pipeline_id,
                        "status_id": bot_config_reopen.status_id,
                    }
            else:
                closed_statuses = {settings.STATUS_SUCCESS, settings.STATUS_CLOSED}
                lead_status = lead.get("status_id")
                if lead_status is not None and lead_status in closed_statuses:
                #     # Сделка закрыта: создаём новую сделку, переиспользуем amojo-чат.
                #     logger.info(
                #         "Lead %s is closed (status=%s), reopening conversation for platform_id=%s, bot=%s",
                #         conversation.lead_id,
                #         lead_status,
                #         platform_id,
                #         bot_name,
                #     )
                #     conversation = await self._reopen_conversation(
                #         conversation=conversation,
                #         platform_id=platform_id,
                #         bot_name=bot_name,
                #         salebot_client_id=salebot_client_id,
                #         client_name=client_name,
                #         tg_username=tg_username,
                #         utm_data=utm_data,
                #     )
                # else:
                #     # status_id=None — переходное состояние AmoCRM (слияние контактов/сделок
                #     # через NOVA или другой виджет). Сделка физически существует, считаем
                #     # её открытой и доставляем сообщение без создания дубля.
                #     current_lead = lead
                #
                    # Сделка закрыта (142/143): НЕ создаём новую сделку.
                    # Доставляем сообщение в существующий amojo-чат закрытой сделки —
                    # менеджер видит новые сообщения прямо в закрытой сделке.
                    logger.info(
                        "Lead %s is closed (status=%s), delivering to existing chat: platform_id=%s, bot=%s",
                        conversation.lead_id,
                        lead_status,
                        platform_id,
                        bot_name,
                    )
                # Независимо от статуса (открытая, закрытая, status_id=None) —
                # доставляем в существующий amojo-чат без создания дубля сделки.
                current_lead = lead

        if not conversation:
            # Для ботов с create_keywords создаём сделку только при наличии ключевого слова.
            bot_config = get_bot_config(bot_name)
            if bot_config.create_keywords:
                text_lower = (message_text or "").lower()
                matched = any(kw in text_lower for kw in bot_config.create_keywords)
                if not matched:
                    logger.info(
                        "Skipping conversation creation: no required keyword in message "
                        "for bot=%s, platform_id=%s, keywords=%s, text=%r",
                        bot_name,
                        platform_id,
                        bot_config.create_keywords,
                        (message_text or "")[:60],
                    )
                    return None

            logger.info(
                "No conversation found for platform_id=%s, bot=%s — creating new",
                platform_id,
                bot_name,
            )
            # diag_start уже вычислен и обработан (перенос сделки диагностики
            # + уведомление партнёра, если нужно) выше, безусловно, сразу
            # после поиска conversation — здесь он больше не нужен.
            try:
                conversation = await self._create_new_conversation(
                    platform_id=platform_id,
                    bot_name=bot_name,
                    salebot_client_id=salebot_client_id,
                    client_name=client_name,
                    tg_username=tg_username,
                    utm_data=utm_data,
                )
            except Exception as e:
                if "duplicate key value" in str(e) or "unique constraint" in str(e).lower():
                    logger.warning("Race condition: conversation already created, fetching from DB")
                    conversation = await self.storage.get_by_platform_id(platform_id, bot_name)
                    if not conversation:
                        raise
                else:
                    raise

            if not conversation:
                logger.error(
                    "Failed to create conversation for platform_id=%s, bot=%s",
                    platform_id,
                    bot_name,
                )
                return None

            # Устанавливаем current_lead для нового диалога чтобы pipeline_triggers
            # могли сработать уже на первом сообщении (например, start=efir).
            bot_config_init = get_bot_config(bot_name)
            current_lead = {
                "pipeline_id": bot_config_init.pipeline_id,
                "status_id": bot_config_init.status_id,
            }

        # UTM backfill: ставим Redis-флаг — utm_backfill_worker подхватит при
        # следующем проходе (≤5 мин). Работает для новых и возвращающихся клиентов.
        # Ключ живёт 2 часа; значение = "salebot_client_id:contact_id" (не нужен
        # запрос в БД). contact_id передаём отдельно от lead_id, потому что при
        # NOVA-слиянии GET /leads/{lead_id} на уже сливающуюся сделку может
        # вернуть пустой _embedded.contacts (контакт отвязывается от старой
        # сделки раньше, чем сама сделка пропадает из выдачи) — а здесь, в
        # момент записи флага, conversation.contact_id гарантированно свежий
        # и верный, поэтому отдаём его сразу, не полагаясь на amoCRM позже.
        # try/except обязателен: это вспомогательная фича, сбой Redis здесь
        # не должен ронять доставку сообщения клиента (см. _notify_manager_*).
        if conversation.lead_id:
            try:
                _redis = get_redis()
                await _redis.set(
                    f"utm_check_needed:{conversation.lead_id}",
                    f"{salebot_client_id}:{conversation.contact_id}",
                    ex=2 * 3600,
                )
            except Exception as e:
                logger.warning(
                    "Failed to set utm_check_needed flag for lead=%s: %s",
                    conversation.lead_id,
                    e,
                )

        logger.info(
            "Sending message to amojo: conversation=%s",
            conversation.conversation_id,
        )

        attachments = attachments or []

        # Отфильтровываем значения, которые не похожи на настоящую ссылку
        # (например, заглушку "File is too big" от Salebot) — их даже не
        # пытаемся слать в amojo.
        valid_attachments = []
        for media_url in attachments:
            if _is_valid_media_url(media_url):
                valid_attachments.append(media_url)
            else:
                logger.warning(
                    "Skipping invalid attachment (not a URL): platform_id=%s, "
                    "conversation=%s, value=%r",
                    platform_id,
                    conversation.conversation_id,
                    media_url,
                )

        if message_text:
            conversation = await self._send_amojo_message(
                conversation=conversation,
                platform_id=platform_id,
                bot_name=bot_name,
                client_name=client_name,
                tg_username=tg_username,
                text=message_text,
            )

        for media_url in valid_attachments:
            try:
                conversation = await self._send_amojo_message(
                    conversation=conversation,
                    platform_id=platform_id,
                    bot_name=bot_name,
                    client_name=client_name,
                    tg_username=tg_username,
                    text="",
                    media_url=media_url,
                )
            except AmojoNotFoundError as e:
                # Ошибка валидации самого сообщения (например, amojo отверг
                # ссылку) — чат тут ни при чём, пересоздавать его бессмысленно.
                # Пропускаем это вложение, не роняя обработку остальных
                # сообщений батча.
                logger.error(
                    "Attachment rejected by amojo, skipping: conversation=%s, url=%s, error=%s",
                    conversation.conversation_id,
                    media_url,
                    e,
                )

        if not message_text and not attachments:
            logger.warning(
                "Empty message (no text, no attachments): platform_id=%s, conversation=%s",
                platform_id,
                conversation.conversation_id,
            )

        # Проверяем ключевые слова и ставим теги на сделку (best-effort, не блокирует)
        if message_text and conversation.lead_id:
            bot_config = get_bot_config(bot_name)
            if bot_config.keywords:
                text_lower = message_text.lower()
                for keyword, tag_id in bot_config.keywords:
                    if keyword in text_lower:
                        try:
                            await self.amocrm.add_lead_tag(
                                conversation.lead_id, tag_id, raise_on_not_found=True
                            )
                        except LeadNotFoundError:
                            fresh_lead_id = await self._resolve_lead_after_merge(
                                old_lead_id=conversation.lead_id,
                                conversation=conversation,
                                platform_id=platform_id,
                                bot_name=bot_name,
                            )
                            if fresh_lead_id:
                                await self.amocrm.add_lead_tag(fresh_lead_id, tag_id)

        # Обновляем select-поля сделки по точному совпадению текста кнопки
        if message_text and conversation.lead_id:
            bot_config = get_bot_config(bot_name)
            for trigger_text, field_id, enum_id in bot_config.field_triggers:
                if message_text == trigger_text:
                    try:
                        await self.amocrm.update_lead_enum(
                            conversation.lead_id, field_id, enum_id, raise_on_not_found=True
                        )
                    except LeadNotFoundError:
                        fresh_lead_id = await self._resolve_lead_after_merge(
                            old_lead_id=conversation.lead_id,
                            conversation=conversation,
                            platform_id=platform_id,
                            bot_name=bot_name,
                        )
                        if fresh_lead_id:
                            await self.amocrm.update_lead_enum(fresh_lead_id, field_id, enum_id)

        # Перемещаем сделку в другую воронку по тексту кнопки (только один раз).
        # Используем current_lead из уже сделанного get_lead — без лишнего GET-запроса.
        if message_text and current_lead and conversation and conversation.lead_id:
            bot_config = get_bot_config(bot_name)
            for trigger_text, target_pipeline_id, target_status_id in bot_config.pipeline_triggers:
                if message_text == trigger_text:
                    current_pipeline_id = current_lead.get("pipeline_id")
                    current_status_id = current_lead.get("status_id")
                    # Запрет движения назад: только внутри той же воронки и когда
                    # у бота задан stage_order. Если ранг цели меньше текущего — пропускаем.
                    if (bot_config.stage_order is not None and
                            current_pipeline_id == target_pipeline_id):
                        current_rank = bot_config.stage_order.get(current_status_id)
                        target_rank = bot_config.stage_order.get(target_status_id)
                        if (current_rank is not None and target_rank is not None and
                                target_rank < current_rank):
                            logger.info(
                                "Lead %s backward move blocked: %s (rank %s) -> %s (rank %s)",
                                conversation.lead_id,
                                current_status_id,
                                current_rank,
                                target_status_id,
                                target_rank,
                            )
                            break
                    if (current_pipeline_id != target_pipeline_id or
                        current_status_id != target_status_id):
                        try:
                            await self.amocrm.move_lead(
                                conversation.lead_id, target_pipeline_id, target_status_id,
                                raise_on_not_found=True,
                            )
                        except LeadNotFoundError:
                            # Сделку успели слить/удалить через NOVA в промежутке
                            # между get_lead (выше, вернул ещё "живой" статус) и
                            # этим move_lead — редкая гонка состояний. Ищем
                            # актуальную (выжившую после слияния) сделку контакта
                            # и повторяем перемещение один раз на правильном ID.
                            fresh_lead_id = await self._resolve_lead_after_merge(
                                old_lead_id=conversation.lead_id,
                                conversation=conversation,
                                platform_id=platform_id,
                                bot_name=bot_name,
                            )
                            if fresh_lead_id:
                                # move_lead без raise_on_not_found сам best-effort —
                                # повторную ошибку просто залогирует, не бросит исключение.
                                await self.amocrm.move_lead(
                                    fresh_lead_id, target_pipeline_id, target_status_id
                                )
                    else:
                        logger.debug(
                            "Lead %s already in pipeline %s status %s, skipping move",
                            conversation.lead_id,
                            target_pipeline_id,
                            target_status_id,
                        )
                    break

        return conversation.conversation_id

    async def _resolve_lead_after_merge(
        self,
        old_lead_id: int,
        conversation: Conversation,
        platform_id: str,
        bot_name: str,
    ) -> int | None:
        """
        Best-effort поиск актуальной сделки после слияния NOVA.

        Вызывается, когда очередная операция над conversation.lead_id (тег,
        select-поле, перемещение по воронке) упала с LeadNotFoundError — то есть
        сделку успели слить/удалить через NOVA в промежутке между get_lead (в
        начале обработки сообщения, вернул ещё "живой" статус) и этой записью.
        Это редкая гонка состояний, не ошибка в порядке действий бота.

        Ищет сделку контакта по всем воронкам (pipeline_id=None — после слияния
        сделка может оказаться в другой воронке), only_open=False — наследник
        мог уже закрыться к моменту поиска, это не повод его не найти (см.
        check_duplicate_lead). Обновляет lead_id диалога в БД и в самом объекте
        conversation, чтобы последующие операции в этом же проходе (например,
        несколько совпавших ключевых слов) сразу использовали уже верный ID
        без повторного поиска.

        Весь метод best-effort — любая ошибка здесь (например, временная
        ошибка сети при поиске дубля) только логируется и не поднимается
        дальше, чтобы не ронять обработку сообщения клиента.

        Returns:
            Новый lead_id, если найден, иначе None.
        """
        logger.info(
            "Lead %s not found (race with NOVA merge?), searching for current lead: contact=%s",
            old_lead_id,
            conversation.contact_id,
        )
        # Пока NOVA сливает сделки, поиск по контакту может на пару секунд
        # вернуть пустой список (наблюдалось 19.12: пусто в 09:34:20, а позже тот
        # же запрос находил сделку-наследника). Поэтому "ничего не нашли" не
        # считаем окончательным ответом и повторяем поиск, но строго ограниченно:
        # всего _RESOLVE_LEAD_SEARCH_ATTEMPTS попыток с паузой между ними.
        # Повтор делается ТОЛЬКО при пустом результате; ошибка самого запроса
        # (исключение) сразу завершает метод без повторов — сетевые ретраи уже
        # есть внутри amocrm_client._make_request.
        duplicate_lead = None
        for attempt in range(1, _RESOLVE_LEAD_SEARCH_ATTEMPTS + 1):
            try:
                duplicate_lead = await self.amocrm.check_duplicate_lead(
                    contact_id=conversation.contact_id,
                    pipeline_id=None,
                    only_open=False,
                )
            except Exception as e:
                # Настоящая неудача — сам поиск упал (не "не нашли", а ошибка запроса).
                logger.error(
                    "Failed to search for current lead after merge for contact=%s: %s",
                    conversation.contact_id,
                    e,
                )
                return None

            if duplicate_lead or attempt == _RESOLVE_LEAD_SEARCH_ATTEMPTS:
                break

            logger.info(
                "Current lead not found yet for contact=%s (attempt %d/%d), retry in %.1fs",
                conversation.contact_id,
                attempt,
                _RESOLVE_LEAD_SEARCH_ATTEMPTS,
                _RESOLVE_LEAD_SEARCH_DELAY_SEC,
            )
            await asyncio.sleep(_RESOLVE_LEAD_SEARCH_DELAY_SEC)

        if not duplicate_lead:
            # Настоящая неудача — искали и ничего не нашли, восстановиться не удалось.
            logger.error(
                "Lead %s not found and no duplicate found for contact=%s, giving up",
                old_lead_id,
                conversation.contact_id,
            )
            return None

        fresh_lead_id = duplicate_lead["id"]
        try:
            await self.storage.update_lead_id(platform_id, bot_name, fresh_lead_id)
        except Exception as e:
            # Сделку нашли успешно, но не получилось записать результат в БД —
            # тоже настоящая неудача (не получилось записать).
            logger.error(
                "Failed to persist resolved lead_id=%s for platform_id=%s, bot=%s: %s",
                fresh_lead_id,
                platform_id,
                bot_name,
                e,
            )
        conversation.lead_id = fresh_lead_id
        logger.info("Lead %s resolved to %s after merge", old_lead_id, fresh_lead_id)
        return fresh_lead_id

    async def _create_new_conversation(
        self,
        platform_id: str,
        bot_name: str,
        salebot_client_id: int,
        client_name: str,
        tg_username: str | None,
        utm_data: dict | None = None,
    ):
        """
        Создать новый диалог: контакт → сделка → чат amojo → запись в БД.

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            salebot_client_id: client.id из Salebot
            client_name: Имя клиента
            tg_username: Telegram username (без @)

        Returns:
            Созданная запись Conversation или None при ошибке
        """
        try:
            # Определяем конфигурацию воронки/этапа/названия по боту
            bot_config = get_bot_config(bot_name)
            utm_data = bot_config.with_utm_defaults(utm_data)
            logger.info(
                "Bot config for %r: pipeline=%s, status=%s, lead_name=%r",
                bot_name,
                bot_config.pipeline_id,
                bot_config.status_id,
                bot_config.lead_name or "(default)",
            )

            # 1. Найти или создать контакт
            contact_id, contact_is_new = await self._find_or_create_contact(
                platform_id=platform_id,
                client_name=client_name,
                tg_username=tg_username,
                utm_data=utm_data,
                platform_id_field=bot_config.platform_id_field,
            )

            # Теги, которые должны оказаться на сделке в любом случае
            tag_ids = [SALEBOT_PRO_TAG_ID, *(bot_config.default_tags or [])]

            # 2. Проверить дубль сделки в нужной воронке (зависит от бота).
            # Если контакт только что создан — дублей у него быть не может,
            # запрос можно пропустить (см. gap #1 в оптимизации API-вызовов).
            if contact_is_new:
                duplicate_lead = None
            else:
                duplicate_lead = await self.amocrm.check_duplicate_lead(
                    contact_id=contact_id,
                    pipeline_id=bot_config.pipeline_id,
                )

            if duplicate_lead:
                lead_id = duplicate_lead["id"]
                logger.info(
                    "Duplicate lead found in pipeline %s: lead_id=%s",
                    bot_config.pipeline_id,
                    lead_id,
                )
                # First-touch для дубля: заполняем только пустые UTM поля сделки
                if utm_data:
                    await self._update_lead_utm_first_touch(lead_id, utm_data)

                # Сделка уже существовала — теги ставим отдельными запросами
                for tag_id in tag_ids:
                    await self.amocrm.add_lead_tag(lead_id, tag_id)
            else:
                lead_id = await self.amocrm.create_lead(
                    contact_id=contact_id,
                    bot_name=bot_name,
                    pipeline_id=bot_config.pipeline_id,
                    status_id=bot_config.status_id,
                    lead_name=bot_config.lead_name or None,
                    utm_data=utm_data,
                    tag_ids=tag_ids,
                )
                logger.info("New lead created: lead_id=%s", lead_id)

            # Сохраняем lead_id в переменную amo_lead_id в профиле клиента Salebot
            # чтобы коллега мог подставить #{amo_lead_id} в ссылку на оплату.
            # salebot_client_id=0 — sentinel для raw TG webhook (без Salebot): пропускаем.
            if salebot_client_id != 0:
                await self.salebot.save_variables(
                    client_id=salebot_client_id,
                    variables={"amo_lead_id": str(lead_id)},
                )

            # 3. Создать чат в amojo
            # conversation_id — наш идентификатор, с ним же отправляем сообщения
            amojo_conversation_id = str(uuid4())
            profile_link = f"https://t.me/{tg_username}" if tg_username else None

            chat_id = await self.amocrm.create_chat_in_amojo(
                conversation_id=amojo_conversation_id,
                user_id=f"tg:{platform_id}",
                user_name=client_name,
                profile_link=profile_link,
            )

            # 4. Привязать чат к контакту
            await self.amocrm.link_chat_to_contact(
                contact_id=contact_id,
                chat_id=chat_id,
            )

            # 5. Сохранить маппинг в БД (conversation_id = наш UUID, не chat_id от amojo)
            conversation = await self.storage.create_conversation(
                conversation_id=amojo_conversation_id,
                salebot_client_id=salebot_client_id,
                platform_id=platform_id,
                contact_id=contact_id,
                lead_id=lead_id,
                client_name=client_name,
                tg_username=tg_username,
                bot_name=bot_name,
            )

            logger.info(
                "New conversation created: conversation_id=%s, contact=%s, lead=%s",
                chat_id,
                contact_id,
                lead_id,
            )

            return conversation

        except Exception as e:
            # RateLimitAmoCRMError (429) — тоже временная ошибка, требует повтора через
            # очередь (см. worker.py), а не молчаливой потери сообщения. Проверяем через
            # isinstance, а не подстроку "429" в тексте — иначе можно случайно поймать
            # 429 внутри произвольного id/сообщения об ошибке.
            if (
                any(code in str(e) for code in ("502", "503", "504"))
                # Голый 500 (Internal Server Error) — тоже временный сбой на
                # стороне AmoCRM/amojo ("An unknown error occurred"), а не
                # ошибка валидации с нашей стороны. Проверяем через точный
                # паттерн "error 500:" (как форматируют текст все raise в
                # amocrm_client.py/amojo), а не голую подстроку "500" — иначе
                # можно случайно поймать "500" внутри произвольного lead_id
                # или другого числа в тексте ошибки.
                or "error 500:" in str(e)
                or isinstance(
                    e,
                    (
                        aiohttp.ClientOSError,
                        aiohttp.ServerDisconnectedError,
                        RateLimitAmoCRMError,
                    ),
                )
            ):
                raise RetryableAmoCRMError(str(e)) from e
            logger.error(
                "Error creating new conversation for platform_id=%s: %s",
                platform_id,
                e,
                exc_info=True,
            )
            return None

    async def _reopen_conversation(
        self,
        conversation: Conversation,
        platform_id: str,
        bot_name: str,
        salebot_client_id: int,
        client_name: str,
        tg_username: str | None,
        utm_data: dict | None,
    ) -> Conversation | None:
        """
        Переоткрыть диалог при закрытой/удалённой сделке.

        Создаёт новую сделку в amoCRM, но оставляет тот же amojo-чат —
        клиент продолжает писать в тот же чат без потери истории.

        Args:
            conversation: Существующая запись диалога из БД
            platform_id: Telegram ID клиента
            bot_name: Название бота
            salebot_client_id: client.id из Salebot
            client_name: Имя клиента
            tg_username: Telegram username (без @)
            utm_data: UTM-метки из Salebot

        Returns:
            Обновлённая запись Conversation или None при ошибке
        """
        try:
            bot_config = get_bot_config(bot_name)
            utm_data = bot_config.with_utm_defaults(utm_data)

            # Проверяем жив ли контакт из БД.
            # Если AmoCRM вернул {} (204) — контакт поглощён NOVA.
            # В этом случае ищем выжившего по platform_id чтобы не создавать
            # сделку с мёртвым контактом (что даёт пустую сделку без привязки).
            contact_id = conversation.contact_id
            logger.info(
                "Reopen: checking contact liveness: contact_id=%s, platform_id=%s, bot=%s",
                contact_id,
                platform_id,
                bot_name,
            )
            contact_data = await self.amocrm.get_contact(contact_id)
            contact_is_new = False

            if contact_data == {}:
                # Контакт поглощён (204) — ищем актуального
                fresh_contact_id, contact_is_new = await self._find_or_create_contact(
                    platform_id=platform_id,
                    client_name=client_name,
                    tg_username=tg_username,
                    platform_id_field=bot_config.platform_id_field,
                )
                logger.info(
                    "Reopen: contact %s absorbed (204), resolved to %s (platform_id=%s, db_updated=%s)",
                    contact_id,
                    fresh_contact_id,
                    platform_id,
                    fresh_contact_id != contact_id,
                )
                if fresh_contact_id != contact_id:
                    await self.storage.update_contact_id(platform_id, bot_name, fresh_contact_id)
                contact_id = fresh_contact_id

                # Контакт сменился — старый amojo-чат привязан к поглощённому контакту.
                # Создаём новый чат и привязываем к актуальному контакту,
                # иначе сообщения продолжат уходить в сделку старого контакта.
                new_conversation_id = str(uuid4())
                profile_link = f"https://t.me/{tg_username}" if tg_username else None
                chat_id = await self.amocrm.create_chat_in_amojo(
                    conversation_id=new_conversation_id,
                    user_id=f"tg:{platform_id}",
                    user_name=client_name,
                    profile_link=profile_link,
                )
                await self.amocrm.link_chat_to_contact(
                    contact_id=contact_id,
                    chat_id=chat_id,
                )
                await self.storage.update_conversation_id(platform_id, bot_name, new_conversation_id)
                logger.info(
                    "Reopen: contact absorbed — new amojo chat created: old_conv=%s, new_conv=%s, contact=%s",
                    conversation.conversation_id,
                    new_conversation_id,
                    contact_id,
                )

            # Теги, которые должны оказаться на сделке в любом случае
            tag_ids = [SALEBOT_PRO_TAG_ID, *(bot_config.default_tags or [])]

            # Ищем открытую сделку во всех воронках — чтобы не создавать дубль,
            # даже если существующая сделка находится в воронке другого бота.
            # Если контакт только что создан (случай поглощения NOVA выше) —
            # дублей у него быть не может, запрос можно пропустить.
            if contact_is_new:
                duplicate_lead = None
            else:
                duplicate_lead = await self.amocrm.check_duplicate_lead(
                    contact_id=contact_id,
                    pipeline_id=None,
                )

            if duplicate_lead:
                lead_id = duplicate_lead["id"]
                logger.info(
                    "Duplicate lead found on reopen (pipeline=%s): lead_id=%s",
                    bot_config.pipeline_id,
                    lead_id,
                )
                if utm_data:
                    await self._update_lead_utm_first_touch(lead_id, utm_data)

                # Сделка уже существовала — теги ставим отдельными запросами
                for tag_id in tag_ids:
                    await self.amocrm.add_lead_tag(lead_id, tag_id)
            else:
                lead_id = await self.amocrm.create_lead(
                    contact_id=contact_id,
                    bot_name=bot_name,
                    pipeline_id=bot_config.pipeline_id,
                    status_id=bot_config.status_id,
                    lead_name=bot_config.lead_name or None,
                    utm_data=utm_data,
                    tag_ids=tag_ids,
                )
                logger.info("New lead created on reopen: lead_id=%s", lead_id)

                # # Создаём новый amojo-чат: старый привязан к закрытому лиду в AmoCRM
                # # и сообщения продолжат уходить туда, даже если мы обновили lead_id в БД.
                # new_conversation_id = str(uuid4())
                # profile_link = f"https://t.me/{tg_username}" if tg_username else None
                # new_chat_id = await self.amocrm.create_chat_in_amojo(
                #     conversation_id=new_conversation_id,
                #     user_id=f"tg:{platform_id}",
                #     user_name=client_name,
                #     profile_link=profile_link,
                # )
                # await self.amocrm.link_chat_to_contact(
                #     contact_id=contact_id,
                #     chat_id=new_chat_id,
                # )
                # await self.storage.update_conversation_id(platform_id, bot_name, new_conversation_id)
                # logger.info(
                #     "Reopen: new lead created — new amojo chat created: old_conv=%s, new_conv=%s, contact=%s, lead=%s",
                #     conversation.conversation_id,
                #     new_conversation_id,
                #     contact_id,
                #     lead_id,
                # )

            # salebot_client_id=0 — sentinel для raw TG webhook: пропускаем.
            if salebot_client_id != 0:
                await self.salebot.save_variables(
                    client_id=salebot_client_id,
                    variables={"amo_lead_id": str(lead_id)},
                )

            # Обновляем lead_id в БД и сбрасываем messages_count
            await self.storage.update_lead_id(platform_id, bot_name, lead_id)
            logger.info(
                "Conversation reopened (reused amojo chat): platform_id=%s, bot=%s, new_lead_id=%s, conversation_id=%s",
                platform_id,
                bot_name,
                lead_id,
                conversation.conversation_id,
            )

            return await self.storage.get_by_platform_id(platform_id, bot_name)

        except Exception as e:
            # RateLimitAmoCRMError (429) — тоже временная ошибка, требует повтора через
            # очередь (см. worker.py), а не молчаливой потери сообщения. Проверяем через
            # isinstance, а не подстроку "429" в тексте — иначе можно случайно поймать
            # 429 внутри произвольного id/сообщения об ошибке.
            if (
                any(code in str(e) for code in ("502", "503", "504"))
                # Голый 500 — см. комментарий в _create_new_conversation выше.
                or "error 500:" in str(e)
                or isinstance(
                    e,
                    (
                        aiohttp.ClientOSError,
                        aiohttp.ServerDisconnectedError,
                        RateLimitAmoCRMError,
                    ),
                )
            ):
                raise RetryableAmoCRMError(str(e)) from e
            logger.error(
                "Error reopening conversation for platform_id=%s, bot=%s: %s",
                platform_id,
                bot_name,
                e,
                exc_info=True,
            )
            return None

    async def _recreate_amojo_chat(
        self,
        conversation: Conversation,
        platform_id: str,
        bot_name: str,
        client_name: str,
        tg_username: str | None,
    ) -> Conversation | None:
        """
        Fallback: пересоздать amojo-чат когда он был удалён вручную в AmoCRM.

        Создаёт новый чат, привязывает к контакту, обновляет conversation_id в БД.

        Args:
            conversation: Текущая запись диалога (с устаревшим conversation_id)
            platform_id: Telegram ID клиента
            bot_name: Название бота
            client_name: Имя клиента
            tg_username: Telegram username (без @)

        Returns:
            Обновлённая запись Conversation или None при ошибке
        """
        try:
            new_conversation_id = str(uuid4())
            profile_link = f"https://t.me/{tg_username}" if tg_username else None

            chat_id = await self.amocrm.create_chat_in_amojo(
                conversation_id=new_conversation_id,
                user_id=f"tg:{platform_id}",
                user_name=client_name,
                profile_link=profile_link,
            )

            await self.amocrm.link_chat_to_contact(
                contact_id=conversation.contact_id,
                chat_id=chat_id,
            )

            await self.storage.update_conversation_id(platform_id, bot_name, new_conversation_id)
            logger.info(
                "Amojo chat recreated (fallback): platform_id=%s, bot=%s, old_conversation_id=%s, new_conversation_id=%s",
                platform_id,
                bot_name,
                conversation.conversation_id,
                new_conversation_id,
            )

            return await self.storage.get_by_platform_id(platform_id, bot_name)

        except Exception as e:
            # RateLimitAmoCRMError (429) — тоже временная ошибка, требует повтора через
            # очередь (см. worker.py), а не молчаливой потери сообщения. Проверяем через
            # isinstance, а не подстроку "429" в тексте — иначе можно случайно поймать
            # 429 внутри произвольного id/сообщения об ошибке.
            if (
                any(code in str(e) for code in ("502", "503", "504"))
                # Голый 500 — см. комментарий в _create_new_conversation выше.
                or "error 500:" in str(e)
                or isinstance(
                    e,
                    (
                        aiohttp.ClientOSError,
                        aiohttp.ServerDisconnectedError,
                        RateLimitAmoCRMError,
                    ),
                )
            ):
                raise RetryableAmoCRMError(str(e)) from e
            logger.error(
                "Error recreating amojo chat for platform_id=%s, bot=%s: %s",
                platform_id,
                bot_name,
                e,
                exc_info=True,
            )
            return None

    async def _find_or_create_contact(
        self,
        platform_id: str,
        client_name: str,
        tg_username: str | None,
        utm_data: dict | None = None,
        platform_id_field: int | None = None,
    ) -> tuple[int, bool]:
        """
        Найти существующий контакт или создать новый.

        Поиск по platform_id → поиск по username → создание.
        При нахождении: дополняет только пустые поля (старые данные приоритетнее).
        UTM хранятся в сделке, не в контакте.

        Args:
            platform_id: ID клиента в мессенджере
            client_name: Имя клиента
            tg_username: Telegram username (без @)
            utm_data: не используется здесь (UTM пишутся в сделку)
            platform_id_field: ID поля AmoCRM для хранения platform_id (по умолчанию FIELD_TG_ID)

        Returns:
            Пара (ID контакта в AMO, признак того, что контакт создан только что —
            значит у него гарантированно нет ни одной сделки, проверку дублей можно
            пропустить)
        """
        pid_field = platform_id_field or settings.FIELD_TG_ID

        # Поиск по platform_id в нужном поле
        contact = await self.amocrm.find_contact_by_tg_id(platform_id, platform_id_field=pid_field)

        # Поиск по username если не нашли по platform_id (только для TG-ботов)
        if not contact and tg_username and pid_field == settings.FIELD_TG_ID:
            contact = await self.amocrm.find_contact_by_username(tg_username)

        if contact:
            contact_id = contact["id"]
            logger.info("Found existing contact: %s", contact_id)

            # Дополняем только пустые поля (старые данные приоритетнее)
            existing_fields = self.amocrm._parse_custom_fields(
                contact.get("custom_fields_values")
            )

            fields_to_update: dict[int, str] = {}

            if not existing_fields.get(pid_field):
                fields_to_update[pid_field] = platform_id

            if tg_username and not existing_fields.get(settings.FIELD_TG_USERNAME):
                fields_to_update[settings.FIELD_TG_USERNAME] = tg_username

            if fields_to_update:
                await self.amocrm.update_contact(contact_id, fields_to_update)

            return contact_id, False

        # Создаём новый контакт
        contact_id = await self.amocrm.create_contact(
            name=client_name,
            tg_id=platform_id,
            tg_username=tg_username,
            platform_id_field=pid_field,
        )
        logger.info("New contact created: %s", contact_id)
        return contact_id, True

    async def _update_lead_utm_first_touch(self, lead_id: int, utm_data: dict) -> None:
        """
        Заполнить UTM поля существующей сделки — только пустые (first-touch).

        Args:
            lead_id: ID сделки
            utm_data: UTM-метки из Salebot
        """
        await self.amocrm.fill_missing_utm_fields(lead_id, utm_data)

    async def handle_bot_message(
        self,
        platform_id: str,
        bot_name: str,
        message_text: str,
        attachments: list[str] | None = None,
        block_id: int | None = None,
    ) -> None:
        """
        Переслать сообщение бота в amojo (отображается как второй участник диалога).

        Вызывается когда Salebot присылает вебхук с is_input=0 (сообщение от бота).
        Если диалог ещё не создан в БД — пропускаем (не создаём сделку из бот-сообщения).

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            message_text: Текст сообщения бота
            attachments: Ссылки на вложения бота (например, голосовое дожимное
                сообщение) — пересылаются отдельными сообщениями, тип (voice/
                picture/video/file) определяется автоматически по расширению
                ссылки (см. _get_amojo_media_type в amojo_client.py), так же
                как для сообщений клиента в handle_salebot_message.
            block_id: ID блока бота (message_id вебхука Salebot), из которого
                отправлено сообщение. Нужен для определения перезапуска бота
                (см. _maybe_create_restart_task).
        """
        conversation = await self.storage.get_by_platform_id(platform_id, bot_name)

        if not conversation:
            logger.info(
                "No conversation for bot message, skipping: platform_id=%s, bot=%s",
                platform_id,
                bot_name,
            )
            return

        sender_name = conversation.client_name or platform_id

        if message_text:
            await self.amojo.send_incoming_message(
                conversation_id=conversation.conversation_id,
                msgid=f"bot:{uuid4().hex}",
                sender_id=f"tg:{platform_id}",
                sender_name=sender_name,
                text=message_text,
                silent=True,
            )
            logger.info(
                "Bot message forwarded to amojo: conversation=%s, bot=%s",
                conversation.conversation_id,
                bot_name,
            )

        # Для бот-сообщений (дожимные из воронки) Salebot кладёт в attachments
        # не ссылку строкой, а объект {"attachment_url": "...", "attachment_type": "..."}
        # — в отличие от клиентских сообщений, где attachments уже список строк.
        # Достаём ссылку из такого объекта перед проверкой на валидность.
        valid_attachments = []
        for raw in attachments or []:
            url = raw.get("attachment_url") if isinstance(raw, dict) else raw
            if _is_valid_media_url(url):
                valid_attachments.append(url)
            else:
                logger.warning(
                    "Skipping invalid bot attachment (not a URL): platform_id=%s, "
                    "conversation=%s, bot=%s, value=%r",
                    platform_id,
                    conversation.conversation_id,
                    bot_name,
                    raw,
                )
        for media_url in valid_attachments:
            try:
                await self.amojo.send_incoming_message(
                    conversation_id=conversation.conversation_id,
                    msgid=f"bot:{uuid4().hex}",
                    sender_id=f"tg:{platform_id}",
                    sender_name=sender_name,
                    text="",
                    silent=True,
                    media_url=media_url,
                )
                logger.info(
                    "Bot attachment forwarded to amojo: conversation=%s, bot=%s, url=%s",
                    conversation.conversation_id,
                    bot_name,
                    media_url,
                )
            except AmojoNotFoundError as e:
                # Как и для клиентских вложений — если amojo отверг именно это
                # сообщение (например, VALIDATION_ERROR по ссылке), пропускаем
                # только его, не роняя обработку остального.
                logger.error(
                    "Bot attachment rejected by amojo, skipping: conversation=%s, "
                    "bot=%s, url=%s, error=%s",
                    conversation.conversation_id,
                    bot_name,
                    media_url,
                    e,
                )

        if not message_text and not valid_attachments:
            logger.info(
                "Bot message had no text and no valid attachments, nothing sent: "
                "platform_id=%s, bot=%s",
                platform_id,
                bot_name,
            )

        await self._maybe_create_restart_task(
            conversation=conversation,
            platform_id=platform_id,
            bot_name=bot_name,
            block_id=block_id,
        )

    async def _get_entry_block_ids(self, bot_name: str) -> set[int]:
        """Входные блоки (приветствия) бота с кэшем на _ENTRY_BLOCKS_CACHE_TTL_SEC."""
        cached = _entry_blocks_cache.get(bot_name)
        if cached and time.monotonic() - cached[0] < _ENTRY_BLOCKS_CACHE_TTL_SEC:
            return cached[1]
        entry_blocks = await self.storage.get_entry_block_ids(
            bot_name,
            min_clients=settings.BOT_ENTRY_BLOCK_MIN_CLIENTS,
            min_share=settings.BOT_ENTRY_BLOCK_MIN_SHARE,
        )
        _entry_blocks_cache[bot_name] = (time.monotonic(), entry_blocks)
        return entry_blocks

    async def _maybe_create_restart_task(
        self,
        conversation: Conversation,
        platform_id: str,
        bot_name: str,
        block_id: int | None,
    ) -> None:
        """
        Поставить задачу менеджеру, если клиент перезапустил бота.

        Перезапуск: бот заново присылает блок приветствия (входной блок) клиенту,
        у которого диалог уже существует. Работает только для ботов с
        BotConfig.restart_task=True (по ТЗ это el_personal_bot).

        Входные блоки определяются автоматически, без ключевых слов и ручных
        списков: блок, пришедший в первые BOT_RESTART_NEW_DIALOG_GRACE_SEC секунд
        жизни диалога, записывается как "первый блок" клиента; блок, который
        первым получили достаточно много новых клиентов, считается приветствием.

        Задача ставится и на закрытые сделки (ТЗ). Любая ошибка только
        логируется: пересылка сообщения клиента от неё не должна зависеть.

        Args:
            conversation: Диалог клиента с этим ботом
            platform_id: Telegram ID клиента
            bot_name: Название бота
            block_id: ID блока бота (message_id вебхука Salebot) или None
        """
        if block_id is None or not get_bot_config(bot_name).restart_task:
            return

        try:
            age_sec = (datetime.now() - conversation.created_at).total_seconds()
            if age_sec < settings.BOT_RESTART_NEW_DIALOG_GRACE_SEC:
                # Первый запуск нового клиента: задачу не ставим, блок идёт
                # в статистику входных блоков.
                await self.storage.register_first_block(bot_name, platform_id, block_id)
                logger.info(
                    "Bot restart check: first block of new dialog, no task: "
                    "platform_id=%s, bot=%s, block_id=%s, dialog_age=%.0fs",
                    platform_id,
                    bot_name,
                    block_id,
                    age_sec,
                )
                return

            entry_blocks = await self._get_entry_block_ids(bot_name)
            if block_id not in entry_blocks:
                return

            # Двойное нажатие запуска даёт два приветствия подряд: одна задача.
            redis = get_redis()
            debounce_key = f"bot_restart_task:{bot_name}:{platform_id}"
            if not await redis.set(
                debounce_key, "1", nx=True, ex=settings.BOT_RESTART_DEBOUNCE_SEC
            ):
                logger.info(
                    "Bot restart task skipped (duplicate greeting within %ss): "
                    "platform_id=%s, bot=%s, block_id=%s",
                    settings.BOT_RESTART_DEBOUNCE_SEC,
                    platform_id,
                    bot_name,
                    block_id,
                )
                return

            if not conversation.lead_id:
                logger.warning(
                    "Bot restart detected but conversation has no lead, task not created: "
                    "platform_id=%s, bot=%s",
                    platform_id,
                    bot_name,
                )
                return

            try:
                task_id = await self.amocrm.create_task(
                    lead_id=conversation.lead_id,
                    text=settings.BOT_RESTART_TASK_TEXT,
                    task_type_id=settings.AMOCRM_TASK_TYPE_CONTROL_ID,
                    complete_till_days=settings.BOT_RESTART_TASK_DEADLINE_DAYS,
                )
            except LeadNotFoundError:
                # lead_id в БД устарел: сделку слили/удалили (NOVA merge).
                # Ищем актуальную сделку контакта по всем воронкам и ставим
                # задачу на неё (lead_id в БД обновится внутри).
                old_lead_id = conversation.lead_id
                fresh_lead_id = await self._resolve_lead_after_merge(
                    old_lead_id=old_lead_id,
                    conversation=conversation,
                    platform_id=platform_id,
                    bot_name=bot_name,
                )
                if not fresh_lead_id:
                    logger.warning(
                        "Bot restart task not created: lead %s deleted/merged and "
                        "no current lead found: platform_id=%s, bot=%s",
                        old_lead_id,
                        platform_id,
                        bot_name,
                    )
                    return
                task_id = await self.amocrm.create_task(
                    lead_id=fresh_lead_id,
                    text=settings.BOT_RESTART_TASK_TEXT,
                    task_type_id=settings.AMOCRM_TASK_TYPE_CONTROL_ID,
                    complete_till_days=settings.BOT_RESTART_TASK_DEADLINE_DAYS,
                )
            logger.info(
                "bot restart task created: task_id=%s, lead_id=%s, platform_id=%s, "
                "bot=%s, block_id=%s",
                task_id,
                conversation.lead_id,
                platform_id,
                bot_name,
                block_id,
            )
        except Exception as e:
            logger.warning(
                "Failed to process bot restart: platform_id=%s, bot=%s, block_id=%s: %s",
                platform_id,
                bot_name,
                block_id,
                e,
            )

    async def handle_amojo_message(
        self,
        conversation_id: str,
        message_text: str | None,
        message_type: str = "text",
        media_url: str | None = None,
    ) -> None:
        """
        Обработать ответ менеджера из amoCRM.

        Args:
            conversation_id: UUID чата
            message_text: Текст сообщения от менеджера
            message_type: Тип сообщения (text/picture/voice/video/file)
            media_url: URL медиафайла (для не-текстовых сообщений)

        Raises:
            ValueError: Если диалог не найден
        """
        conversation = await self.storage.get_by_conversation_id(conversation_id)
        if not conversation:
            raise ValueError(f"Conversation not found: {conversation_id}")

        # Вложение отправляем напрямую в Telegram через relay, если для бота есть токен.
        if media_url:
            # Текст длиннее лимита подписи не влезет в сообщение с вложением —
            # такой досылаем отдельно через Salebot.
            caption = (
                message_text
                if message_text and len(message_text) <= CAPTION_LIMIT
                else None
            )
            if await self._send_media_via_relay(
                conversation=conversation,
                message_type=message_type,
                media_url=media_url,
                caption=caption,
            ):
                if caption or not message_text:
                    await self.storage.increment_message_count(conversation_id)
                    return
                media_url = None

        # Маппинг типов amojo → Salebot attachment_type
        amojo_to_salebot_type: dict[str, str] = {
            "picture": "image",
            "voice": "audio",
            "video": "video",
            "file": "file",
        }
        salebot_attachment_type = amojo_to_salebot_type.get(message_type)

        # Проксируем медиафайл через наш сервер (drive-b.amocrm.ru требует авторизацию)
        public_media_url: str | None = None
        if media_url and salebot_attachment_type:
            public_media_url = await download_and_proxy(media_url)
            if not public_media_url:
                logger.error(
                    "Failed to proxy media, sending text only: url=%s",
                    media_url,
                )
                # Уведомляем менеджера: медиафайл не дошёл до клиента.
                await self._notify_manager_media_failed(conversation_id, conversation.lead_id)

        # Два случая когда отправляем через relay (прямой Telegram Bot API):
        #   1. salebot_client_id=0  — беседа создана через raw TG webhook (без Salebot);
        #   2. bot_name в DIRECT_TG_BOT_NAMES — канал в Salebot удалён/отсутствует,
        #      все ответы для этого бота идут напрямую, независимо от salebot_client_id.
        # Для всех остальных ботов — Salebot API (поведение прежнее).
        if conversation.salebot_client_id == 0 or conversation.bot_name in settings.DIRECT_TG_BOT_NAMES:
            if message_text and settings.TELEGRAM_RELAY_URL:
                token = settings.TELEGRAM_BOT_TOKENS.get(conversation.bot_name)
                if token:
                    try:
                        await TelegramRelayClient(token).send_text(
                            chat_id=conversation.platform_id,
                            text=message_text,
                        )
                        logger.info(
                            "Manager text sent via relay: conversation=%s, bot=%s",
                            conversation_id,
                            conversation.bot_name,
                        )
                    except TelegramSendError as e:
                        logger.error(
                            "Relay text send failed: conversation=%s, bot=%s, error=%s",
                            conversation_id,
                            conversation.bot_name,
                            e,
                        )
                        # Уведомляем менеджера в примечании
                        error_text = str(e).lower()
                        if "blocked by the user" in error_text:
                            await self._notify_manager_bot_blocked(
                                conversation_id, conversation.lead_id
                            )
                else:
                    logger.warning(
                        "No token in TELEGRAM_BOT_TOKENS for bot=%s — "
                        "cannot deliver manager text reply. conversation=%s",
                        conversation.bot_name,
                        conversation_id,
                    )
            await self.storage.increment_message_count(conversation_id)
            return

        try:
            await self.salebot.send_message(
                client_id=conversation.salebot_client_id,
                message=message_text or "",
                attachment_url=public_media_url,
                attachment_type=salebot_attachment_type if public_media_url else None,
            )
        except Exception as e:
            # client_not_found — client_id у Salebot мог поменяться для того же
            # platform_id (например, после их внутреннего слияния дублей клиента),
            # а у нас в БД остался старый, устаревший id. Ищем актуальный через
            # load_client(platform_id, bot_name) и пробуем отправить ещё раз —
            # только для этого конкретного случая, остальные ошибки Salebot
            # (включая другие 4xx) не трогаем, пробрасываем как раньше.
            if "client_not_found" not in str(e).lower():
                raise
            logger.warning(
                "Salebot client_not_found for client_id=%s (platform_id=%s, bot=%s), "
                "trying load_client to find current id: %s",
                conversation.salebot_client_id,
                conversation.platform_id,
                conversation.bot_name,
                e,
            )
            load_response = await self.salebot.load_client(
                platform_id=int(conversation.platform_id),
                group_id=conversation.bot_name,
            )
            items = load_response.get("items", []) if load_response else []
            fresh_client_id = items[0].get("id") if items else None
            if not fresh_client_id:
                logger.error(
                    "load_client found no current client_id for platform_id=%s, "
                    "bot=%s — giving up, message lost",
                    conversation.platform_id,
                    conversation.bot_name,
                )
                raise

            logger.info(
                "Found fresh salebot_client_id=%s for platform_id=%s, bot=%s "
                "(was %s), updating DB and retrying send",
                fresh_client_id,
                conversation.platform_id,
                conversation.bot_name,
                conversation.salebot_client_id,
            )
            await self.storage.update_salebot_client_id(
                platform_id=conversation.platform_id,
                bot_name=conversation.bot_name,
                new_salebot_client_id=fresh_client_id,
            )
            conversation.salebot_client_id = fresh_client_id

            # Повторяем отправку только один раз с новым id. Если упадёт снова —
            # пусть падает как обычная ошибка, не плодим бесконечный цикл.
            await self.salebot.send_message(
                client_id=conversation.salebot_client_id,
                message=message_text or "",
                attachment_url=public_media_url,
                attachment_type=salebot_attachment_type if public_media_url else None,
            )

        logger.info(
            "Message sent to Salebot: client_id=%s, type=%s",
            conversation.salebot_client_id,
            message_type,
        )
        await self.storage.increment_message_count(conversation_id)

    async def _send_media_via_relay(
        self,
        conversation: Conversation,
        message_type: str,
        media_url: str,
        caption: str | None,
    ) -> bool:
        """
        Отправить вложение клиенту напрямую через Telegram Bot API (через relay).

        Наш сервер не может напрямую достучаться до api.telegram.org, а Salebot
        передаёт Telegram только ссылку на файл, которую его серверы не могут
        скачать с нашего хостинга — клиент получает текстовую ссылку вместо
        картинки. Поэтому для ботов с настроенным токеном файл грузится байтами
        через отдельный relay-сервис (см. relay/), который может достучаться
        до Telegram напрямую.

        Args:
            conversation: Диалог (нужны platform_id как chat_id и bot_name)
            message_type: Тип вложения из amojo (picture/voice/video/file)
            media_url: URL файла в AmoCRM
            caption: Подпись к вложению

        Returns:
            True если отправлено, False — нужен фолбэк на отправку через Salebot
        """
        token = settings.TELEGRAM_BOT_TOKENS.get(conversation.bot_name)
        if not token or not settings.TELEGRAM_RELAY_URL or not supports_media_type(message_type):
            return False

        downloaded = await download_media_bytes(media_url)
        if not downloaded:
            return False

        content, filename = downloaded

        # amoCRM классифицирует некоторые видео (например .mov) как "file" —
        # доверяем расширению файла больше, чем типу от amoCRM, чтобы relay
        # попробовал sendVideo, а не сразу sendDocument.
        effective_type = message_type
        if message_type == "file" and any(
            filename.lower().endswith(ext) for ext in _VIDEO_EXTENSIONS
        ):
            effective_type = "video"
            logger.info(
                "Overriding message_type file→video by extension: bot=%s, filename=%s",
                conversation.bot_name,
                filename,
            )

        try:
            await TelegramRelayClient(token).send_media(
                chat_id=conversation.platform_id,
                media_type=effective_type,
                content=content,
                filename=filename,
                caption=caption,
            )
        except TelegramSendError as e:
            logger.error(
                "Relay send failed, falling back to Salebot: bot=%s, type=%s, %s",
                conversation.bot_name,
                message_type,
                e,
            )
            error_text = str(e).lower()
            if "blocked by the user" in error_text:
                await self._notify_manager_bot_blocked(conversation.conversation_id, conversation.lead_id)
            elif "voice_messages_forbidden" in error_text:
                await self._notify_manager_voice_forbidden(conversation.conversation_id, conversation.lead_id)
            return False

        return True

    async def _send_amojo_message(
        self,
        conversation: Conversation,
        platform_id: str,
        bot_name: str,
        client_name: str,
        tg_username: str | None,
        text: str,
        media_url: str | None = None,
    ) -> Conversation:
        """
        Отправить одно сообщение (текст или вложение) в amojo с авто-восстановлением чата.

        При AmojoNotFoundError различаем два случая по тексту ошибки:
        - Реальный "чат не найден" (чат удалён вручную в AmoCRM) — пересоздаём
          чат и повторяем отправку один раз.
        - VALIDATION_ERROR (например, amojo отверг media_url) — проблема в
          самом сообщении, а не в чате. Пересоздание чата тут не поможет и
          только тратит время — поднимаем ошибку выше без пересоздания,
          чтобы вызывающий код мог пропустить именно это сообщение.

        Args:
            conversation: Текущая запись диалога
            platform_id: Telegram ID клиента
            bot_name: Название бота
            client_name: Имя клиента
            tg_username: Telegram username (без @)
            text: Текст сообщения (может быть пустым для чистого вложения)
            media_url: URL вложения (опционально)

        Returns:
            Актуальная запись Conversation (изменится, если чат был пересоздан)

        Raises:
            AmojoNotFoundError: если это VALIDATION_ERROR, а не "чат не найден"
            RuntimeError: если пересоздание чата не помогло
        """
        try:
            await self.amojo.send_incoming_message(
                conversation_id=conversation.conversation_id,
                msgid=f"salebot:{uuid4().hex}",
                sender_id=f"tg:{platform_id}",
                sender_name=client_name,
                text=text,
                silent=False,
                media_url=media_url,
            )
            await self.storage.increment_message_count(conversation.conversation_id)
            return conversation

        except AmojoNotFoundError as e:
            if "VALIDATION_ERROR" in str(e):
                raise

            logger.warning(
                "Amojo chat not found for conversation=%s, recreating (platform_id=%s, bot=%s)",
                conversation.conversation_id,
                platform_id,
                bot_name,
            )
            recreated = await self._recreate_amojo_chat(
                conversation=conversation,
                platform_id=platform_id,
                bot_name=bot_name,
                client_name=client_name,
                tg_username=tg_username,
            )
            if not recreated:
                raise RuntimeError(
                    f"Failed to recreate amojo chat for platform_id={platform_id}, bot={bot_name} "
                    f"— message not delivered"
                )

            await self.amojo.send_incoming_message(
                conversation_id=recreated.conversation_id,
                msgid=f"salebot:{uuid4().hex}",
                sender_id=f"tg:{platform_id}",
                sender_name=client_name,
                text=text,
                silent=False,
                media_url=media_url,
            )
            await self.storage.increment_message_count(recreated.conversation_id)
            return recreated

    async def _notify_manager_media_failed(
        self, conversation_id: str, lead_id: int | None
    ) -> None:
        """
        Добавить примечание к сделке когда медиафайл не удалось доставить клиенту.

        Args:
            conversation_id: UUID чата в amojo (для логов)
            lead_id: ID сделки в AmoCRM
        """
        if not lead_id:
            logger.warning(
                "Cannot add media-failed note: no lead_id for conversation=%s",
                conversation_id,
            )
            return
        try:
            await self.amocrm.add_lead_note(
                lead_id=lead_id,
                text=(
                    "[!] Медиафайл не удалось доставить клиенту "
                    "(ошибка загрузки файла с серверов AmoCRM). "
                    "Пожалуйста, отправьте его повторно."
                ),
            )
            logger.info(
                "Media failure note added to lead=%s (conversation=%s)",
                lead_id,
                conversation_id,
            )
        except Exception as e:
            logger.error(
                "Failed to add media failure note: lead=%s, conversation=%s, error=%s",
                lead_id,
                conversation_id,
                e,
            )

    async def _notify_manager_bot_blocked(
        self, conversation_id: str, lead_id: int | None
    ) -> None:
        """
        Добавить примечание к сделке: клиент заблокировал бота в Telegram.

        Определяется по ответу Telegram Bot API через relay: "403: Forbidden:
        bot was blocked by the user".

        Не добавляет примечание чаще раза в сутки на один диалог.

        Args:
            conversation_id: UUID чата в amojo (для dedup-ключа и логов)
            lead_id: ID сделки в AmoCRM
        """
        if not lead_id:
            logger.warning(
                "Cannot add bot-blocked note: no lead_id for conversation=%s",
                conversation_id,
            )
            return
        try:
            redis = get_redis()
            dedup_key = f"notified:bot_blocked:{conversation_id}"
            just_set = await redis.set(dedup_key, "1", nx=True, ex=86400)
            if not just_set:
                logger.debug(
                    "Bot-blocked note already added recently, skipping: conversation=%s",
                    conversation_id,
                )
                return

            await self.amocrm.add_lead_note(
                lead_id=lead_id,
                text=(
                    "[!] Клиент заблокировал бота в Telegram. "
                    "Сообщения ему не доставляются, пока он не разблокирует бота."
                ),
            )
            logger.info(
                "Bot-blocked note added to lead=%s (conversation=%s)",
                lead_id,
                conversation_id,
            )
        except Exception as e:
            logger.error(
                "Failed to add bot-blocked note: lead=%s, conversation=%s, error=%s",
                lead_id,
                conversation_id,
                e,
            )

    async def _notify_manager_voice_forbidden(
        self, conversation_id: str, lead_id: int | None
    ) -> None:
        """
        Добавить примечание к сделке: клиент запретил приём голосовых сообщений.

        Определяется по ответу Telegram Bot API через relay: "400: Bad
        Request: VOICE_MESSAGES_FORBIDDEN" — клиент в настройках приватности
        Telegram отключил приём голосовых от ботов/незнакомых аккаунтов.
        Другие типы сообщений (текст, фото, видео, файлы) при этом
        доставляются нормально — запрет касается только голосовых.

        Не добавляет примечание чаще раза в сутки на один диалог.

        Args:
            conversation_id: UUID чата в amojo (для dedup-ключа и логов)
            lead_id: ID сделки в AmoCRM
        """
        if not lead_id:
            logger.warning(
                "Cannot add voice-forbidden note: no lead_id for conversation=%s",
                conversation_id,
            )
            return
        try:
            redis = get_redis()
            dedup_key = f"notified:voice_forbidden:{conversation_id}"
            just_set = await redis.set(dedup_key, "1", nx=True, ex=86400)
            if not just_set:
                logger.debug(
                    "Voice-forbidden note already added recently, skipping: conversation=%s",
                    conversation_id,
                )
                return

            await self.amocrm.add_lead_note(
                lead_id=lead_id,
                text=(
                    "[!] Клиент запретил приём голосовых сообщений в Telegram "
                    "(настройки приватности). Отправьте текст, фото или файл "
                    "вместо голосового — они доставляются без ограничений."
                ),
            )
            logger.info(
                "Voice-forbidden note added to lead=%s (conversation=%s)",
                lead_id,
                conversation_id,
            )
        except Exception as e:
            logger.error(
                "Failed to add voice-forbidden note: lead=%s, conversation=%s, error=%s",
                lead_id,
                conversation_id,
                e,
            )

    async def close(self) -> None:
        """Закрыть все соединения."""
        await self.amocrm.close()
        await self.salebot.close()
        await self.storage.close()
        logger.info("ConversationManager connections closed")

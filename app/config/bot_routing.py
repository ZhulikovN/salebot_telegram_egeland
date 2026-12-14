"""Маршрутизация ботов Salebot: воронка, этап и название сделки."""
from dataclasses import dataclass, field

from app.settings import settings

# Тег, который ставится на ВСЕ сделки из этой интеграции (Salebot-pro).
SALEBOT_PRO_TAG_ID: int = 929163

# Тег "РОДИТЕЛЬ" — ставится при создании сделки из Instagram-аккаунтов
# bio_el_oge, russichka_oge_ell, matematica_oge_ell.
PARENT_TAG_ID: int = 946329

# Куда переносится сделка el_oge_diagnostika_bot при старте el_personal_bot
# по deeplink ?start=diag_* (см. diag_start в
# ConversationManager.handle_salebot_message, app/services/conversation_manager.py).
# Это единственный путь переноса — событие lead_event (app/api/lead_webhook.py,
# app/workers/worker.py.process_lead_event) сделку больше НЕ переносит:
# договорено с Григорием Коневым 25.09.2026, чтобы не было двух независимых
# путей переноса одной сделки (риск откатить уже продвинутую менеджером
# сделку или получить дубль, если склейка с el_personal_bot не успела
# произойти). Старые кнопки "Получить консультацию" в уже отправленных
# сообщениях/PDF Григорий переводит на тот же deeplink на своей стороне.
EL_OGE_DIAGNOSTIKA_CONSULT_PIPELINE_ID: int = 9472270
EL_OGE_DIAGNOSTIKA_CONSULT_STATUS_ID: int = 75778594

# Маппинг "класс" (число 7-11) → enum_id поля "Класс" (settings.FIELD_GRADE, id=809893)
# для события lead_event. Те же enum_id, что и в _COMMON_FIELD_TRIGGERS ниже.
EL_OGE_DIAGNOSTIKA_GRADE_ENUM: dict[int, int] = {
    7: 1378765,
    8: 1378767,
    9: 1374871,
    10: 1374873,
    11: 1374875,
}

# Боты, сообщения которых уходят в низкоприоритетную очередь (tasks:vk_low),
# чтобы массовая рассылка через них не блокировала обработку остальных
# мессенджеров (Telegram, Instagram) при высокой нагрузке.
LOW_PRIORITY_BOT_NAMES: frozenset[str] = frozenset({"203482421"})  # ВК — Общая группа ЕГЭ/ОГЭ

# Общие триггеры для обновления полей сделки по тексту кнопки.
# Формат: (точный_текст_кнопки, field_id_в_amo, enum_id_в_amo).
# Поле 809891 "Инициатор сделки", поле 809893 "Класс".
_COMMON_FIELD_TRIGGERS: tuple[tuple[str, int, int], ...] = (
    ("Родитель",  809891, 1374865),
    ("Ученик",    809891, 1374867),
    ("7 класс",   809893, 1378765),
    ("8 класс",   809893, 1378767),
    ("9 класс",   809893, 1374871),
    ("10 класс",  809893, 1374873),
    ("11 класс",  809893, 1374875),
)

# Ранги этапов воронки "ТГ БОТы" (id 9472270) для запрета движения сделки назад.
# Правило: бот двигает сделку только если ранг целевого этапа >= ранга текущего.
# Ранги выведены из правил запрета движения назад (ТЗ).
_TG_BOTS_STAGE_ORDER: dict[int, int] = {
    75778598: 0,  # В работе
    75778626: 1,  # Ответ
    75778630: 2,  # Выставил оффер
    75778634: 3,  # Бесплатная польза
    75778638: 3,  # Родители
    75778642: 3,  # Ушёл в игнор
    75778646: 3,  # Вышел на связь
    75778650: 3,  # Забронировали место
    75778654: 3,  # Бронь 10 класс
    75778658: 3,  # Реквизиты выставлены
    81046786: 4,  # МАТКАП
    75778662: 4,  # Задержка оплаты
    142:      4,  # Успешно реализовано
    143:      4,  # Закрыто и не реализовано
}

# Триггеры движения по этапам воронки "ТГ БОТы" (id 9472270) — ТЗ от
# 28.09.2026. Полностью заменяют старую логику (названия кнопок в боте
# изменились, сделки перестали двигаться). Названия кнопок скопированы из
# ТЗ буквально — в некоторых словах вместо кириллических букв стоят
# латинские (например "Кyпить курс" и "Купить кyрс" — это два РАЗНЫХ текста
# с разными английскими буквами внутри, не опечатка), т.к. это нужно самому
# боту. Менять буквы на кириллические нельзя — сравнение точное, по строке.
# Правило "не двигать назад" обеспечивается через stage_order=_TG_BOTS_STAGE_ORDER
# (ранги: 75778626=1, 75778630=2, 75778658=3 — уже заданы выше).
_SALES_PIPELINE_TRIGGERS: tuple[tuple[str, int, int], ...] = (
    # → этап 75778626 ("Ответ")
    ("Узнать о курсе",      9472270, 75778626),
    ("Узнать подробности",  9472270, 75778626),
    ("Узнать о подготовке", 9472270, 75778626),
    ("Задать вопрос",       9472270, 75778626),
    ("Другой вопрос",       9472270, 75778626),
    ("Есть вопросы",        9472270, 75778626),
    ("Позвать человека",    9472270, 75778626),
    ("Позвать менеджера",   9472270, 75778626),
    # → этап 75778630 ("Выставил оффер")
    ("Узнать цены",       9472270, 75778630),
    ("Переходим к ценам", 9472270, 75778630),
    ("Перейти к ценам",   9472270, 75778630),
    ("Идем к ценам",      9472270, 75778630),
    ("Кyпить курс",       9472270, 75778630),  # латинская "y" в "Кyпить"
    # → этап 75778658 ("Реквизиты выставлены")
    ("Купить кyрс",            9472270, 75778658),  # латинская "y" в "кyрс"
    ("Хочу 1 предмет",         9472270, 75778658),
    ("Хочу комплексно",        9472270, 75778658),
    ("Оставим 1 предмет",      9472270, 75778658),
    ("Хочу 2 предмета",        9472270, 75778658),
    ("Оставим 2 предмета",     9472270, 75778658),
    ("Запишусь на 3 предмета", 9472270, 75778658),
    ("Беру 3 предмета",        9472270, 75778658),
    ("Беру 4 предмета",        9472270, 75778658),
    ("Залетаю на 2 предмета",  9472270, 75778658),
    ("Залетаю на 3 предмета",  9472270, 75778658),
    ("Залетаю на 4 предмета",  9472270, 75778658),
)


@dataclass(frozen=True)
class BotConfig:
    """Конфигурация бота для создания сделки в AmoCRM."""

    pipeline_id: int
    status_id: int
    lead_name: str
    # Теги, которые ставятся на сделку при каждом создании новой беседы из этого бота.
    # Формат: tuple[tag_id, ...].
    default_tags: tuple[int, ...] = field(default=())
    # Маппинг: (lowercase-ключевое слово, tag_id в AmoCRM).
    # Если сообщение содержит ключевое слово — тег добавляется к сделке по ID.
    keywords: tuple[tuple[str, int], ...] = field(default=())
    # Если задан — новая сделка создаётся только когда сообщение содержит
    # хотя бы одно из этих слов (lowercase). Если диалог уже существует —
    # сообщения доставляются в любом случае.
    create_keywords: tuple[str, ...] = field(default=())
    # ID поля контакта для хранения platform_id.
    # None = дефолт (FIELD_TG_ID). Для Max нужно FIELD_MAX_USER_ID.
    platform_id_field: int | None = field(default=None)
    # Триггеры обновления select-полей сделки по точному тексту кнопки.
    # Формат: (текст_кнопки, field_id, enum_id).
    # По умолчанию применяются общие триггеры для всех ботов.
    field_triggers: tuple[tuple[str, int, int], ...] = field(default=_COMMON_FIELD_TRIGGERS)
    # Триггеры перемещения сделки в другую воронку/этап по точному тексту кнопки.
    # Формат: (текст_кнопки, pipeline_id, status_id).
    # Перемещение происходит только один раз — если сделка уже в целевой воронке, пропускается.
    pipeline_triggers: tuple[tuple[str, int, int], ...] = field(default=())
    # Ранги этапов воронки для запрета движения сделки назад по pipeline_triggers.
    # Формат: {status_id: rank}. None = гард выключен (движение в любую сторону).
    # Гард применяется только когда текущая и целевая воронка совпадают.
    stage_order: dict[int, int] | None = field(default=None)
    # Ставить задачу "Контроль" ответственному по сделке, когда клиент
    # перезапускает бота (бот заново присылает блок приветствия в уже
    # существующий диалог). См. ConversationManager._maybe_create_restart_task.
    restart_task: bool = field(default=False)
    # Фиксированное значение utm_source для сделок этого бота (по ТЗ).
    # Если задано — всегда записывается в utm_source при создании сделки,
    # вместо значения из Salebot. У остальных ботов None — ничего не меняется.
    utm_source: str | None = field(default=None)

    def with_utm_defaults(self, utm_data: dict | None) -> dict | None:
        """Вернуть utm_data с фиксированным utm_source бота. Если у бота он не задан — utm_data без изменений."""
        if not self.utm_source:
            return utm_data
        merged = dict(utm_data or {})
        merged["utm_source"] = self.utm_source
        return merged


# Конфигурация для каждого бота.
# Ключ — значение поля client.group из вебхука Salebot (название бота).
_BOT_CONFIGS: dict[str, BotConfig] = {
    # Тестовый бот с переносом воронки по кнопкам
    # TODO: заменить "test_el_salebot" на реальное имя бота из логов (bot=... в SALEBOT_RAW)
    "test_el_salebot": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID,
        status_id=settings.AMOCRM_STATUS_ID,
        lead_name="",
        keywords=(
            ("есть вопрос",             905921),   # тег ЕСТЬ ВОПРОС
            ("присоединиться к курсу",  917405),   # тег ПРИСОЕДИНИТЬСЯ К КУРСУ
        ),
        pipeline_triggers=(
            ("Есть вопрос",             10195498, 86072578),
            ("Присоединиться к курсу",  10195498, 86072582),
        ),
    ),
    # Max messenger
    "409020925": BotConfig(
        pipeline_id=4423755,
        status_id=87906726,
        lead_name="Заявка: Мах - Алиса РОП - Перегон",
        platform_id_field=settings.FIELD_MAX_USER_ID,
        default_tags=(914873, 926819),  # max, el_gettouch_bot
    ),
    "258057137": BotConfig(
        pipeline_id=4423755,
        status_id=79839682,
        lead_name="Заявка: Max - ПОЛИНА РОП - Перегон",
        platform_id_field=settings.FIELD_MAX_USER_ID,
        default_tags=(914873, 924885),  # max, max_egeland_connect_bot
    ),
    "278172561": BotConfig(
        pipeline_id=4423755,
        status_id=87768358,
        lead_name="Заявка: Max - СВЕТА РОП - Перегон",
        platform_id_field=settings.FIELD_MAX_USER_ID,
        default_tags=(914873, 924871),  # max, egeland_connection_bot
    ),
    "298311406": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID_LEADS,
        status_id=settings.AMOCRM_STATUS_ID_LEADS,
        lead_name="Заявка: MAX - Flocktory - @egeland_edu_bot",
        platform_id_field=settings.FIELD_MAX_USER_ID,
    ),
    "301899084": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID_LEADS,
        status_id=settings.AMOCRM_STATUS_ID_LEADS,
        lead_name="Заявка: MAX - RIS.Promo - @egeland_eduwith_bot",
        platform_id_field=settings.FIELD_MAX_USER_ID,
    ),
    # Max — el_personal_bot (Group ID: 366667105)
    "366667105": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: MAX - @el_personal_bot",
        platform_id_field=settings.FIELD_MAX_USER_ID,
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    # Instagram
    "bio_el_oge": BotConfig(
        pipeline_id=9472270,
        status_id=75778594,
        lead_name="Заявка: IG - bio_el_oge",
        default_tags=(681886, PARENT_TAG_ID),  # instagram, РОДИТЕЛЬ
        platform_id_field=settings.FIELD_IG_USERNAME,
        create_keywords=("курс",),
    ),
    "russichka_oge_ell": BotConfig(
        pipeline_id=9472270,
        status_id=75778594,
        lead_name="Заявка: IG - russichka_oge_ell",
        default_tags=(681886, PARENT_TAG_ID),  # instagram, РОДИТЕЛЬ
        platform_id_field=settings.FIELD_IG_USERNAME,
        create_keywords=("курс",),
    ),
    "matematica_oge_ell": BotConfig(
        pipeline_id=9472270,
        status_id=75778594,
        lead_name="Заявка: IG - matematica_oge_ell",
        default_tags=(681886, PARENT_TAG_ID),  # instagram, РОДИТЕЛЬ
        platform_id_field=settings.FIELD_IG_USERNAME,
        create_keywords=("курс",),
    ),
    "mikhail_matematik": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID_IG_MIKHAIL,
        status_id=settings.AMOCRM_STATUS_ID_IG_MIKHAIL,
        lead_name="Заявка: IG - mikhail_matematik",
        default_tags=(681886,),  # тег "instagram"
        platform_id_field=settings.FIELD_IG_USERNAME,
        keywords=(
            ("диагностика", 916729),
            ("курс", 737540),
        ),
    ),
    # ВКонтакте — Общая группа ЕГЭ и ОГЭ (Group ID: 203482421).
    # Этот бот-идентификатор также используется в salebot_webhook.py/queue.py
    # для маршрутизации в низкоприоритетную очередь (VK_LOW_PRIORITY_BOT_NAMES),
    # чтобы массовые ВК-рассылки не блокировали Telegram/Instagram и др.
    "203482421": BotConfig(
        pipeline_id=10195498,
        status_id=80731234,
        lead_name="Заявка: ВК - Общая группа - ЕГЭ и ОГЭ",
        default_tags=(656132,),  # тег "vk"
        platform_id_field=settings.FIELD_VK_ID,
    ),
    # ВКонтакте — "Михаил Математик для средней школы" (Group ID: 233026270).
    "233026270": BotConfig(
        pipeline_id=10243538,
        status_id=81078194,
        lead_name="Заявка: ВК - Михаил Математика",
        platform_id_field=settings.FIELD_VK_ID,  # поле контакта "Id страницы ВК" (814023)
        utm_source="vk_mik_mat",
    ),
    "skidki_el_bot": BotConfig(
        pipeline_id=10195498,
        status_id=80731234,
        lead_name="Заявка: TG - @skidki_el_bot",
        pipeline_triggers=(
            ("Вызвать менеджера", 9472270, 75778594),
        ),
    ),
    "demo2_el_bot": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID,
        status_id=settings.AMOCRM_STATUS_ID,
        lead_name="Заявка: TG - @demo2_el_bot",
        default_tags=(660360,),  # тег "telegram"
        pipeline_triggers=(
            ("Позвать менеджера", 9472270, 75778594),
        ),
    ),
    "el_efir_bot": BotConfig(
        pipeline_id=10849334,
        status_id=85382934,
        lead_name="Заявка: TG - @el_efir_bot",
        default_tags=(660360,),  # тег "telegram"
    ),
    "el_diagnostic_bot": BotConfig(
        pipeline_id=10243538,
        status_id=81078194,
        lead_name="Заявка: TG - @el_diagnostic_bot",
        pipeline_triggers=(
            ("Отправить телефон", 10243538, 81078194),
        ),
    ),
    "el_oge_diagnostika_bot": BotConfig(
        # Тестовая воронка — сюда попадает сделка с первого касания (та же
        # воронка/этап, что и у skidki_el_bot, ВК-бота, El_School_Ege_bot).
        # Перенос в EL_OGE_DIAGNOSTIKA_CONSULT_PIPELINE_ID/STATUS_ID происходит
        # не отсюда, а при старте el_personal_bot по deeplink diag_start (см.
        # ConversationManager.handle_salebot_message) — единственный путь,
        # событие lead_event (app/api/lead_webhook.py) сделку не переносит
        # (договорено с Григорием Коневым 25.09.2026, старые кнопки/PDF он
        # переводит на тот же deeplink на своей стороне).
        pipeline_id=10195498,
        status_id=80731234,
        lead_name="Заявка: TG - @el_oge_diagnostika_bot",
    ),
    "El_School_Ege_bot": BotConfig(
        pipeline_id=10243538,
        status_id=81078194,
        lead_name="Заявка: TG - @El_School_Ege_bot",
        pipeline_triggers=(
            ("Отправить номер",      10243538, 81078194),
            ("Записываюсь на курс", 10243538, 81078194),
        ),
    ),
    "el_gettouch_bot": BotConfig(
        pipeline_id=4423755,
        status_id=87906726,
        lead_name="Заявка: TG - Алиса РОП - Перегон",
        default_tags=(660360, 926819),  # telegram, el_gettouch_bot
    ),
    "el_connect_bot": BotConfig(
        pipeline_id=4423755,
        status_id=79839682,
        lead_name="Заявка: TG - ПОЛИНА РОП - Перегон",
        default_tags=(660360, 924883),  # telegram, tg_el_connect_bot
    ),
    "el_connetbot": BotConfig(
        pipeline_id=4423755,
        status_id=87768358,
        lead_name="Заявка: TG - СВЕТА РОП - Перегон",
        default_tags=(660360, 924857),  # telegram, tg_el_connetbot
    ),
    "el_eduwith_bot": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID_LEADS,
        status_id=settings.AMOCRM_STATUS_ID_LEADS,
        lead_name="Заявка: TG - Flocktory - @el_eduwith_bot",
    ),
    "el_edu_with_bot": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID_LEADS,
        status_id=settings.AMOCRM_STATUS_ID_LEADS,
        lead_name="Заявка: TG - RIS.Promo - @el_edu_with_bot",
    ),
    "el_edu_withbot": BotConfig(
        pipeline_id=settings.AMOCRM_PIPELINE_ID_LEADS,
        status_id=settings.AMOCRM_STATUS_ID_LEADS,
        lead_name="Заявка: TG - ТелеМаркетинг - @el_edu_withbot",
    ),
    "el_personal_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_personal_bot",
        restart_task=True,
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
        keywords=(
            ("купить курс",        907137),   # тег КУПИТЬ КУРС
            ("узнать подробности", 914269),   # тег УЗНАТЬ ПОДРОБНОСТИ
            ("позвать человека",   905921),   # тег ЕСТЬ ВОПРОС
            ("есть вопросики",     905921),   # тег ЕСТЬ ВОПРОС
            ("есть вопрос",        905921),   # тег ЕСТЬ ВОПРОС
            # старые ключевые слова
            ("есть вопросики",     917969),
            ("узнать подробности", 917971),
            ("занять место",       917973),
            ("я уже учусь в el",   906975),   # тег УЧУСЬ В EL
        ),
        field_triggers=_COMMON_FIELD_TRIGGERS + (
            # Новые кнопки класса (смешанные кириллица/латиница, скопировано из ТЗ точно)
            ("11 клaсс", 809893, 1374875),  # → 11 класс
            ("11 клаcc", 809893, 1374875),
            ("10 клaсс", 809893, 1374873),  # → 10 класс
            ("10 клаcc", 809893, 1374873),
            ("9 клaсс",  809893, 1374871),  # → 9 класс
            ("9 клаcc",  809893, 1374871),
            ("8 клаcc",  809893, 1378767),  # → 8 класс
            ("8 клaсс",  809893, 1378767),
            # Старые кнопки — оставлены для совместимости с ранее выданными клавиатурами
            ("Перешел в 11 класс",    809893, 1374875),
            ("Перехожу в 11 класс",   809893, 1374875),
            ("Перехожу в 11-й класс", 809893, 1374875),
            ("Перешел в 10 класс",    809893, 1374873),
            ("Перехожу в 10 класс",   809893, 1374873),
            ("Перехожу в 10-й класс", 809893, 1374873),
            ("Перешел в 9 класс",     809893, 1374871),
            ("Перехожу в 9 класс",    809893, 1374871),
            ("Перехожу в 9-й класс",  809893, 1374871),
            ("Перешел в 8 класс",     809893, 1378767),
            ("Перехожу в 8 класс",    809893, 1378767),
            ("Перехожу в 8-й класс",  809893, 1378767),
        ),
    ),
    "el_oge_math_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_oge_math_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    "el_oge_rus_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_oge_rus_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    "el_history_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_history_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    "el_ege_masha_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_ege_masha_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    "el_ege_gelya_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_ege_gelya_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    "el_asya_bot": BotConfig(
        pipeline_id=9472270,
        status_id=90260570,
        lead_name="Заявка: TG - @el_asya_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
    "el_personal_oge_bot": BotConfig(
        pipeline_id=9472270,
        status_id=75778598,
        lead_name="Заявка: TG - @el_personal_oge_bot",
        pipeline_triggers=_SALES_PIPELINE_TRIGGERS,
        stage_order=_TG_BOTS_STAGE_ORDER,
    ),
}

# Конфиг по умолчанию для всех остальных ботов (test_el_salebot и прочие)
_DEFAULT_BOT_CONFIG = BotConfig(
    pipeline_id=settings.AMOCRM_PIPELINE_ID,
    status_id=settings.AMOCRM_STATUS_ID,
    lead_name="",  # будет сформировано в create_lead из bot_name
)


def get_bot_config(bot_name: str) -> BotConfig:
    """
    Получить конфигурацию бота по его названию.

    Args:
        bot_name: Название бота (client.group из Salebot webhook)

    Returns:
        BotConfig с pipeline_id, status_id и lead_name.
        Для неизвестных ботов возвращает дефолтный конфиг.
    """
    return _BOT_CONFIGS.get(bot_name, _DEFAULT_BOT_CONFIG)

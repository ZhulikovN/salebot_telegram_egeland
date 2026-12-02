"""Хранилище для маппинга диалогов Salebot ↔ amoCRM."""
import logging
from datetime import datetime, timedelta

from sqlalchemy import BigInteger, Index, Integer, String, Text, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from app.settings import settings

logger = logging.getLogger(__name__)


class Base(DeclarativeBase):
    """Базовый класс для всех моделей."""

    pass


class Conversation(Base):
    """
    Модель диалога Salebot ↔ amoCRM.

    Хранит связь между:
    - (platform_id, bot_name) и conversation_id (UUID чата в amojo)
    - Контактом и сделкой в amoCRM
    - salebot_client_id для отправки ответов

    Уникальность: одна запись на пару (клиент + бот).
    """

    __tablename__ = "conversations"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)

    # Идентификаторы
    conversation_id: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    salebot_client_id: Mapped[int] = mapped_column(Integer, nullable=False)
    platform_id: Mapped[str] = mapped_column(String(255), nullable=False)
    contact_id: Mapped[int] = mapped_column(Integer, nullable=False)
    lead_id: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # Данные клиента
    client_name: Mapped[str | None] = mapped_column(Text, nullable=True)
    tg_username: Mapped[str | None] = mapped_column(String(255), nullable=True)
    bot_name: Mapped[str] = mapped_column(String(255), nullable=False)

    # Метаданные
    first_message_at: Mapped[datetime] = mapped_column(nullable=False)
    last_message_at: Mapped[datetime] = mapped_column(nullable=False)
    messages_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    # Временные метки
    created_at: Mapped[datetime] = mapped_column(nullable=False)
    updated_at: Mapped[datetime] = mapped_column(nullable=False)

    __table_args__ = (
        Index("idx_conversation_id", "conversation_id"),
        Index("idx_platform_id", "platform_id"),
        Index("idx_salebot_client_id", "salebot_client_id"),
        Index("idx_contact_id", "contact_id"),
        # Уникальность: один диалог на пару (клиент + бот)
        Index("idx_platform_bot", "platform_id", "bot_name", unique=True),
    )


class BotFirstBlock(Base):
    """
    Первый блок воронки бота, который бот прислал клиенту.

    Нужна для определения перезапуска бота: блок, который бот присылает
    первым большинству новых клиентов, считается приветствием, и его повторное
    появление у клиента с уже существующим диалогом значит перезапуск.
    Уникальность: одна запись на пару (бот + клиент).
    """

    __tablename__ = "bot_first_blocks"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    bot_name: Mapped[str] = mapped_column(String(255), nullable=False)
    platform_id: Mapped[str] = mapped_column(String(255), nullable=False)
    block_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(nullable=False)

    __table_args__ = (
        Index("idx_bot_first_blocks_bot_platform", "bot_name", "platform_id", unique=True),
        Index("idx_bot_first_blocks_bot_block", "bot_name", "block_id"),
    )


class ConversationStorage:
    """Хранилище для связки диалогов Salebot и чатов amoCRM."""

    def __init__(self) -> None:
        """Инициализация хранилища с собственным engine."""
        self.engine = create_async_engine(
            settings.postgres_url,
            echo=False,
            pool_size=10,
            max_overflow=20,
            pool_timeout=60,
            pool_pre_ping=True,
            pool_recycle=3600,
        )
        self.AsyncSessionLocal = async_sessionmaker(
            self.engine, class_=AsyncSession, expire_on_commit=False
        )

    async def init_database(self) -> None:
        """Создать таблицы если их нет."""
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        logger.info("Database tables created")

    async def get_by_platform_id(
        self, platform_id: str, bot_name: str
    ) -> "Conversation | None":
        """
        Найти диалог по паре (platform_id, bot_name).

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота

        Returns:
            Модель диалога или None
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.platform_id == platform_id,
                    Conversation.bot_name == bot_name,
                )
            )
            return result.scalars().first()

    async def get_by_conversation_id(self, conversation_id: str) -> "Conversation | None":
        """
        Найти диалог по conversation_id (UUID чата).

        Args:
            conversation_id: UUID чата в amojo

        Returns:
            Модель диалога или None
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(Conversation.conversation_id == conversation_id)
            )
            return result.scalars().first()

    async def create_conversation(
        self,
        conversation_id: str,
        salebot_client_id: int,
        platform_id: str,
        contact_id: int,
        lead_id: int | None,
        client_name: str,
        tg_username: str | None,
        bot_name: str,
    ) -> "Conversation":
        """
        Создать новую запись о диалоге.

        Если запись с парой (platform_id, bot_name) уже существует — вернуть её.

        Args:
            conversation_id: UUID чата в amojo
            salebot_client_id: client.id из Salebot webhook
            platform_id: TG ID клиента
            contact_id: ID контакта в amoCRM
            lead_id: ID сделки в amoCRM
            client_name: Имя клиента
            tg_username: Telegram username (без @)
            bot_name: Название бота

        Returns:
            Созданная или существующая модель диалога
        """
        existing = await self.get_by_platform_id(platform_id, bot_name)
        if existing:
            logger.info(
                "Conversation already exists: platform_id=%s, bot_name=%s",
                platform_id,
                bot_name,
            )
            return existing

        now = datetime.now()

        conversation = Conversation(
            conversation_id=conversation_id,
            salebot_client_id=salebot_client_id,
            platform_id=platform_id,
            contact_id=contact_id,
            lead_id=lead_id,
            client_name=client_name,
            tg_username=tg_username,
            bot_name=bot_name,
            first_message_at=now,
            last_message_at=now,
            messages_count=0,
            created_at=now,
            updated_at=now,
        )

        async with self.AsyncSessionLocal() as session:
            session.add(conversation)
            await session.commit()
            await session.refresh(conversation)

        logger.info(
            "Conversation created: id=%s, conversation_id=%s, platform_id=%s, bot_name=%s",
            conversation.id,
            conversation_id,
            platform_id,
            bot_name,
        )

        return conversation

    async def increment_message_count(self, conversation_id: str) -> None:
        """
        Увеличить счетчик сообщений и обновить last_message_at.

        Args:
            conversation_id: UUID чата
        """
        now = datetime.now()

        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(Conversation.conversation_id == conversation_id)
            )
            conversation = result.scalars().first()

            if conversation:
                conversation.messages_count += 1
                conversation.last_message_at = now
                conversation.updated_at = now
                await session.commit()

                logger.debug(
                    "Message count incremented: %s (count=%d)",
                    conversation_id,
                    conversation.messages_count,
                )

    async def delete_by_platform_id(self, platform_id: str, bot_name: str) -> bool:
        """
        Удалить запись диалога по паре (platform_id, bot_name).

        Вызывается когда привязанная сделка закрыта — чтобы при следующем
        сообщении клиента создался новый диалог с новой сделкой.

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота

        Returns:
            True если запись была удалена, False если не найдена
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.platform_id == platform_id,
                    Conversation.bot_name == bot_name,
                )
            )
            conversation = result.scalars().first()

            if not conversation:
                return False

            await session.delete(conversation)
            await session.commit()

            logger.info(
                "Conversation deleted (lead closed): platform_id=%s, bot_name=%s",
                platform_id,
                bot_name,
            )
            return True

    async def update_lead_id(
        self, platform_id: str, bot_name: str, new_lead_id: int
    ) -> bool:
        """
        Обновить lead_id диалога и сбросить messages_count.

        Вызывается когда клиент пишет после закрытия сделки —
        создаём новую сделку, но переиспользуем существующий amojo-чат.

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            new_lead_id: ID новой сделки в amoCRM

        Returns:
            True если обновлено, False если запись не найдена
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.platform_id == platform_id,
                    Conversation.bot_name == bot_name,
                )
            )
            conversation = result.scalars().first()
            if not conversation:
                return False
            conversation.lead_id = new_lead_id
            conversation.messages_count = 0
            conversation.updated_at = datetime.now()
            await session.commit()
            logger.info(
                "Conversation lead_id updated: platform_id=%s, bot_name=%s, new_lead_id=%s",
                platform_id,
                bot_name,
                new_lead_id,
            )
            return True

    async def update_contact_id(
        self, platform_id: str, bot_name: str, new_contact_id: int
    ) -> bool:
        """
        Обновить contact_id диалога.

        Вызывается когда контакт был поглощён через NOVA merge и найден новый
        выживший контакт по platform_id.

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            new_contact_id: ID нового (выжившего) контакта в amoCRM

        Returns:
            True если обновлено, False если запись не найдена
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.platform_id == platform_id,
                    Conversation.bot_name == bot_name,
                )
            )
            conversation = result.scalars().first()
            if not conversation:
                return False
            conversation.contact_id = new_contact_id
            conversation.updated_at = datetime.now()
            await session.commit()
            logger.info(
                "Conversation contact_id updated: platform_id=%s, bot_name=%s, new_contact_id=%s",
                platform_id,
                bot_name,
                new_contact_id,
            )
            return True

    async def update_salebot_client_id(
        self, platform_id: str, bot_name: str, new_salebot_client_id: int
    ) -> bool:
        """
        Обновить salebot_client_id диалога.

        Вызывается как fallback когда Salebot вернул 404 client_not_found для
        сохранённого id (сам client_id у Salebot со временем может поменяться
        для того же platform_id — например, при их внутреннем слиянии
        дублей клиента) — ищем актуальный через load_client() по platform_id
        и сохраняем его сюда, чтобы не долбить мёртвый id повторно.

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            new_salebot_client_id: Актуальный client_id, полученный от Salebot

        Returns:
            True если обновлено, False если запись не найдена
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.platform_id == platform_id,
                    Conversation.bot_name == bot_name,
                )
            )
            conversation = result.scalars().first()
            if not conversation:
                return False
            conversation.salebot_client_id = new_salebot_client_id
            conversation.updated_at = datetime.now()
            await session.commit()
            logger.info(
                "Conversation salebot_client_id updated: platform_id=%s, bot_name=%s, "
                "new_salebot_client_id=%s",
                platform_id,
                bot_name,
                new_salebot_client_id,
            )
            return True

    async def update_conversation_id(
        self, platform_id: str, bot_name: str, new_conversation_id: str
    ) -> bool:
        """
        Обновить conversation_id диалога.

        Вызывается как fallback когда amojo-чат был удалён вручную
        и пришлось создать новый.

        Args:
            platform_id: Telegram ID клиента
            bot_name: Название бота
            new_conversation_id: UUID нового чата в amojo

        Returns:
            True если обновлено, False если запись не найдена
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.platform_id == platform_id,
                    Conversation.bot_name == bot_name,
                )
            )
            conversation = result.scalars().first()
            if not conversation:
                return False
            conversation.conversation_id = new_conversation_id
            conversation.updated_at = datetime.now()
            await session.commit()
            logger.info(
                "Conversation conversation_id updated: platform_id=%s, bot_name=%s, new_conversation_id=%s",
                platform_id,
                bot_name,
                new_conversation_id,
            )
            return True

    async def get_recent_with_lead(self, max_age_hours: int = 2) -> list["Conversation"]:
        """
        Получить диалоги с привязанной сделкой, созданные не позднее max_age_hours назад.

        Используется фоновым воркером дозаполнения UTM: окно само "сдвигается" —
        диалоги старше max_age_hours перестают попадать в выборку и больше не
        проверяются, независимо от того, удалось ли дозаполнить UTM или нет.

        Args:
            max_age_hours: Возраст диалога в часах, дальше которого не проверяем

        Returns:
            Список диалогов с lead_id, созданных в пределах окна
        """
        cutoff = datetime.now() - timedelta(hours=max_age_hours)

        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(Conversation).where(
                    Conversation.created_at >= cutoff,
                    Conversation.lead_id.is_not(None),
                )
            )
            return list(result.scalars().all())

    async def register_first_block(
        self, bot_name: str, platform_id: str, block_id: int
    ) -> bool:
        """
        Запомнить первый блок воронки, который бот прислал клиенту.

        Args:
            bot_name: Название бота
            platform_id: Telegram ID клиента
            block_id: ID блока бота (message_id из вебхука Salebot)

        Returns:
            True если запись создана (это первый блок клиента у нас),
            False если у клиента уже был сохранён первый блок.
        """
        async with self.AsyncSessionLocal() as session:
            stmt = (
                pg_insert(BotFirstBlock)
                .values(
                    bot_name=bot_name,
                    platform_id=platform_id,
                    block_id=block_id,
                    created_at=datetime.now(),
                )
                .on_conflict_do_nothing(index_elements=["bot_name", "platform_id"])
                .returning(BotFirstBlock.id)
            )
            result = await session.execute(stmt)
            inserted = result.scalar_one_or_none() is not None
            await session.commit()
            return inserted

    async def get_entry_block_ids(
        self, bot_name: str, min_clients: int, min_share: float
    ) -> set[int]:
        """
        Получить входные блоки (приветствия) бота.

        Блок считается входным, если его первым получили не меньше min_clients
        разных клиентов бота и их доля среди всех клиентов бота не меньше min_share.

        Args:
            bot_name: Название бота
            min_clients: Минимум разных клиентов, получивших блок первым
            min_share: Минимальная доля клиентов (0..1)

        Returns:
            Множество block_id входных блоков (пустое, если данных мало)
        """
        async with self.AsyncSessionLocal() as session:
            result = await session.execute(
                select(BotFirstBlock.block_id, func.count())
                .where(BotFirstBlock.bot_name == bot_name)
                .group_by(BotFirstBlock.block_id)
            )
            rows = result.all()

        total = sum(count for _, count in rows)
        if not total:
            return set()
        return {
            block_id
            for block_id, count in rows
            if count >= min_clients and count / total >= min_share
        }

    async def close(self) -> None:
        """Закрыть все соединения с БД."""
        await self.engine.dispose()
        logger.info("Database connections closed")


def get_conversation_storage() -> ConversationStorage:
    """
    Создать новый экземпляр хранилища.

    Каждый воркер/процесс должен иметь свой экземпляр ConversationStorage
    с собственным connection pool.

    Returns:
        Новый экземпляр ConversationStorage с отдельным connection pool
    """
    return ConversationStorage()

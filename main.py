"""Пересылка .txt-файлов между чатами мессенджера MAX (maxapi==1.2.5).

Бот работает через Long Polling: слушает чат SOURCE_CHAT_ID, находит в
сообщении вложение-файл с расширением .txt (без учёта регистра) и отправляет
его в DEST_CHAT_ID с подписью: имя файла, название чата-источника
(SOURCE_CHAT_NAME, по умолчанию GRADE_DRAWINGS), фиксированное имя отправителя
(CAPTION_SENDER_NAME, по умолчанию «Евгений Скрипник Геодезист»), дата и время
исходного сообщения (в часовом поясе CAPTION_UTC_OFFSET_HOURS, по умолчанию
UTC+3) и текст сообщения (если он есть). Реальный отправитель сообщения в
подписи не используется.
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import signal
import sys
import tempfile
import time
from collections import deque
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from maxapi import Bot, Dispatcher
from maxapi.enums.sender_action import SenderAction
from maxapi.enums.upload_type import UploadType
from maxapi.exceptions.base import MaxError
from maxapi.exceptions.download_file import DownloadFileError
from maxapi.exceptions.max import (
    InvalidToken,
    MaxApiError,
    MaxConnection,
)
from maxapi.types.attachments.file import File
from maxapi.types.attachments.upload import AttachmentPayload, AttachmentUpload
from maxapi.types.input_media import InputMedia
from maxapi.types.updates.bot_added import BotAdded
from maxapi.types.updates.message_created import MessageCreated

logger = logging.getLogger("txt_forwarder")

# Значения по умолчанию (как в исходном main.py).
DEFAULT_SOURCE_CHAT_ID = -76935771164039
DEFAULT_DEST_CHAT_ID = -73576057572743
DEFAULT_SOURCE_CHAT_NAME = "GRADE_DRAWINGS"
DEFAULT_CAPTION_SENDER_NAME = "Евгений Скрипник Геодезист"
DEFAULT_CAPTION_UTC_OFFSET_HOURS = 3.0
MIN_CAPTION_UTC_OFFSET_HOURS = -12.0
MAX_CAPTION_UTC_OFFSET_HOURS = 14.0
DEFAULT_MAX_FILE_MB = 20.0
# Верхняя граница предохранителя (совпадает с серверным лимитом MAX для file).
MAX_FILE_MB_LIMIT = 4096.0

# Порядок поиска токена в переменных окружения.
TOKEN_ENV_VARS = ("MAX_BOT_TOKEN", "MAX_TOKEN", "BOT_TOKEN", "TOKEN")

# Лимиты MAX.
MAX_TEXT_LEN = 4000
MAX_FILENAME_LEN = 200
MAX_SOURCE_CHAT_NAME_LEN = 100
MAX_CAPTION_SENDER_NAME_LEN = 100
CAPTION_DATETIME_FORMAT = "%d.%m.%Y %H:%M"
# Не более 2 сообщений в секунду в один чат.
MIN_SEND_INTERVAL = 0.5
# Сколько последних mid помнить для дедупликации.
DEDUP_MAXLEN = 1000
# Размер чанка при потоковом скачивании файла.
DOWNLOAD_CHUNK_SIZE = 64 * 1024

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"

WINDOWS_RESERVED_NAMES = frozenset(
    {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


class ConfigError(Exception):
    """Ошибка чтения или проверки настроек из переменных окружения."""


class FileTooLargeError(Exception):
    """Файл превышает лимит MAX_FILE_MB (обнаружено при скачивании)."""


@dataclass(frozen=True)
class Config:
    """Настройки бота."""

    token: str
    source_chat_id: int
    dest_chat_id: int
    max_file_bytes: int
    source_chat_name: str = DEFAULT_SOURCE_CHAT_NAME
    caption_sender_name: str = DEFAULT_CAPTION_SENDER_NAME
    caption_utc_offset_hours: float = DEFAULT_CAPTION_UTC_OFFSET_HOURS

    @property
    def max_file_mb(self) -> float:
        return self.max_file_bytes / (1024 * 1024)

    @classmethod
    def from_env(cls) -> "Config":
        source_chat_id = _read_int_env(
            "SOURCE_CHAT_ID", DEFAULT_SOURCE_CHAT_ID
        )
        dest_chat_id = _read_int_env("DEST_CHAT_ID", DEFAULT_DEST_CHAT_ID)
        max_file_mb = _read_positive_float_env(
            "MAX_FILE_MB", DEFAULT_MAX_FILE_MB
        )
        if max_file_mb > MAX_FILE_MB_LIMIT:
            raise ConfigError(
                f"MAX_FILE_MB={max_file_mb!r} слишком велик: "
                f"допустимо не больше {MAX_FILE_MB_LIMIT:g} МБ"
            )
        try:
            max_file_bytes = int(max_file_mb * 1024 * 1024)
        except (OverflowError, ValueError):
            raise ConfigError(
                f"MAX_FILE_MB={max_file_mb!r} вне допустимого диапазона"
            ) from None
        if max_file_bytes <= 0:
            raise ConfigError(
                f"MAX_FILE_MB={max_file_mb!r} слишком мал: "
                "лимит получается меньше 1 байта"
            )
        return cls(
            token=_read_token(),
            source_chat_id=source_chat_id,
            dest_chat_id=dest_chat_id,
            max_file_bytes=max_file_bytes,
            source_chat_name=_read_display_name_env(
                "SOURCE_CHAT_NAME",
                DEFAULT_SOURCE_CHAT_NAME,
                MAX_SOURCE_CHAT_NAME_LEN,
            ),
            caption_sender_name=_read_display_name_env(
                "CAPTION_SENDER_NAME",
                DEFAULT_CAPTION_SENDER_NAME,
                MAX_CAPTION_SENDER_NAME_LEN,
            ),
            caption_utc_offset_hours=_read_utc_offset_hours(),
        )


def _read_token() -> str:
    """Токен из env: MAX_BOT_TOKEN -> MAX_TOKEN -> BOT_TOKEN -> TOKEN."""
    for name in TOKEN_ENV_VARS:
        value = os.getenv(name)
        if value and value.strip():
            return value.strip()
    raise ConfigError(
        "Не задан токен бота. Укажите переменную окружения MAX_BOT_TOKEN "
        "(также поддерживаются MAX_TOKEN, BOT_TOKEN, TOKEN)."
    )


def _read_display_name_env(
    env_name: str, default: str, max_len: int
) -> str:
    """Строка для подписи из env (SOURCE_CHAT_NAME / CAPTION_SENDER_NAME).

    Пустое/пробельное значение заменяется на default; переводы строк и
    лишние пробелы схлопываются, длина ограничивается max_len символами.
    """
    raw = os.getenv(env_name)
    name = " ".join(raw.split()) if raw else ""
    if not name:
        return default
    if len(name) > max_len:
        name = name[: max_len - 1].rstrip() + "…"
    return name


def _read_utc_offset_hours() -> float:
    """Смещение часового пояса подписи (env CAPTION_UTC_OFFSET_HOURS)."""
    raw = os.getenv("CAPTION_UTC_OFFSET_HOURS")
    if raw is None or not raw.strip():
        return DEFAULT_CAPTION_UTC_OFFSET_HOURS
    try:
        value = float(raw.strip())
    except ValueError:
        raise ConfigError(
            "Переменная окружения CAPTION_UTC_OFFSET_HOURS должна быть "
            f"числом, получено: {raw!r}"
        ) from None
    if (
        not math.isfinite(value)
        or value < MIN_CAPTION_UTC_OFFSET_HOURS
        or value > MAX_CAPTION_UTC_OFFSET_HOURS
    ):
        raise ConfigError(
            "Переменная окружения CAPTION_UTC_OFFSET_HOURS должна быть "
            f"числом в диапазоне от {MIN_CAPTION_UTC_OFFSET_HOURS:g} до "
            f"{MAX_CAPTION_UTC_OFFSET_HOURS:g}, получено: {raw!r}"
        )
    return value


def _read_int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        raise ConfigError(
            f"Переменная окружения {name} должна быть целым числом, "
            f"получено: {raw!r}"
        ) from None


def _read_positive_float_env(name: str, default: float) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw.strip())
    except ValueError:
        raise ConfigError(
            f"Переменная окружения {name} должна быть числом, "
            f"получено: {raw!r}"
        ) from None
    if not math.isfinite(value) or value <= 0:
        raise ConfigError(
            f"Переменная окружения {name} должна быть положительным "
            f"числом, получено: {raw!r}"
        )
    return value


def _truncate_utf8(text: str, max_bytes: int) -> str:
    """Обрезает строку до max_bytes байт UTF-8, не разрывая символ."""
    if max_bytes <= 0:
        return ""
    encoded = text.encode("utf-8")
    if len(encoded) <= max_bytes:
        return text
    return encoded[:max_bytes].decode("utf-8", errors="ignore")


def sanitize_filename(
    raw_name: str, *, max_len: int = MAX_FILENAME_LEN
) -> str:
    """Безопасное имя .txt-файла для записи на диск.

    Имя приходит из внешнего мира, поэтому:
    - берём только basename (для разделителей "/" и "\\");
    - удаляем управляющие символы и заменяем запрещённые символы;
    - убираем ведущие/замыкающие пробелы и точки (path traversal, скрытые
      файлы, особенности Windows);
    - обходим зарезервированные имена Windows;
    - ограничиваем длину в байтах UTF-8 (на Linux имя файла — до 255 байт),
      сохраняя расширение .txt и не разрывая многобайтовые символы.

    max_len — максимальная длина имени в байтах UTF-8 (по умолчанию 200,
    включая расширение .txt).
    """
    ext_len = len(".txt")
    if max_len < ext_len:
        max_len = ext_len

    name = raw_name.replace("\\", "/").rsplit("/", 1)[-1]

    cleaned: list[str] = []
    for ch in name:
        code = ord(ch)
        if code < 32 or code == 127:
            continue
        cleaned.append("_" if ch in '<>:"|?*' else ch)
    name = "".join(cleaned).strip(" .")

    if not name.lower().endswith(".txt"):
        name = f"{name}.txt" if name else "file.txt"

    stem, ext = name[:-4], name[-4:]
    budget = max_len - len(ext.encode("utf-8"))
    if budget <= 0:
        return ext

    stem = stem.strip(" .")
    if stem.upper() in WINDOWS_RESERVED_NAMES:
        stem = f"_{stem}"
    if stem in {".", ".."}:
        stem = ""
    stem = _truncate_utf8(stem, budget).strip(" .")
    if stem.upper() in WINDOWS_RESERVED_NAMES:
        stem = _truncate_utf8(f"_{stem}", budget).strip(" .")
    if not stem or stem in {".", ".."}:
        stem = _truncate_utf8("file", budget).strip(" .") or "f"
    return f"{stem}{ext}"


def truncate_text(text: str, limit: int) -> str:
    """Обрезает текст до limit символов, добавляя многоточие при обрезке."""
    if limit <= 0:
        return ""
    if len(text) <= limit:
        return text
    if limit == 1:
        return "…"
    return text[: limit - 1].rstrip() + "…"


def _format_utc_offset(utc_offset_hours: float) -> str:
    """Человекочитаемое смещение: 3 -> «UTC+3», 5.5 -> «UTC+5:30»."""
    sign = "+" if utc_offset_hours >= 0 else "-"
    abs_hours = abs(utc_offset_hours)
    whole_hours = int(abs_hours)
    minutes = int(round((abs_hours - whole_hours) * 60))
    if minutes == 60:
        whole_hours += 1
        minutes = 0
    if minutes:
        return f"UTC{sign}{whole_hours}:{minutes:02d}"
    return f"UTC{sign}{whole_hours}"


def format_message_timestamp(
    timestamp: Any, utc_offset_hours: float
) -> str:
    """Форматирует timestamp сообщения MAX (эпоха в мс) в «ДД.ММ.ГГГГ ЧЧ:ММ».

    Часовой пояс задаётся только смещением utc_offset_hours и не зависит от
    локального TZ машины. Если timestamp отсутствует или некорректен —
    возвращается текущее время в этом часовом поясе (с предупреждением в лог).
    """
    tz = timezone(timedelta(hours=utc_offset_hours))
    try:
        if isinstance(timestamp, bool) or not isinstance(
            timestamp, (int, float)
        ):
            raise TypeError(f"ожидается число миллисекунд, получено {timestamp!r}")
        seconds = float(timestamp) / 1000.0
        if not math.isfinite(seconds):
            raise ValueError(f"некорректная метка времени {timestamp!r}")
        moment = datetime.fromtimestamp(seconds, tz=tz)
        return moment.strftime(CAPTION_DATETIME_FORMAT)
    except (TypeError, ValueError, OverflowError, OSError) as exc:
        now = datetime.now(tz=tz)
        logger.warning(
            "Некорректный timestamp сообщения (%r): %s — использую текущее "
            "время %s",
            timestamp,
            exc,
            now.strftime(CAPTION_DATETIME_FORMAT),
        )
        return now.strftime(CAPTION_DATETIME_FORMAT)


def build_caption(
    filename: str,
    source_chat_name: str,
    caption_sender_name: str,
    message_time: str,
    text: str | None,
) -> str:
    """Подпись к файлу: имя, чат-источник, отправитель, время и текст.

    Отправитель в подписи всегда фиксированный (CAPTION_SENDER_NAME),
    реальный sender сообщения не используется. Итоговая длина всегда
    <= MAX_TEXT_LEN (4000) символов.
    """
    header = (
        f"📄 Файл: {filename}\n"
        f"📂 Из: {source_chat_name}\n"
        f"👤 От: {caption_sender_name}\n"
        f"🕒 {message_time}"
    )
    header = truncate_text(header, MAX_TEXT_LEN)
    body_text = (text or "").strip()
    if not body_text:
        return header

    separator = "\n\n"
    available = MAX_TEXT_LEN - len(header) - len(separator)
    if available <= 0:
        return header
    return f"{header}{separator}{truncate_text(body_text, available)}"


class MidDeduplicator:
    """Помнит последние mid (deque maxlen 1000) и отсеивает повторы."""

    def __init__(self, maxlen: int = DEDUP_MAXLEN) -> None:
        if maxlen <= 0:
            raise ValueError("maxlen должен быть > 0")
        self._maxlen = maxlen
        self._order: deque[str] = deque()
        self._seen: set[str] = set()

    def is_duplicate(self, mid: str) -> bool:
        if mid in self._seen:
            return True
        if len(self._order) >= self._maxlen:
            oldest = self._order.popleft()
            self._seen.discard(oldest)
        self._order.append(mid)
        self._seen.add(mid)
        return False


class ChatThrottler:
    """Ограничивает частоту отправки: не более 2 сообщений/сек в чат."""

    def __init__(self, min_interval: float = MIN_SEND_INTERVAL) -> None:
        self._min_interval = min_interval
        self._next_allowed: dict[int, float] = {}
        self._lock = asyncio.Lock()

    async def wait(self, chat_id: int) -> None:
        if self._min_interval <= 0:
            return
        async with self._lock:
            now = time.monotonic()
            next_allowed = self._next_allowed.get(chat_id, 0.0)
            if next_allowed > now:
                await asyncio.sleep(next_allowed - now)
                now = time.monotonic()
            self._next_allowed[chat_id] = now + self._min_interval


def is_id_command(text: str | None) -> bool:
    """Команда /id или /id@имябота (первое слово, регистр не важен)."""
    if not text or not text.strip():
        return False
    first_word = text.split(None, 1)[0].lower()
    return first_word == "/id" or first_word.startswith("/id@")


def _attachment_is_file(attachment: Any) -> bool:
    if isinstance(attachment, File):
        return True
    return getattr(attachment, "type", None) == "file"


def is_txt_file_attachment(attachment: Any) -> bool:
    """.txt-файл: вложение типа file с именем, оканчивающимся на .txt."""
    if not _attachment_is_file(attachment):
        return False
    filename = getattr(attachment, "filename", None)
    return (
        isinstance(filename, str)
        and filename.strip().lower().endswith(".txt")
    )


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    """SIGTERM/SIGINT -> остановка polling (если платформа поддерживает)."""
    loop = asyncio.get_running_loop()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError, ValueError):
            logger.debug("add_signal_handler недоступен для %s", sig_name)


def configure_logging() -> None:
    """Настраивает logging; уровень берёт из LOG_LEVEL (по умолчанию INFO)."""
    raw = os.getenv("LOG_LEVEL")
    level = logging.INFO
    invalid = False
    if raw is not None and raw.strip():
        name = raw.strip().upper()
        candidate = getattr(logging, name, None)
        if isinstance(candidate, int):
            level = candidate
        else:
            invalid = True
    logging.basicConfig(level=level, format=LOG_FORMAT, stream=sys.stdout)
    if invalid:
        logger.warning("Некорректный LOG_LEVEL=%r, использую INFO", raw)


async def _download_to_file_limited(
    *,
    bot: Bot,
    url: str,
    dest_path: Path,
    max_bytes: int,
) -> int:
    """Потоково скачивает url в dest_path, не давая файлу превысить max_bytes.

    Файл не загружается в память целиком: данные пишутся чанками на диск.
    Размер контролируется по Content-Length (если сервер его прислал) и по
    фактически полученным байтам; при превышении лимита загрузка обрывается
    исключением FileTooLargeError.

    Returns:
        int: фактический размер скачанного файла в байтах.
    """
    session = await bot.ensure_session()
    timeout = bot.default_connection.timeout
    async with session.get(url, timeout=timeout) as response:
        if response.status < 200 or response.status >= 300:
            raise DownloadFileError(
                f"Ошибка при скачивании: HTTP {response.status}"
            )
        content_length = response.content_length
        if content_length is not None and content_length > max_bytes:
            raise FileTooLargeError(
                f"Content-Length {content_length} байт больше лимита "
                f"{max_bytes} байт"
            )
        total = 0
        with dest_path.open("wb") as file_obj:
            async for chunk in response.content.iter_chunked(
                DOWNLOAD_CHUNK_SIZE
            ):
                total += len(chunk)
                if total > max_bytes:
                    raise FileTooLargeError(
                        f"получено больше {max_bytes} байт"
                    )
                file_obj.write(chunk)
        return total


async def _send_file_to_dest(
    *,
    bot: Bot,
    config: Config,
    throttler: ChatThrottler,
    attachment: File,
    safe_filename: str,
    caption: str,
) -> None:
    """Отправляет файл в DEST_CHAT_ID: по token вложения, иначе download+upload."""
    try:
        await bot.send_action(
            chat_id=config.dest_chat_id, action=SenderAction.SENDING_FILE
        )
    except Exception as exc:
        logger.debug("send_action SENDING_FILE не удался: %r", exc)

    payload = getattr(attachment, "payload", None)
    token = getattr(payload, "token", None)
    url = getattr(payload, "url", None)

    if isinstance(token, str) and token:
        await throttler.wait(config.dest_chat_id)
        try:
            result = await bot.send_message(
                chat_id=config.dest_chat_id,
                text=caption,
                attachments=[
                    AttachmentUpload(
                        type=UploadType.FILE,
                        payload=AttachmentPayload(token=token),
                    )
                ],
            )
        except MaxApiError:
            # Только ошибки API (например, невалидный/просроченный token
            # вложения). Сетевые ошибки и таймауты не перехватываем: сообщение
            # могло уже дойти, повторная отправка дала бы дубль.
            logger.exception(
                "MAX API не принял файл %r по token вложения — "
                "скачиваю и загружаю заново",
                safe_filename,
            )
        else:
            if result is None:
                logger.warning(
                    "MAX вернул пустой ответ send_message для %r; "
                    "считаю файл отправленным",
                    safe_filename,
                )
            else:
                logger.info(
                    "Файл %r переслан по token вложения в чат %s",
                    safe_filename,
                    config.dest_chat_id,
                )
            return

    if not isinstance(url, str) or not url.startswith(
        ("http://", "https://")
    ):
        raise ValueError(
            f"У вложения {safe_filename!r} нет пригодного url для "
            "скачивания — переслать невозможно"
        )

    with tempfile.TemporaryDirectory(prefix="max_txt_forward_") as tmp_dir:
        tmp_path = Path(tmp_dir) / safe_filename
        try:
            downloaded_size = await _download_to_file_limited(
                bot=bot,
                url=url,
                dest_path=tmp_path,
                max_bytes=config.max_file_bytes,
            )
        except FileTooLargeError as exc:
            logger.warning(
                "Файл %r из чата %s больше лимита %g МБ (MAX_FILE_MB): "
                "%s — пропускаю",
                safe_filename,
                config.source_chat_id,
                config.max_file_mb,
                exc,
            )
            return

        uploaded = await bot.upload_media(
            InputMedia(path=str(tmp_path), type=UploadType.FILE)
        )
        await throttler.wait(config.dest_chat_id)
        await bot.send_message(
            chat_id=config.dest_chat_id,
            text=caption,
            attachments=[uploaded],
        )
    logger.info(
        "Файл %r (%d байт) переслан через скачивание и повторную загрузку "
        "в чат %s",
        safe_filename,
        downloaded_size,
        config.dest_chat_id,
    )


def register_handlers(
    dp: Dispatcher,
    bot: Bot,
    config: Config,
    *,
    throttler: ChatThrottler | None = None,
    deduplicator: MidDeduplicator | None = None,
) -> None:
    """Регистрирует обработчики событий в диспетчере."""
    throttle = throttler or ChatThrottler()
    dedup = deduplicator or MidDeduplicator()

    async def _answer_id(message: Any) -> None:
        sender = message.sender
        user_id = sender.user_id if sender is not None else None
        chat_type = getattr(
            message.recipient.chat_type,
            "value",
            message.recipient.chat_type,
        )
        text = (
            f"🆔 chat_id: {message.recipient.chat_id}\n"
            f"💬 chat_type: {chat_type}\n"
            f"👤 user_id: {user_id}"
        )
        # Та же защита от флуда: не более 2 сообщений/сек в чат.
        target_key = message.recipient.chat_id
        if target_key is None:
            target_key = message.recipient.user_id or 0
        await throttle.wait(target_key)
        await message.answer(text)
        logger.info(
            "Ответ на /id: chat_id=%s chat_type=%s user_id=%s",
            message.recipient.chat_id,
            chat_type,
            user_id,
        )

    @dp.bot_added()
    async def handle_bot_added(event: BotAdded) -> None:
        try:
            user_id = event.user.user_id if event.user is not None else None
            logger.info(
                "Бот добавлен в чат: chat_id=%s is_channel=%s user_id=%s",
                event.chat_id,
                event.is_channel,
                user_id,
            )
            if event.chat_id not in (
                config.source_chat_id,
                config.dest_chat_id,
            ):
                logger.info(
                    "chat_id=%s не совпадает с SOURCE_CHAT_ID (%s) или "
                    "DEST_CHAT_ID (%s). При необходимости укажите его в "
                    "переменных окружения.",
                    event.chat_id,
                    config.source_chat_id,
                    config.dest_chat_id,
                )
        except Exception:
            logger.exception("Ошибка в обработчике bot_added")

    @dp.message_created()
    async def handle_message_created(event: MessageCreated) -> None:
        try:
            await _process_message(event)
        except Exception:
            logger.exception(
                "Необработанная ошибка при обработке сообщения"
            )

    async def _process_message(event: MessageCreated) -> None:
        message = event.message
        body = message.body
        message_text = body.text if body is not None else None
        sender = message.sender
        chat_id = message.recipient.chat_id

        # Сообщения от ботов игнорируем полностью (включая /id).
        if sender is not None and sender.is_bot:
            logger.debug(
                "Игнорирую сообщение от бота: chat_id=%s", chat_id
            )
            return

        # /id и /id@имябота обрабатываем в любом чате (в т.ч. в личном
        # диалоге), до фильтра по SOURCE_CHAT_ID.
        if is_id_command(message_text):
            try:
                await _answer_id(message)
            except Exception:
                logger.exception("Ошибка при ответе на команду /id")
            return

        if chat_id != config.source_chat_id:
            return

        mid = body.mid if body is not None else None
        if mid and dedup.is_duplicate(mid):
            logger.info(
                "Пропускаю повтор сообщения mid=%s (дедупликация)", mid
            )
            return

        if body is None:
            return
        attachments = body.attachments or []
        if not attachments:
            return

        file_attachment = next(
            (
                att
                for att in attachments
                if is_txt_file_attachment(att)
            ),
            None,
        )
        if file_attachment is None:
            return

        raw_filename = file_attachment.filename or ""
        safe_filename = sanitize_filename(raw_filename)

        size = file_attachment.size
        if isinstance(size, int) and size > config.max_file_bytes:
            logger.warning(
                "Файл %r (%d байт) из чата %s больше лимита %g МБ "
                "(MAX_FILE_MB) — пропускаю",
                safe_filename,
                size,
                chat_id,
                config.max_file_mb,
            )
            return

        message_time = format_message_timestamp(
            getattr(message, "timestamp", None),
            config.caption_utc_offset_hours,
        )
        caption = build_caption(
            safe_filename,
            config.source_chat_name,
            config.caption_sender_name,
            message_time,
            body.text,
        )

        logger.info(
            "Пересылаю файл %r (mid=%s, size=%s) из чата %s в чат %s",
            safe_filename,
            mid,
            size,
            config.source_chat_id,
            config.dest_chat_id,
        )
        try:
            await _send_file_to_dest(
                bot=bot,
                config=config,
                throttler=throttle,
                attachment=file_attachment,
                safe_filename=safe_filename,
                caption=caption,
            )
        except Exception:
            logger.exception(
                "Ошибка при пересылке файла %r (mid=%s) из чата %s в чат %s",
                safe_filename,
                mid,
                config.source_chat_id,
                config.dest_chat_id,
            )


async def run_bot(config: Config) -> int:
    """Запускает бота в режиме Long Polling. Возвращает код выхода."""
    bot = Bot(token=config.token, auto_requests=False)
    dp = Dispatcher()
    register_handlers(dp, bot, config)

    @dp.on_started()
    async def handle_started() -> None:
        # Вызывается диспетчером после check_me(): bot.me уже заполнен,
        # лишний get_me не нужен.
        me = bot.me
        bot_name = (
            getattr(me, "username", None)
            or getattr(me, "first_name", None)
            or "неизвестно"
        )
        logger.info(
            "Бот запущен: %s (user_id=%s)",
            bot_name,
            getattr(me, "user_id", None),
        )
        logger.info(
            "Чат-источник: %s (%s) | чат-назначение: %s | подпись: от %s, "
            "%s | лимит файла: %g МБ",
            config.source_chat_id,
            config.source_chat_name,
            config.dest_chat_id,
            config.caption_sender_name,
            _format_utc_offset(config.caption_utc_offset_hours),
            config.max_file_mb,
        )
        logger.info(
            "Обрабатываются только новые сообщения: события старше "
            "момента запуска пропускаются (skip_updates=True)"
        )

    stop_event = asyncio.Event()
    _install_signal_handlers(stop_event)

    async def _stop_when_signaled() -> None:
        await stop_event.wait()
        logger.info("Получен сигнал остановки — останавливаю polling")
        await dp.stop_polling()

    stop_task = asyncio.create_task(
        _stop_when_signaled(), name="stop-when-signaled"
    )
    exit_code = 0
    try:
        try:
            # skip_updates=True: не обрабатываем события с меткой времени
            # старше момента запуска (MAX без marker может повторно отдать
            # последнее обновление после рестарта).
            await dp.start_polling(bot, skip_updates=True)
        except InvalidToken as exc:
            # InvalidToken — отдельный подкласс MaxError (не MaxApiError),
            # проверяем его раньше остальных.
            logger.error(
                "MAX API отклонил токен бота: %s. Проверьте MAX_BOT_TOKEN.",
                exc,
            )
            exit_code = 1
        except MaxApiError as exc:
            logger.error(
                "MAX API вернул ошибку при запуске/работе polling: %s. "
                "Проверьте токен и настройки бота.",
                exc,
            )
            exit_code = 1
        except MaxConnection as exc:
            logger.error(
                "Нет связи с MAX API при запуске/работе polling: %s. "
                "Проверьте доступ в интернет и повторите запуск.",
                exc,
            )
            exit_code = 1
        except TimeoutError as exc:
            # asyncio.TimeoutError в Python 3.11+ — алиас встроенного
            # TimeoutError; сюда же попадает aiohttp ServerTimeoutError.
            logger.error(
                "Таймаут при обращении к MAX API при запуске/работе "
                "polling: %r. Повторите запуск.",
                exc,
            )
            exit_code = 1
        except MaxError as exc:
            logger.error(
                "Ошибка библиотеки maxapi при запуске/работе polling: %s",
                exc,
            )
            exit_code = 1
    finally:
        if stop_event.is_set():
            # Остановка по сигналу: даём stop_polling() корректно
            # завершить shutdown (дождаться фоновых задач и т.п.).
            try:
                await stop_task
            except Exception:
                logger.exception("Ошибка при остановке polling")
        else:
            stop_task.cancel()
            with suppress(asyncio.CancelledError):
                await stop_task
        await bot.close_session()

    return exit_code


def main() -> int:
    configure_logging()
    try:
        config = Config.from_env()
    except ConfigError as exc:
        logger.error("Ошибка конфигурации: %s", exc)
        return 1

    try:
        return asyncio.run(run_bot(config))
    except KeyboardInterrupt:
        logger.info("Остановлено пользователем (Ctrl+C)")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())

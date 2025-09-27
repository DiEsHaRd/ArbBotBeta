import asyncio
import logging
from aiogram import Dispatcher
from auth import bot
from db import database
import user_router
from monitor import start_monitoring
from utils import monitor_performance, fee_cache

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('bot.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)


async def on_startup():
    await database.init_db()
    logger.info("База данных инициализирована")

    # Запускаем мониторинг производительности
    asyncio.create_task(monitor_performance())

    # Запускаем мониторинг для всех активных пользователей
    active_users = await database.get_all_active_users()
    if active_users:
        await start_monitoring()
        logger.info(f"Мониторинг автоматически запущен для {len(active_users)} пользователей")
    else:
        logger.info("Нет активных пользователей для мониторинга")


async def on_shutdown():
    from monitor import stop_monitoring
    await stop_monitoring()

    # Останавливаем пакетную обработку комиссий
    await fee_cache.stop()

    await database.close()
    logger.info("Бот корректно остановлен")


async def main():
    # Настраиваем лимиты соединений для aiohttp
    import aiohttp
    connector = aiohttp.TCPConnector(limit=100, limit_per_host=50, ttl_dns_cache=300)

    dp = Dispatcher()
    dp.include_router(user_router.router)

    dp.startup.register(on_startup)
    dp.shutdown.register(on_shutdown)

    try:
        # Используем нашу сессию с настроенным коннектором
        async with aiohttp.ClientSession(connector=connector) as session:
            # Здесь можно передать сессию в другие модули если нужно
            await dp.start_polling(bot)
    except Exception as e:
        logger.critical(f"Критическая ошибка: {e}")
    finally:
        await on_shutdown()


if __name__ == "__main__":
    asyncio.run(main())
import asyncio
import time
from db import database
from utils import get_usdt_quotes_bybit, get_usdt_quotes_mexc, logger


class UserMonitoring:
    def __init__(self):
        self.user_tasks = {}
        self.user_config_versions = {}
        self.global_monitoring_task = None
        self.quotes_cache = {'bybit': {}, 'mexc': {}, 'timestamp': 0}
        self.cache_ttl = 5  # секунды
        self.is_running = False

    async def global_monitoring_loop(self):
        """Глобальный цикл мониторинга для всех пользователей"""
        from utils import check_arbitrage_and_notify

        self.is_running = True
        logger.info("Глобальный мониторинг запущен")

        while self.is_running:
            try:
                # Получаем котировки один раз для всех пользователей
                current_time = time.time()
                if current_time - self.quotes_cache['timestamp'] > self.cache_ttl:
                    bybit_quotes, mexc_quotes = await asyncio.gather(
                        get_usdt_quotes_bybit(),
                        get_usdt_quotes_mexc(),
                        return_exceptions=True
                    )

                    # Обрабатываем возможные ошибки
                    if isinstance(bybit_quotes, Exception):
                        logger.error(f"Ошибка получения котировок Bybit: {bybit_quotes}")
                        bybit_quotes = {}
                    if isinstance(mexc_quotes, Exception):
                        logger.error(f"Ошибка получения котировок MEXC: {mexc_quotes}")
                        mexc_quotes = {}

                    self.quotes_cache = {
                        'bybit': bybit_quotes if isinstance(bybit_quotes, dict) else {},
                        'mexc': mexc_quotes if isinstance(mexc_quotes, dict) else {},
                        'timestamp': current_time
                    }

                # Получаем всех активных пользователей
                active_users = await database.get_all_active_users()

                if not active_users:
                    await asyncio.sleep(5)
                    continue

                # Запускаем проверку арбитража для каждого пользователя параллельно
                tasks = []
                for user_id in active_users:
                    if user_id not in self.user_config_versions:
                        settings = await database.get_user_settings(user_id)
                        self.user_config_versions[user_id] = settings['config_version']

                    # Проверяем обновления конфига
                    current_version = await database.get_user_config_version(user_id)
                    if self.user_config_versions[user_id] != current_version:
                        logger.info(f"Пользователь {user_id}: обновлены настройки")
                        settings = await database.get_user_settings(user_id)
                        self.user_config_versions[user_id] = current_version
                    else:
                        settings = await database.get_user_settings(user_id)

                    # Проверяем арбитраж если есть котировки
                    if self.quotes_cache['bybit'] and self.quotes_cache['mexc']:
                        task = check_arbitrage_and_notify(
                            self.quotes_cache['bybit'],
                            self.quotes_cache['mexc'],
                            user_id,
                            settings
                        )
                        tasks.append(task)

                # Выполняем все проверки параллельно
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)

                await asyncio.sleep(2)  # Уменьшаем интервал проверки

            except Exception as e:
                logger.error(f"Ошибка в глобальном мониторинге: {e}")
                await asyncio.sleep(5)

    async def start_user_monitoring(self, user_id: int):
        """Запуск мониторинга для конкретного пользователя (устаревший метод)"""
        logger.warning("Метод start_user_monitoring устарел, используйте глобальный мониторинг")

    async def stop_user_monitoring(self, user_id: int):
        """Остановка мониторинга для конкретного пользователя (устаревший метод)"""
        logger.warning("Метод stop_user_monitoring устарел, используйте глобальный мониторинг")

    async def start_all_active_users(self):
        """Запуск глобального мониторинга"""
        if self.global_monitoring_task and not self.global_monitoring_task.done():
            self.global_monitoring_task.cancel()
            try:
                await self.global_monitoring_task
            except asyncio.CancelledError:
                pass

        self.global_monitoring_task = asyncio.create_task(self.global_monitoring_loop())
        logger.info("Глобальный мониторинг запущен")

    async def stop_all_monitoring(self):
        """Остановка всего мониторинга"""
        self.is_running = False
        if self.global_monitoring_task:
            self.global_monitoring_task.cancel()
            try:
                await self.global_monitoring_task
            except asyncio.CancelledError:
                pass
            self.global_monitoring_task = None
        logger.info("Весь мониторинг остановлен")


# Глобальный экземпляр мониторинга
user_monitor = UserMonitoring()


async def start_monitoring():
    """Запуск мониторинга для всех активных пользователей"""
    await user_monitor.start_all_active_users()
    logger.info("Мониторинг запущен для всех активных пользователей")


async def stop_monitoring():
    """Остановка всего мониторинга"""
    await user_monitor.stop_all_monitoring()
    logger.info("Весь мониторинг остановлен")


async def restart_user_monitoring(user_id: int):
    """Перезапуск мониторинга для конкретного пользователя"""
    # Для глобального мониторинга просто обновляем версию конфига
    if user_id in user_monitor.user_config_versions:
        user_monitor.user_config_versions[user_id] += 1
    logger.info(f"Настройки пользователя {user_id} обновлены")
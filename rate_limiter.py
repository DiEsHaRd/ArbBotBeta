# rate_limiter.py
import time
from collections import defaultdict
from aiogram import BaseMiddleware
from aiogram.types import Message


class RateLimiterMiddleware(BaseMiddleware):
    def __init__(self, rate_limit: float = 0.5):
        super().__init__()
        self.rate_limit = rate_limit  # сообщений в секунду
        self.user_last_message = defaultdict(float)

    async def __call__(self, handler, event: Message, data):
        user_id = event.from_user.id
        current_time = time.time()

        # Проверяем, когда было последнее сообщение
        last_message_time = self.user_last_message.get(user_id, 0)
        time_since_last = current_time - last_message_time

        # Если прошло достаточно времени, пропускаем сообщение
        if time_since_last >= 1 / self.rate_limit:
            self.user_last_message[user_id] = current_time
            return await handler(event, data)
        else:
            # Слишком много сообщений, игнорируем
            if hasattr(event, 'answer'):
                await event.answer("⚠️ Слишком много запросов. Подождите немного.")
            return


class SimpleRateLimiter:
    def __init__(self, rate_limit: float = 0.5):
        self.rate_limit = rate_limit
        self.user_last_action = defaultdict(float)

    async def check_limit(self, user_id: int) -> bool:
        current_time = time.time()
        last_action_time = self.user_last_action.get(user_id, 0)
        time_since_last = current_time - last_action_time

        if time_since_last >= 1 / self.rate_limit:
            self.user_last_action[user_id] = current_time
            return True
        return False


# Глобальный экземпляр rate limiter
rate_limiter = SimpleRateLimiter(0.5)
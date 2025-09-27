from aiogram import Router
from aiogram.types import Message
from aiogram.filters import Command
from filters import IdFilter
from auth import admins
from db import database
from monitor import restart_user_monitoring
from utils import stats, notifier
from rate_limiter import rate_limiter

router = Router()
router.message.filter(IdFilter(admins))

WELCOME_TEXT = """
👋 Привет! Это арбитражный бот с многопользовательской поддержкой.

📋 *Ваши персональные команды:*

/profit <число> — ваш мин. процент прибыли (например, /profit 5)
/volume <число> — ваш объем инвестиций в USDT (например, /volume 5000)
/minvol <число> — ваш мин. объем торгов (например, /minvol 50000)
/notifications — вкл/выкл уведомления
/myprofile — ваши текущие настройки
/mystats — ваша статистика
/run — запуск/остановка вашего мониторинга

⚙️ *Админские команды (только для главного админа):*
/admin_global — управление глобальными настройками
/admin_users — управление пользователями

⚠️ *ВНИМАНИЕ:* Изменения настроек применяются сразу к вашему мониторингу!
"""


@router.message(Command("start"))
async def welcome_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    await msg.answer(WELCOME_TEXT)


@router.message(Command("run"))
async def run_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    user_id = msg.from_user.id
    current_settings = await database.get_user_settings(user_id)
    new_status = not current_settings['is_active']

    await database.update_user_setting(user_id, 'is_active', new_status)

    if new_status:
        await msg.answer("✅ Ваш мониторинг активирован")
    else:
        await msg.answer("⛔ Ваш мониторинг деактивирован")


@router.message(Command("profit"))
async def set_profit_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    try:
        user_id = msg.from_user.id
        percent = float(msg.text.split()[1].replace(',', '.'))
        if 0.1 <= percent <= 20:
            await database.update_user_setting(user_id, 'min_profit_percent', percent)
            await restart_user_monitoring(user_id)
            await msg.answer(f"🎯 Ваш минимальный профит обновлен: {percent:.2f}%")
        else:
            await msg.answer("Профит должен быть от 0.1% до 20%")
    except (IndexError, ValueError):
        await msg.answer("Неверный формат. Используй: /profit 5")


@router.message(Command("myprofile"))
async def my_profile_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    user_id = msg.from_user.id
    settings = await database.get_user_settings(user_id)

    response = (
        f"👤 *Ваши персональные настройки*\n\n"
        f"💰 Инвестиции: `{settings['investment']:,.2f} USDT`\n"
        f"🎯 Мин. профит: `{settings['min_profit']:.2f}%`\n"
        f"📊 Мин. объем: `{settings['min_volume']:,} USDT`\n"
        f"🔔 Уведомления: `{'вкл ✅' if settings['notifications'] else 'выкл ⛔'}`\n"
        f"⚡ Мониторинг: `{'активен ✅' if settings['is_active'] else 'неактивен ⛔'}`\n"
        f"🆚 Версия конфига: `{settings['config_version']}`"
    )

    await msg.answer(response)


@router.message(Command("notifications"))
async def toggle_notifications_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    user_id = msg.from_user.id
    settings = await database.get_user_settings(user_id)
    new_status = not settings['notifications']

    await database.update_user_setting(user_id, 'notifications_enabled', new_status)

    await msg.answer(
        f"🔔 Уведомления {'включены ✅' if new_status else 'выключены ⛔'}"
    )


@router.message(Command("volume"))
async def volume_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    try:
        user_id = msg.from_user.id
        amount = float(msg.text.split()[1])
        if 10 <= amount <= 100000:
            await database.update_user_setting(user_id, 'investment_amount', amount)
            await restart_user_monitoring(user_id)
            await msg.answer(f"💰 Ваш объем инвестиций обновлен: {amount:,.2f} USDT")
        else:
            await msg.answer("Объем должен быть от 10 до 100,000 USDT")
    except (IndexError, ValueError):
        await msg.answer("Неверный формат. Используй: /volume 5000")


@router.message(Command("minvol"))
async def set_min_volume_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    try:
        user_id = msg.from_user.id
        volume = int(msg.text.split()[1])
        if 1000 <= volume <= 1000000:
            await database.update_user_setting(user_id, 'min_volume', volume)
            await restart_user_monitoring(user_id)
            await msg.answer(f"📊 Ваш минимальный объем торгов обновлен: {volume:,} USDT")
        else:
            await msg.answer("Объем должен быть от 1,000 до 1,000,000 USDT")
    except (IndexError, ValueError):
        await msg.answer("Неверный формат. Используй: /minvol 50000")


@router.message(Command("mystats"))
async def my_stats_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    user_id = msg.from_user.id
    user_stats = stats.get_user_stats(user_id)
    db_stats = await database.get_user_stats(user_id)

    response = (
        f"📊 *Ваша персональная статистика*\n\n"
        f"⏰ Время работы: `{user_stats['uptime_hours']:.1f} часов`\n"
        f"🔍 Найдено возможностей: `{user_stats['opportunities_found']}`\n"
        f"✅ Прибыльных: `{user_stats['profitable_opportunities']}`\n"
        f"📈 Успешность: `{user_stats['success_rate']:.1f}%`\n"
        f"💰 Общая прибыль: `{user_stats['total_profit']:,.2f} USDT`\n"
        f"📊 Средняя прибыль: `{user_stats['avg_profit']:.2f}%`\n\n"
        f"💾 *В истории базы:*\n"
        f"📈 Всего записей: `{db_stats['total_opportunities']}`\n"
        f"💰 Суммарная прибыль: `{db_stats['total_profit']:,.2f} USDT`\n"
        f"📊 Средняя прибыль: `{db_stats['avg_profit']:.2f}%`"
    )

    await msg.answer(response)


@router.message(Command("updatefees"))
async def update_fees_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    from utils import fee_cache
    coins = ['USDT', 'BTC', 'ETH']
    for coin in coins:
        await fee_cache.get_withdrawal_fee('bybit', coin)
        await fee_cache.get_withdrawal_fee('mexc', coin)
    await msg.answer("Комиссии на вывод обновлены для: " + ", ".join(coins))


# Админские команды (только для главного админа)
@router.message(Command("admin_global"))
async def admin_global_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    if msg.from_user.id != admins[0]:
        await msg.answer("❌ Эта команда только для главного администратора")
        return

    try:
        parts = msg.text.split()
        if len(parts) < 3:
            await msg.answer(
                "Используйте: /admin_global <key> <value>\n\nДоступные ключи: default_investment, default_min_profit, default_min_volume")
            return

        key = parts[1]
        value = parts[2]

        valid_keys = ['default_investment', 'default_min_profit', 'default_min_volume']
        if key not in valid_keys:
            await msg.answer(f"❌ Неверный ключ. Доступные: {', '.join(valid_keys)}")
            return

        try:
            if key == 'default_min_volume':
                value = int(value)
            else:
                value = float(value)
        except ValueError:
            await msg.answer("❌ Неверное значение")
            return

        await database.set_global_setting(key, value)
        await msg.answer(f"✅ Глобальная настройка `{key}` обновлена: `{value}`")

    except Exception as e:
        await msg.answer(f"❌ Ошибка: {str(e)}")


@router.message(Command("admin_users"))
async def admin_users_handler(msg: Message):
    # Проверяем rate limit
    if not await rate_limiter.check_limit(msg.from_user.id):
        return

    if msg.from_user.id != admins[0]:
        await msg.answer("❌ Эта команда только для главного администратора")
        return

    try:
        active_users = await database.get_all_active_users()
        response = "👥 *Активные пользователи:*\n\n"

        for user_id in active_users:
            settings = await database.get_user_settings(user_id)
            response += f"🆔 {user_id}:\n"
            response += f"   • Инвестиции: {settings['investment']:,.0f} USDT\n"
            response += f"   • Мин. профит: {settings['min_profit']}%\n"
            response += f"   • Уведомления: {'вкл' if settings['notifications'] else 'выкл'}\n\n"

        await msg.answer(response)
    except Exception as e:
        await msg.answer(f"❌ Ошибка: {str(e)}")
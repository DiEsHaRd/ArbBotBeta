import aiohttp
import asyncio
import time
import hmac
import hashlib
import logging
import json
from urllib.parse import urlencode
from auth import bot, admins
from db import database
from datetime import datetime

logger = logging.getLogger(__name__)

# API ключи теперь берутся из auth.py
from auth import api_key_bybit, secret_bybit, api_key_mexc, secret_mexc

_commission_cache = {}
price_history = {}
_time_offset = 0
_last_sync_time = 0


class FeeCache:
    def __init__(self, ttl=3600):
        self.cache = {}
        self.ttl = ttl

    async def get_withdrawal_fee(self, exchange, coin):
        key = (exchange, coin)
        if key in self.cache and time.time() - self.cache[key]['timestamp'] < self.ttl:
            return self.cache[key]['fee']

        if exchange == 'bybit':
            fee = await get_bybit_withdrawal_fee(coin)
        elif exchange == 'mexc':
            fee = await get_mexc_withdrawal_fee(coin)
        else:
            fee = 5.0

        self.cache[key] = {'fee': fee, 'timestamp': time.time()}
        return fee


class OptimizedFeeCache(FeeCache):
    def __init__(self, ttl=3600, batch_size=10):
        super().__init__(ttl)
        self.batch_size = batch_size
        self.pending_requests = {}
        self.batch_task = None
        self.is_running = False

    async def batch_process_fees(self):
        """Пакетная обработка запросов комиссий"""
        self.is_running = True
        while self.is_running:
            await asyncio.sleep(1)
            if self.pending_requests:
                coins_to_fetch = list(self.pending_requests.keys())[:self.batch_size]
                tasks = []

                for coin in coins_to_fetch:
                    exchanges = self.pending_requests[coin]
                    for exchange in exchanges:
                        if exchange == 'bybit':
                            tasks.append(get_bybit_withdrawal_fee(coin))
                        else:
                            tasks.append(get_mexc_withdrawal_fee(coin))

                # Выполняем все запросы параллельно
                if tasks:
                    results = await asyncio.gather(*tasks, return_exceptions=True)

                    # Обрабатываем результаты
                    result_index = 0
                    for coin in coins_to_fetch:
                        exchanges = self.pending_requests[coin]
                        for exchange in exchanges:
                            if result_index < len(results) and not isinstance(results[result_index], Exception):
                                fee = results[result_index]
                                self.cache[(exchange, coin)] = {'fee': fee, 'timestamp': time.time()}
                            result_index += 1

                # Удаляем обработанные запросы
                for coin in coins_to_fetch:
                    if coin in self.pending_requests:
                        del self.pending_requests[coin]

    async def get_withdrawal_fee(self, exchange, coin):
        key = (exchange, coin)
        if key in self.cache and time.time() - self.cache[key]['timestamp'] < self.ttl:
            return self.cache[key]['fee']

        # Добавляем в очередь пакетной обработки
        if coin not in self.pending_requests:
            self.pending_requests[coin] = set()
        self.pending_requests[coin].add(exchange)

        # Запускаем обработчик, если он не запущен
        if not self.is_running and self.batch_task is None:
            self.batch_task = asyncio.create_task(self.batch_process_fees())

        # Возвращаем значение по умолчанию, пока не получим актуальное
        return 5.0

    async def stop(self):
        """Остановка пакетной обработки"""
        self.is_running = False
        if self.batch_task:
            self.batch_task.cancel()
            try:
                await self.batch_task
            except asyncio.CancelledError:
                pass


fee_cache = OptimizedFeeCache()


class ArbitrageStats:
    def __init__(self):
        self.user_stats = {}  # {user_id: stats}

    def add_opportunity(self, user_id, profit_percent, profit_usdt):
        if user_id not in self.user_stats:
            self.user_stats[user_id] = {
                'opportunities_found': 0,
                'profitable_opportunities': 0,
                'total_profit': 0.0,
                'start_time': time.time()
            }

        stats = self.user_stats[user_id]
        stats['opportunities_found'] += 1

        if profit_percent > 0:
            stats['profitable_opportunities'] += 1
            stats['total_profit'] += profit_usdt

    def get_user_stats(self, user_id):
        if user_id not in self.user_stats:
            return {
                'opportunities_found': 0,
                'profitable_opportunities': 0,
                'success_rate': 0,
                'total_profit': 0.0,
                'avg_profit': 0.0,
                'uptime_hours': 0
            }

        stats = self.user_stats[user_id]
        uptime = time.time() - stats['start_time']
        success_rate = (stats['profitable_opportunities'] / stats['opportunities_found'] * 100) if stats[
            'opportunities_found'] else 0
        avg_profit = stats['total_profit'] / stats['profitable_opportunities'] if stats[
            'profitable_opportunities'] else 0

        return {
            'opportunities_found': stats['opportunities_found'],
            'profitable_opportunities': stats['profitable_opportunities'],
            'success_rate': success_rate,
            'total_profit': stats['total_profit'],
            'avg_profit': avg_profit,
            'uptime_hours': uptime / 3600
        }


stats = ArbitrageStats()


class NotificationManager:
    def __init__(self, cooldown=300):
        self.last_notification = {}
        self.cooldown = cooldown

    async def send_to_user(self, user_id, text, symbol, priority='medium'):
        # Проверяем, включены ли уведомления у пользователя
        if not await database.check_user_notifications(user_id):
            return False

        now = time.time()
        key = f"{user_id}_{symbol}_{priority}"

        # Проверка cooldown
        if key in self.last_notification and now - self.last_notification[key] < self.cooldown:
            return False

        try:
            await bot.send_message(user_id, text)
            self.last_notification[key] = now
            return True
        except Exception as e:
            logger.error(f"Ошибка отправки для {user_id}: {str(e)}")
            return False


notifier = NotificationManager()


async def get_bybit_server_time():
    url = "https://api.bybit.com/v5/market/time"
    for attempt in range(3):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=5) as resp:
                    data = await resp.json()
                    if data.get("retCode") == 0:
                        server_time_ms = int(data["result"]["timeSecond"]) * 1000
                        local_time_ms = int(time.time() * 1000)
                        logger.info(
                            f"Синхронизация: server={server_time_ms}, local={local_time_ms}, diff={server_time_ms - local_time_ms}ms")
                        return server_time_ms
                    await asyncio.sleep(1)
        except Exception as e:
            logger.warning(f"Ошибка получения времени Bybit (попытка {attempt + 1}): {e}")
            await asyncio.sleep(2)
    return int(time.time() * 1000)


async def sync_bybit_time():
    global _time_offset, _last_sync_time
    server_time = await get_bybit_server_time()
    local_time = int(time.time() * 1000)
    _time_offset = server_time - local_time
    _last_sync_time = time.time()
    logger.info(f"Синхронизировано! Offset: {_time_offset}ms")


def get_bybit_timestamp():
    if time.time() - _last_sync_time > 300:
        asyncio.create_task(sync_bybit_time())
    return int(time.time() * 1000) + _time_offset


def generate_bybit_signature(secret: str, params: dict) -> str:
    sorted_params = sorted(params.items())
    sign_str = ""
    for i, (k, v) in enumerate(sorted_params):
        if i > 0:
            sign_str += "&"
        sign_str += f"{k}={v}"
    return hmac.new(
        secret.encode("utf-8"),
        sign_str.encode("utf-8"),
        hashlib.sha256
    ).hexdigest()


async def update_price_history(symbol: str, price: float):
    if symbol not in price_history:
        price_history[symbol] = []
    price_history[symbol].append(price)
    if len(price_history[symbol]) > 10:
        price_history[symbol].pop(0)


async def get_usdt_quotes_bybit():
    url = "https://api.bybit.com/v5/market/tickers"
    params = {"category": "spot"}
    attempts = 3
    delay = 2
    async with aiohttp.ClientSession() as session:
        for attempt in range(attempts):
            try:
                async with session.get(url, params=params, timeout=10) as resp:
                    data = await resp.json()
                    if data.get("retCode") != 0:
                        logger.error(f"Bybit API error: {data.get('retMsg')}")
                        continue
                    tickers = data.get("result", {}).get("list", [])
                    quotes = {}
                    for t in tickers:
                        symbol = t.get("symbol", "")
                        if symbol.endswith("USDT"):
                            base = symbol.replace("USDT", "")
                            price = float(t.get("lastPrice", 0))
                            await update_price_history(base, price)
                            quotes[base] = {
                                "price": price,
                                "volume": float(t.get("volume24h", 0)),
                                "prev_price": price_history.get(base, [price])[-2] if len(
                                    price_history.get(base, [])) > 1 else price
                            }
                    return quotes
            except Exception as e:
                logger.error(f"Bybit request failed: {str(e)}")
                if attempt < attempts - 1:
                    await asyncio.sleep(delay * (2 ** attempt))
    return {}


async def get_usdt_quotes_mexc():
    url = "https://api.mexc.com/api/v3/ticker/price"
    volume_url = "https://api.mexc.com/api/v3/ticker/24hr"
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url, timeout=10) as resp:
                if resp.status != 200:
                    logger.error(f"MEXC API error: {resp.status}")
                    return {}
                prices_data = await resp.json()
                if not isinstance(prices_data, list):
                    logger.error(f"MEXC API unexpected response: {prices_data}")
                    return {}
            async with session.get(volume_url, timeout=10) as resp:
                if resp.status != 200:
                    logger.error(f"MEXC volume API error: {resp.status}")
                    return {}
                volumes_data = await resp.json()
                if not isinstance(volumes_data, list):
                    logger.error(f"MEXC volume API unexpected response: {volumes_data}")
                    return {}
            volumes_map = {item['symbol']: float(item['volume']) for item in volumes_data if
                           'symbol' in item and 'volume' in item}
            quotes = {}
            for item in prices_data:
                symbol = item.get('symbol', '')
                if symbol.endswith('USDT'):
                    base_symbol = symbol.replace('USDT', '')
                    quotes[base_symbol] = {
                        "price": float(item.get('price', 0)),
                        "volume": volumes_map.get(symbol, 0)
                    }
            logger.info(f"MEXC v3: получено {len(quotes)} символов")
            return quotes
        except Exception as e:
            logger.error(f"Ошибка запроса к MEXC v3 API: {str(e)}")
            return {}


def bybit_sign(params: dict, secret: str):
    ordered_params = dict(sorted(params.items()))
    query_string = urlencode(ordered_params)
    return hmac.new(secret.encode(), query_string.encode(), hashlib.sha256).hexdigest()


def mexc_sign(api_key: str, secret: str, req_time: int, sign_params: dict):
    sign_str = api_key + str(req_time)
    if sign_params:
        sorted_items = sorted(sign_params.items())
        for k, v in sorted_items:
            sign_str += f"{k}{v}"
    sign_str += secret
    sign = hmac.new(secret.encode(), sign_str.encode(), hashlib.sha256).hexdigest()
    return sign


async def get_bybit_commission_rate(symbol: str, category: str = "spot") -> float:
    if ('bybit', symbol) in _commission_cache:
        return _commission_cache[('bybit', symbol)]
    url = "https://api.bybit.com/v5/market/instruments-info"
    params = {"category": category, "symbol": symbol}
    async with aiohttp.ClientSession() as session:
        try:
            async with session.get(url, params=params, timeout=10) as resp:
                if resp.status != 200:
                    text = await resp.text()
                    logger.error(f"Bybit commission fetch error {resp.status}: {text}")
                    return 0.001
                data = await resp.json()
                if data.get("retCode") != 0:
                    logger.error(f"Bybit commission API error: {data}")
                    return 0.001
                instruments = data.get("result", {}).get("list", [])
                if instruments and isinstance(instruments, list):
                    instrument = instruments[0]
                    taker_fee = instrument.get("takerFeeRate") or instrument.get("takerFee") or 0.001
                    _commission_cache[('bybit', symbol)] = float(taker_fee)
                    return float(taker_fee)
                return 0.001
        except Exception as e:
            import traceback
            logger.error(f"Exception getting Bybit commission: {e}\n{traceback.format_exc()}")
            return 0.001


async def get_mexc_commission_rate(symbol: str) -> float:
    return 0.002


async def get_bybit_withdrawal_fee(symbol: str = "USDT"):
    if _last_sync_time == 0:
        await sync_bybit_time()
    url = "https://api.bybit.com/v5/asset/coin/query-info"
    params = {
        "coin": symbol,
        "api_key": api_key_bybit,
        "timestamp": str(get_bybit_timestamp()),
        "recv_window": "15000"
    }
    params = {k: v for k, v in params.items() if v is not None}
    params["sign"] = generate_bybit_signature(secret_bybit, params)
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, params=params, timeout=10) as resp:
                data = await resp.json()
                if data.get("retCode") != 0:
                    error_msg = data.get("retMsg", "")
                    logger.error(f"Bybit API error: {error_msg}")
                    if "timestamp" in error_msg:
                        await sync_bybit_time()
                    return 5.0
                for coin in data.get("result", {}).get("rows", []):
                    if coin.get("coin") == symbol:
                        chains = coin.get("chains", [])
                        if chains:
                            fee = float(chains[0].get("withdrawFee", 5.0))
                            logger.info(f"Bybit withdrawal fee for {symbol}: {fee}")
                            return fee
                return 5.0
    except Exception as e:
        logger.error(f"Bybit withdrawal fee error: {e}")
        return 5.0


async def get_mexc_withdrawal_fee(symbol: str = "USDT"):
    url = "https://api.mexc.com/api/v3/capital/config/getall"
    logger.info(f"Starting MEXC withdrawal fee request for {symbol}")
    timestamp = int(time.time() * 1000)
    query_string = f"timestamp={timestamp}"
    try:
        signature = hmac.new(
            secret_mexc.encode('utf-8'),
            query_string.encode('utf-8'),
            hashlib.sha256
        ).hexdigest()
        params = {"timestamp": timestamp, "signature": signature}
        headers = {"X-MEXC-APIKEY": api_key_mexc, "Content-Type": "application/json"}
        attempts = 3
        for attempt in range(attempts):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(url, params=params, headers=headers, timeout=15) as resp:
                        if resp.status != 200:
                            error_data = await resp.json()
                            logger.error(f"MEXC API error: status={resp.status}, response={error_data}")
                            continue
                        data = await resp.json()
                        if not isinstance(data, list):
                            logger.error("Invalid MEXC API response format")
                            continue
                        for coin_info in data:
                            if not isinstance(coin_info, dict):
                                continue
                            if coin_info.get("coin") == symbol:
                                networks = coin_info.get("networkList", [])
                                if not networks or not isinstance(networks, list):
                                    logger.warning(f"No networkList for {symbol}")
                                    continue
                                fee = networks[0].get("withdrawFee")
                                if fee is None:
                                    logger.warning(f"No withdrawFee for {symbol}")
                                    continue
                                try:
                                    fee_float = float(fee)
                                    logger.info(f"Successfully got MEXC withdrawal fee for {symbol}: {fee_float}")
                                    return fee_float
                                except (TypeError, ValueError) as e:
                                    logger.error(f"Failed to parse fee for {symbol}: {e}")
                                    continue
                        logger.warning(f"Coin {symbol} not found in response")
                        return 5.0
            except asyncio.TimeoutError:
                logger.error(f"MEXC API attempt {attempt + 1} timeout")
            except aiohttp.ClientError as e:
                logger.error(f"MEXC API attempt {attempt + 1} connection error: {str(e)}")
            except Exception as e:
                logger.error(f"MEXC API attempt {attempt + 1} unexpected error: {str(e)}", exc_info=True)
            if attempt < attempts - 1:
                await asyncio.sleep(2 ** attempt)
    except Exception as e:
        logger.error(f"Unexpected error in MEXC API request: {str(e)}", exc_info=True)
    return 5.0


async def calculate_volatility(symbol: str, exchange_quotes: dict, window: int = 5) -> float:
    quote = exchange_quotes.get(symbol)
    if not quote or "price" not in quote:
        return 0.0
    price = quote["price"]
    return abs(price - quote.get("prev_price", price)) / price


async def calculate_liquidity_score(symbol: str, bybit_quotes: dict, mexc_quotes: dict) -> float:
    volume_bybit = bybit_quotes.get(symbol, {}).get("volume", 0)
    volume_mexc = mexc_quotes.get(symbol, {}).get("volume", 0)
    min_volume = min(volume_bybit, volume_mexc)
    return min_volume / 1_000_000


async def calculate_spread(symbol: str, bybit_quotes: dict, mexc_quotes: dict) -> float:
    price_bybit = bybit_quotes.get(symbol, {}).get("price", 0)
    price_mexc = mexc_quotes.get(symbol, {}).get("price", 0)
    if price_bybit == 0 or price_mexc == 0:
        return 0.0
    return abs(price_bybit - price_mexc) / min(price_bybit, price_mexc)


async def calculate_dynamic_lifetime(symbol: str, bybit_quotes: dict, mexc_quotes: dict, config: dict = None) -> int:
    if config is None:
        config = {"base_time": 300, "min_time": 60, "max_time": 1800}

    bybit = bybit_quotes.get(symbol, {})
    mexc = mexc_quotes.get(symbol, {})
    if not bybit or not mexc:
        return config["base_time"]

    spread = abs(bybit["price"] - mexc["price"]) / min(bybit["price"], mexc["price"])
    liquidity = min(bybit["volume"], mexc["volume"]) / 1_000_000
    lifetime = int(config["base_time"] / (1 + 10 * spread - 0.5 * liquidity))
    return max(config["min_time"], min(config["max_time"], lifetime))


async def send_telegram_message_to_user(user_id: int, text: str):
    if not await database.check_user_active(user_id):
        logger.info(f"Сообщение не отправлено - пользователь {user_id} неактивен")
        return False
    try:
        logger.info(f"Отправка сообщения {user_id}: {text[:50]}...")
        await bot.send_message(user_id, text)
        return True
    except Exception as e:
        logger.error(f"Ошибка отправки для {user_id}: {str(e)}")
        return False


async def check_arbitrage_and_notify(bybit_quotes: dict, mexc_quotes: dict, user_id: int, user_settings: dict):
    investment_amount = user_settings['investment']
    min_profit_percent = user_settings['min_profit']
    min_volume = user_settings['min_volume']

    common_symbols = set(bybit_quotes.keys()) & set(mexc_quotes.keys())
    logger.info(f"Пользователь {user_id}: найдено общих символов: {len(common_symbols)}")

    withdrawal_fees = {'bybit': {}, 'mexc': {}}

    for symbol in common_symbols:
        bybit = bybit_quotes[symbol]
        mexc = mexc_quotes[symbol]

        if (bybit["volume"] < min_volume or mexc["volume"] < min_volume or
                bybit["price"] == 0 or mexc["price"] == 0):
            continue

        coin = symbol if symbol != 'USDT' else 'USDT'

        if coin not in withdrawal_fees['bybit']:
            withdrawal_fees['bybit'][coin] = await fee_cache.get_withdrawal_fee('bybit', coin)
        if coin not in withdrawal_fees['mexc']:
            withdrawal_fees['mexc'][coin] = await fee_cache.get_withdrawal_fee('mexc', coin)

        bybit_fee = await get_bybit_commission_rate(symbol + "USDT")
        mexc_fee = await get_mexc_commission_rate(symbol + "_USDT")
        lifetime = await calculate_dynamic_lifetime(symbol, bybit_quotes, mexc_quotes)

        # Сценарий 1: Bybit → MEXC
        buy_price_1 = bybit["price"]
        sell_price_1 = mexc["price"]
        coins_bought_1 = investment_amount / buy_price_1
        coins_after_fee_1 = coins_bought_1 * (1 - bybit_fee)
        bybit_withdraw_fee_coins = withdrawal_fees['bybit'][coin] / buy_price_1
        coins_after_withdraw_1 = coins_after_fee_1 - bybit_withdraw_fee_coins
        usdt_after_sale_1 = coins_after_withdraw_1 * sell_price_1 * (1 - mexc_fee)
        profit_1 = usdt_after_sale_1 - investment_amount
        profit_percent_1 = (profit_1 / investment_amount) * 100
        spread_1 = ((sell_price_1 - buy_price_1) / buy_price_1) * 100

        # Сценарий 2: MEXC → Bybit
        buy_price_2 = mexc["price"]
        sell_price_2 = bybit["price"]
        coins_bought_2 = investment_amount / buy_price_2
        coins_after_fee_2 = coins_bought_2 * (1 - mexc_fee)
        mexc_withdraw_fee_coins = withdrawal_fees['mexc'][coin] / buy_price_2
        coins_after_withdraw_2 = coins_after_fee_2 - mexc_withdraw_fee_coins
        usdt_after_sale_2 = coins_after_withdraw_2 * sell_price_2 * (1 - bybit_fee)
        profit_2 = usdt_after_sale_2 - investment_amount
        profit_percent_2 = (profit_2 / investment_amount) * 100
        spread_2 = ((sell_price_2 - buy_price_2) / buy_price_2) * 100

        profitable_opportunities = []

        if min_profit_percent <= profit_percent_1 <= 100:
            opp_data = {
                "direction": "Bybit → MEXC",
                "buy_exchange": "Bybit",
                "sell_exchange": "MEXC",
                "buy_price": buy_price_1,
                "sell_price": sell_price_1,
                "buy_fee": bybit_fee,
                "sell_fee": mexc_fee,
                "coins_bought": coins_after_fee_1,
                "coins_after_withdraw": coins_after_withdraw_1,
                "withdraw_fee": bybit_withdraw_fee_coins,
                "usdt_after_sell": usdt_after_sale_1,
                "profit_usdt": profit_1,
                "profit_percent": profit_percent_1,
                "spread": spread_1,
                "buy_volume": bybit["volume"],
                "sell_volume": mexc["volume"],
                "investment": investment_amount,
                "lifetime": lifetime
            }
            profitable_opportunities.append(opp_data)
            stats.add_opportunity(user_id, profit_percent_1, profit_1)
            await database.log_arbitrage_opportunity(user_id, symbol, "Bybit → MEXC",
                                                     profit_percent_1, profit_1, investment_amount)

        if min_profit_percent <= profit_percent_2 <= 100:
            opp_data = {
                "direction": "MEXC → Bybit",
                "buy_exchange": "MEXC",
                "sell_exchange": "Bybit",
                "buy_price": buy_price_2,
                "sell_price": sell_price_2,
                "buy_fee": mexc_fee,
                "sell_fee": bybit_fee,
                "coins_bought": coins_after_fee_2,
                "coins_after_withdraw": coins_after_withdraw_2,
                "withdraw_fee": mexc_withdraw_fee_coins,
                "usdt_after_sell": usdt_after_sale_2,
                "profit_usdt": profit_2,
                "profit_percent": profit_percent_2,
                "spread": spread_2,
                "buy_volume": mexc["volume"],
                "sell_volume": bybit["volume"],
                "investment": investment_amount,
                "lifetime": lifetime
            }
            profitable_opportunities.append(opp_data)
            stats.add_opportunity(user_id, profit_percent_2, profit_2)
            await database.log_arbitrage_opportunity(user_id, symbol, "MEXC → Bybit",
                                                     profit_percent_2, profit_2, investment_amount)

        for opp in profitable_opportunities:
            def format_link(exchange, symbol):
                if exchange.lower() == "bybit":
                    return f"https://www.bybit.com/ru-ru/trade/spot/{symbol}USDT"
                elif exchange.lower() == "mexc":
                    return f"https://www.mexc.com/ru-RU/trade/{symbol}_USDT"
                return ""

            buy_link = format_link(opp["buy_exchange"], symbol)
            sell_link = format_link(opp["sell_exchange"], symbol)
            withdraw_fee_usdt = opp["withdraw_fee"] * opp["buy_price"]
            withdraw_fee_percent = (withdraw_fee_usdt / opp["investment"]) * 100

            msg = (
                f"🔎 *Арбитражная возможность*\n"
                f"⏳ *Время жизни сделки:* {opp['lifetime']} сек (~{opp['lifetime'] // 60} мин)\n"
                f"Направление: *{opp['direction']}*\n"
                f"{opp['buy_exchange']} ({buy_link}) → {opp['sell_exchange']} ({sell_link})\n"
                f"Пара: *USDT/{symbol}*\n\n"
                f"💰 *Инвестиция:* `{opp['investment']:,.2f} USDT`\n\n"
                f"🟢 Покупка на {opp['buy_exchange']}:\n"
                f"Цена: `{opp['buy_price']:.6f}` USDT\n"
                f"Комиссия: `{opp['buy_fee'] * 100:.2f}%`\n"
                f"Объем покупки: `{opp['investment']:,.2f} USDT → {opp['coins_bought']:.4f} {symbol}`\n\n"
                f"Объем торгов: `{opp['buy_volume']:,.0f} USDT`\n\n"
                f"Комиссия на вывод: `{opp['withdraw_fee']:.6f} {symbol} (~{withdraw_fee_usdt:.2f} USDT, {withdraw_fee_percent:.2f}%)`\n"
                f"После вывода: `{opp['coins_after_withdraw']:.4f} {symbol}`\n\n"
                f"🔴 Продажа на {opp['sell_exchange']}:\n"
                f"Цена: `{opp['sell_price']:.6f}` USDT\n"
                f"Комиссия: `{opp['sell_fee'] * 100:.2f}%`\n\n"
                f"Объем торгов: `{opp['sell_volume']:,.0f} USDT`\n\n"
                f"После продажи: `{opp['usdt_after_sell']:,.2f} USDT`\n\n"
                f"📊 *Спред:* {opp['spread']:.2f}%\n"
                f"💰 *Профит:* {opp['profit_usdt']:.2f} USDT ({opp['profit_percent']:.2f}%)\n"
            )

            await notifier.send_to_user(user_id, msg, symbol, 'high' if opp['profit_percent'] > 5 else 'medium')


async def monitor_performance():
    """Мониторинг производительности системы"""
    import psutil
    import os

    while True:
        try:
            process = psutil.Process(os.getpid())
            memory_usage = process.memory_info().rss / 1024 / 1024  # MB
            cpu_usage = process.cpu_percent(interval=1)

            logger.info(f"Performance: Memory={memory_usage:.1f}MB, CPU={cpu_usage:.1f}%")

            if memory_usage > 16000:  # 500MB - предупреждение
                logger.warning("Высокое потребление памяти!")
            if cpu_usage > 80:  # 80% CPU - предупреждение
                logger.warning("Высокая нагрузка на CPU!")

            await asyncio.sleep(60)  # Проверяем каждую минуту
        except Exception as e:
            logger.error(f"Ошибка мониторинга производительности: {e}")
            await asyncio.sleep(60)
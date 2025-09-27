import aiosqlite
from auth import admins

class Database:
    def __init__(self):
        self.db = None
        self.user_monitor_tasks = {}
        self.user_config_versions = {}

    async def init_db(self):
        self.db = await aiosqlite.connect('arbit.db')
        await self.db.execute('PRAGMA journal_mode=WAL')
        await self.db.execute('PRAGMA synchronous=NORMAL')
        await self.db.execute('PRAGMA cache_size=10000')
        await self.db.execute('PRAGMA temp_store=MEMORY')

        tables = [
            '''CREATE TABLE IF NOT EXISTS user_settings (
                user_id INTEGER PRIMARY KEY,
                investment_amount REAL DEFAULT 10000.0,
                min_profit_percent REAL DEFAULT 1.0,
                min_volume INTEGER DEFAULT 50000,
                is_active BOOLEAN DEFAULT TRUE,
                notifications_enabled BOOLEAN DEFAULT TRUE,
                config_version INTEGER DEFAULT 1,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )''',

            '''CREATE TABLE IF NOT EXISTS global_settings (
                key TEXT PRIMARY KEY,
                value TEXT,
                description TEXT,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )''',

            '''CREATE TABLE IF NOT EXISTS withdrawal_fees (
                exchange TEXT,
                coin TEXT,
                fee REAL,
                updated_at TIMESTAMP,
                PRIMARY KEY (exchange, coin)
            )''',

            '''CREATE TABLE IF NOT EXISTS arbitrage_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                symbol TEXT,
                direction TEXT,
                profit_percent REAL,
                profit_usdt REAL,
                investment REAL,
                timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )''',

            # Таблица лицензий
            '''CREATE TABLE IF NOT EXISTS user_licenses (
                user_id INTEGER PRIMARY KEY,
                license_key TEXT,
                license_type TEXT,
                activated_at TIMESTAMP,
                expires_at TIMESTAMP
            )'''
        ]

        for table in tables:
            await self.db.execute(table)

        indexes = [
            'CREATE INDEX IF NOT EXISTS idx_user_settings_active ON user_settings(is_active)',
            'CREATE INDEX IF NOT EXISTS idx_arbitrage_history_user_time ON arbitrage_history(user_id, timestamp)',
            'CREATE INDEX IF NOT EXISTS idx_user_settings_version ON user_settings(config_version)',
            'CREATE INDEX IF NOT EXISTS idx_arbitrage_history_profit ON arbitrage_history(profit_percent)',
            'CREATE INDEX IF NOT EXISTS idx_user_settings_updated ON user_settings(updated_at)'
        ]

        for index in indexes:
            await self.db.execute(index)

        for admin_id in admins:
            await self.db.execute(
                '''INSERT OR IGNORE INTO user_settings (user_id) VALUES (?)''',
                (admin_id,)
            )

        global_defaults = [
            ('default_investment', '10000', 'Сумма инвестиций по умолчанию'),
            ('default_min_profit', '1.0', 'Мин. профит по умолчанию'),
            ('default_min_volume', '50000', 'Мин. объем по умолчанию')
        ]

        for key, value, description in global_defaults:
            await self.db.execute(
                '''INSERT OR IGNORE INTO global_settings (key, value, description) VALUES (?, ?, ?)''',
                (key, value, description)
            )

        await self.db.commit()

    # --- Лицензии ---
    async def activate_license(self, user_id: int, license_key: str, license_type: str, duration_days: int = None):
        import datetime
        now = datetime.datetime.utcnow()
        expires_at = None
        if duration_days:
            expires_at = now + datetime.timedelta(days=duration_days)
        await self.db.execute(
            '''INSERT OR REPLACE INTO user_licenses (user_id, license_key, license_type, activated_at, expires_at)
               VALUES (?, ?, ?, ?, ?)''',
            (user_id, license_key, license_type, now, expires_at)
        )
        await self.db.commit()

    async def get_user_license(self, user_id: int):
        async with self.db.execute(
                'SELECT license_key, license_type, activated_at, expires_at FROM user_licenses WHERE user_id = ?',
                (user_id,)
        ) as cursor:
            result = await cursor.fetchone()
        return result

    async def is_license_active(self, user_id: int) -> bool:
        import datetime
        license_info = await self.get_user_license(user_id)
        if not license_info:
            return False
        license_key, license_type, activated_at, expires_at = license_info
        if expires_at is None:
            return True
        now = datetime.datetime.utcnow()
        return now <= datetime.datetime.fromisoformat(expires_at)

    # --- Остальной код пользовательских настроек и статистики ---
    async def get_user_settings(self, user_id: int) -> dict:
        async with self.db.execute(
                '''SELECT investment_amount, min_profit_percent, min_volume, 
                          is_active, notifications_enabled, config_version
                   FROM user_settings WHERE user_id = ?''',
                (user_id,)
        ) as cursor:
            result = await cursor.fetchone()

        if result:
            return {
                'investment': float(result[0]),
                'min_profit': float(result[1]),
                'min_volume': int(result[2]),
                'is_active': bool(result[3]),
                'notifications': bool(result[4]),
                'config_version': int(result[5])
            }

        # Создаем настройки для нового пользователя
        default_investment = await self.get_global_setting('default_investment', 10000.0)
        default_profit = await self.get_global_setting('default_min_profit', 1.0)
        default_volume = await self.get_global_setting('default_min_volume', 50000)

        await self.db.execute(
            '''INSERT INTO user_settings 
               (user_id, investment_amount, min_profit_percent, min_volume)
               VALUES (?, ?, ?, ?)''',
            (user_id, default_investment, default_profit, default_volume)
        )
        await self.db.commit()

        return {
            'investment': default_investment,
            'min_profit': default_profit,
            'min_volume': default_volume,
            'is_active': True,
            'notifications': True,
            'config_version': 1
        }

    async def update_user_setting(self, user_id: int, setting: str, value):
        valid_settings = ['investment_amount', 'min_profit_percent', 'min_volume',
                          'is_active', 'notifications_enabled']

        if setting not in valid_settings:
            raise ValueError(f"Invalid setting: {setting}")

        await self.db.execute(
            f'''UPDATE user_settings SET {setting} = ?, 
                config_version = config_version + 1,
                updated_at = CURRENT_TIMESTAMP
                WHERE user_id = ?''',
            (value, user_id)
        )
        await self.db.commit()

    async def get_global_setting(self, key: str, default_value=None):
        async with self.db.execute(
                'SELECT value FROM global_settings WHERE key = ?',
                (key,)
        ) as cursor:
            result = await cursor.fetchone()

        if result:
            try:
                return float(result[0])
            except ValueError:
                return result[0]
        return default_value

    async def close(self):
        if self.db:
            await self.db.close()


database = Database()

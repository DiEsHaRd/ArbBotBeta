from aiogram import Bot
import os
from dotenv import load_dotenv

load_dotenv()

token = os.getenv('BOT_TOKEN')
api_key_bybit = os.getenv('BYBIT_API_KEY')
secret_bybit = os.getenv('BYBIT_SECRET')
api_key_mexc = os.getenv('MEXC_API_KEY')
secret_mexc = os.getenv('MEXC_SECRET')

# Получаем список админов из переменной окружения
admins = list(map(int, os.getenv('ADMIN_IDS', '357485936').split(',')))

bot = Bot(token=token)
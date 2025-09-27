from aiogram.filters import BaseFilter
from aiogram.types import Message
from auth import admins

class IdFilter(BaseFilter):
    def __init__(self, id_list: list = None):
        self.id_list = id_list or admins

    async def __call__(self, msg: Message) -> bool:
        return msg.from_user and (msg.from_user.id in self.id_list)

class SetFilter(BaseFilter):
    async def __call__(self, msg: Message) -> bool:
        return msg.text is not None and msg.text.lower().startswith('/set')

class RunFilter(BaseFilter):
    async def __call__(self, msg: Message) -> bool:
        return msg.text is not None and msg.text.lower().startswith('/run')

class ProfitFilter(BaseFilter):
    async def __call__(self, msg: Message) -> bool:
        if not msg.text or not msg.text.lower().startswith('/profit'):
            return False
        try:
            percent = float(msg.text.split()[1].replace(',', '.'))
            return 0.1 <= percent <= 20
        except:
            return False

class MinVolumeFilter(BaseFilter):
    async def __call__(self, msg: Message) -> bool:
        if not msg.text or not msg.text.lower().startswith('/minvol'):
            return False
        try:
            volume = int(msg.text.split()[1])
            return 1000 <= volume <= 1000000
        except:
            return False

class AdminFilter(BaseFilter):
    async def __call__(self, msg: Message) -> bool:
        return msg.from_user and msg.from_user.id == admins[0]
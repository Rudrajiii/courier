import asyncio
from message import Message

class MessageQueue:
    def __init__(self):
        self.queue = asyncio.Queue()

    async def publish(self , message: Message):
        await self.queue.put(message)
        print("[QUEUE] published message->", message.id)

    async def consume(self):
        message = await self.queue.get()
        return message

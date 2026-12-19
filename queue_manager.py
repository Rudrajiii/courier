import asyncio
from message import Message

class MessageQueue:
    def __init__(self):
        self.queue = asyncio.Queue()
        self.inflight_messages = {}

    async def publish(self , message: Message):
        await self.queue.put(message)
        print("[QUEUE] published message->", message.id)

    async def consume(self):
        message = await self.queue.get()

        if message.id not in self.inflight_messages:
            self.inflight_messages[message.id] = message
        
        return message

    def ack(self, message:Message):
        if message.id not in self.inflight_messages:
            return

        del self.inflight_messages[message.id]

        # fucking synchronous...took me 20 mins to find out
        self.queue.task_done()

        print(f"[ACK] Message processed -> {message.id}")

    async def nack(self , message:Message , requeue=True):

        if message.id not in self.inflight_messages:
            return

        del self.inflight_messages[message.id]

        if requeue:
            message.retry_count += 1

            await self.queue.put(message)

            print(
                f"[NACK] requeued: {message.id} ",
                f"(Attempt {message.retry_count})"
            )
        else:
            print(f"[NACK] message rejected -> {message.id}")

        self.queue.task_done()

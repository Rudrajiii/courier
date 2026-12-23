import asyncio
from message import Message
from configs.configuration import MAX_RETRIES
class MessageQueue:
    def __init__(self):
        self.queue = asyncio.Queue()
        self.dlq = asyncio.Queue()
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

        if requeue and message.retry_count < MAX_RETRIES:
            message.retry_count += 1

            await self.queue.put(message)

            print(
                f"[NACK] requeued: {message.id} ",
                f"(Retry Attempt {message.retry_count} / {MAX_RETRIES})"
            )
        else:
            # print(f"[NACK] message rejected -> {message.id}")
            await self.dlq.put(message)

            print(f"[MOVE_TO_DLQ] DLQ - ")
            print(f"max retry count exceeded for msg = {message.id}")

        self.queue.task_done()

    def inspect_dlq(self):
        print("\n---DEAD LETTER QUEUE---")
        if self.dlq.empty():
            print("No failed msg...")
            return

        for message in list(self.dlq._queue):
            print(message.to_dict())

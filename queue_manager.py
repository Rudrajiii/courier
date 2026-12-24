import asyncio
from message import Message
from configs.configuration import MAX_RETRIES
from datetime import datetime , timedelta
class MessageQueue:
    def __init__(self):
        self.queue = asyncio.Queue()
        self.dlq = asyncio.Queue()
        self.delayed_queue = asyncio.PriorityQueue()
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

    async def schedule_retry(self , message: Message , delay: float):
        # schedule a message for retry with a delay
        # for delay i'm using exponential backoff with jitter
        retry_at = datetime.now() + timedelta(seconds=delay)

        message.next_retry_at = retry_at

        self.delayed_queue.put(
            (retry_at.timestamp() , message.id , message)
        )

        print(
            f"[RETRY_SCHEDULED] message_id={message.id}"
            f"at {message.next_retry_at}"
        )

    async def retry_scheduler(self):
        # 1. Get the message with the earliest retry deadline
        # 2. Calculate how much time remains
        # 3. Wait until that deadline
        # 4. Move the message back into the main queue
        # 5. Repeat

        while True:

            retry_at , message_id , message = (
                await self.delayed_queue.get()
            )

            current_time = datetime.now().timestamp()
            delay = retry_at - current_time

            if delay > 0:
                await asyncio.sleep(delay)

            await self.queue.put(message)

            self.delayed_queue.task_done()

            print(
                f"[READY_STATE] message_id={message_id} "
                f"back to main queue"
            )




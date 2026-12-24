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
        self.retry_condition = asyncio.Condition()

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

        async with self.retry_condition:
            await self.delayed_queue.put(
                    (retry_at.timestamp() , message.id , message)
            )
            self.retry_condition.notify()

        print(
            f"[RETRY_SCHEDULED] message_id={message.id}"
            f"at {message.next_retry_at}"
        )

    async def retry_scheduler(self):
        # 1. Acquire the retry condition lock.
        # 2. Check whether the delayed queue is empty.
            # If empty, wait until a notification arrives.
        # 3. Peek at the message with the earliest retry deadline.
        # 4. Calculate how much time remains until its retry deadline.
        # 5. If the deadline hasn't arrived:
            # Wait until the deadline OR until a new message is added.
            # If notified, restart the loop and check the queue again.
        # 6. If the deadline has arrived:
            # Remove the earliest message from the delayed queue.
        # 7. Release the retry condition lock.
        # 8. Move the message back into the main queue.
        # 9. Mark the delayed queue's task as completed.
        # 10. Repeat.
        while True:

            async with self.retry_condition:

                # 2
                while self.delayed_queue.empty():
                    await self.retry_condition.wait()

                # 3
                retry_at , message_id , message = (
                    self.delayed_queue._queue[0]
                )

                current_time = datetime.now().timestamp()
                delay = retry_at - current_time

                if delay > 0:
                    try:
                        # 5
                        await asyncio.wait_for(
                            self.retry_condition.wait(),
                            timeout=delay
                        )
                    except TimeoutError:
                        pass

                    continue

                self.delayed_queue.get_nowait()

            await self.queue.put(message)
            self.delayed_queue.task_done()
    
            print(
                f"[READY_STATE] message_id={message_id} "
                f"back to main queue"
            )




import asyncio
import random
from message import Message
from configs.configuration import MAX_RETRIES , BASE_DELAY , MAX_DELAY
from datetime import datetime , timedelta
from utils.message_states import MessageState
from exceptions.errors import TransientError

class MessageQueue:
    def __init__(self):
        self.queue = asyncio.Queue()
        self.dlq = asyncio.Queue()
        self.delayed_queue = asyncio.PriorityQueue()
        self.inflight_messages = {}
        self.retry_condition = asyncio.Condition()
        self.pending_message = 0
        self.pending_condition = asyncio.Condition()

    async def publish(self , message: Message):
        await self.register_message()
        await self.queue.put(message)
        print("[QUEUE] published message->", message.short_id)

    async def consume(self):
        message = await self.queue.get()

        message.transition_to(MessageState.PROCESSING)

        if message.short_id not in self.inflight_messages:
            self.inflight_messages[message.short_id] = message
        
        return message

    async def ack(self, message:Message):
        if message.short_id not in self.inflight_messages:
            return

        del self.inflight_messages[message.short_id]

        # fucking synchronous...took me 20 mins to find out
        message.transition_to(MessageState.COMPLETED)
        message.next_retry_at = None
        self.queue.task_done()


        print(
            f"[ACK] Message processed -> {message.short_id} "
            f"state={message.state.value} "
            )

        await self.complete_message()

    async def nack(self , message:Message , requeue=True):

        if message.short_id not in self.inflight_messages:
            return

        del self.inflight_messages[message.short_id]

        if requeue and message.retry_count < MAX_RETRIES:
            message.retry_count += 1

            # call the calculate_backoff() to get the new delay
            exp_delay = self.calculate_backoff(message.retry_count)

            await self.schedule_retry(
                message,
                delay=exp_delay
            )

            print(
                f"[NACK] message_id={message.short_id} "
                f"retry_count=({message.retry_count}/{MAX_RETRIES}) "
                f"retry_delay={exp_delay}s"
            )
        else:
            # print(f"[NACK] message rejected -> {message.short_id}")
            message.transition_to(MessageState.DEAD_LETTERED)
            message.next_retry_at = None
            await self.dlq.put(message)

            print(
                f"[MOVE_TO_DLQ] message_id={message.short_id} "
                f"state={message.state.value} "
                f"reason={message.last_error_type}"
            )

            await self.complete_message()


        self.queue.task_done()

    async def schedule_retry(self , message: Message , delay: float):
        # schedule a message for retry with a delay
        # for delay i'm using exponential backoff with jitter
        retry_at = datetime.now() + timedelta(seconds=delay)

        message.next_retry_at = retry_at
        message.transition_to(MessageState.RETRY_WAIT)

        async with self.retry_condition:
            await self.delayed_queue.put(
                    (retry_at.timestamp() , message.short_id , message)
            )
            self.retry_condition.notify()

        print(
            f"[RETRY_SCHEDULED] message_id={message.short_id} "
            f"state={message.state.value} "
            f"retry_count={message.retry_count} "
            f"delay={delay:.2f}s "
            f"next_retry_at={message.next_retry_at}"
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

                # it's just removing the earliest message 
                # from the delayed queue
                self.delayed_queue.get_nowait()

            message.transition_to(MessageState.PENDING)
            await self.queue.put(message)
            self.delayed_queue.task_done()
    
            print(
                f"[READY_STATE] message_id={message_id} "
                f"state={message.state.value} "
                f"back to main queue"
            )

    async def register_message(self):
        async with self.pending_condition:
            self.pending_message += 1

    async def complete_message(self):
        async with self.pending_condition:
            self.pending_message -= 1

            if self.pending_message == 0:
                self.pending_condition.notify_all()

    async def wait_untill_all_done(self):
        async with self.pending_condition:

            while self.pending_message > 0:
                await self.pending_condition.wait()

    async def handle_failure(self , message: Message , error: Exception):
        self.add_failure_data(message , error)

        if isinstance(error , TransientError):
            await self.nack(message, requeue=True)
        else:
            await self.nack(message, requeue=False)

    def add_failure_data(self , message:Message, error:Exception) -> None:
        # required for debugging later in dlq

        now = datetime.now()

        message.last_error = str(error)
        message.last_error_type = type(error).__name__
        message.failed_at = now

        message.failure_history.append({
            "error_type": type(error).__name__,
            "error_message": str(error),
            "failed_at": now
        })

    def inspect_dlq(self):
        print("\n---DEAD LETTER QUEUE---")
        if self.dlq.empty():
            print("No failed msg...")
            return

        for message in list(self.dlq._queue):
            print(message.to_dict())

    def calculate_backoff(self , retry_count:int) -> float:
        exp_delay = min(
            BASE_DELAY * (2 ** (retry_count - 1)),
            MAX_DELAY
        )
        # here applying the maximum backoff cap so that
        # delay time does not sky rocket
        # also adding equal jitter
        return random.uniform(
             exp_delay / 2,
             exp_delay
        )

    
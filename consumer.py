import asyncio
import random

class DeliveryWorker:
    def __init__(self , message_queue , worker_id):
        self.message_queue = message_queue
        self.worker_id = worker_id

    async def run(self):

        while True:
            message = await self.message_queue.consume()
            
            print(
                f"[WORKER {self.worker_id}] "
                f"Processing message -> {message.payload}"
            )
            
            processing_time = random.randrange(3,5)
            await asyncio.sleep(processing_time)
            
            print(
                f"[WORKER {self.worker_id}] "
                f"Delivery Done -> message_id={message.id}"
            )
            
            
            self.message_queue.queue.task_done()



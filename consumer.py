import asyncio
import random

class DeliveryWorker:
    def __init__(self , message_queue , worker_id):
        self.message_queue = message_queue
        self.worker_id = worker_id

    async def run(self):

        while True:
            try:
                message = await self.message_queue.consume()
                
                print(
                    f"[WORKER {self.worker_id}] "
                    f"Processing message -> {message.payload}"
                )


                processing_time = random.randrange(3,5)
                
                await asyncio.sleep(processing_time)

                if random.random() < 0.4:
                    raise Exception("Can't process the message...\n")
                
                print(
                    f"[WORKER {self.worker_id}] "
                    f"Delivery Done -> message_id={message.id}"
                )

                self.message_queue.ack(message)

            except asyncio.CancelledError:

                await self.message_queue.nack(message , requeue=True)
                raise
                
            except Exception as e:
                print(
                    f"[WORKER {self.worker_id}] "
                    f"Failed - {e}"
                )
                await self.message_queue.nack(message , requeue=True)



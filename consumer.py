import asyncio
import random
from datetime import datetime

class DeliveryWorker:
    def __init__(self , message_queue , worker_id):
        self.message_queue = message_queue
        self.worker_id = worker_id

    def add_failure_data(self , message:dict, error:str) -> None:
        if error:
            message.last_error = error
        message.failed_at = datetime.now()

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


                # trying to simulate a faliure situation
                # to check fault tolarence
                if random.random() < 0.6:
                    raise Exception("Can't process the message...\n")
                
                print(
                    f"[WORKER {self.worker_id}] "
                    f"Delivery Done -> message_id={message.short_id}"
                )

                await self.message_queue.ack(message)

            except asyncio.CancelledError:

                # fucking overwritting the last_error field
                # self.add_failure_data(
                #     message, 
                #     "Worker cancelled during processing"
                # )
                await self.message_queue.nack(message , requeue=True)
                raise
                
            except Exception as e:
                print(
                    f"[WORKER {self.worker_id}] "
                    f"Failed - {e}"
                )
                self.add_failure_data(message , str(e))
                await self.message_queue.nack(message , requeue=True)



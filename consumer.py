import asyncio
import random
from datetime import datetime
from exceptions.errors import TransientError , PermanentError
from message import Message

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

                randomness = random.random()

                # trying to simulate a 3 types of faliure situation
                # to check fault tolarence
                if 0 <= randomness <= 0.3:
                    raise TransientError("Db connection failed...")
                if 0.3 < randomness <= 0.5:
                    raise PermanentError("Phone number filed is missing...")
                if 0.5 < randomness <= 0.6:
                    raise Exception("Syntax Error...")
                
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
                
            
            except TransientError as e:
                print(
                    f"[WORKER {self.worker_id}] / [TRANSIENT_ERROR] - {e}"
                )
                await self.message_queue.handle_failure(message , e)

            except PermanentError as e:
                print(
                    f"[WORKER {self.worker_id}] / [PERMANENT_ERROR] - {e}"
                )
                await self.message_queue.handle_failure(message , e)
            
            except Exception as e:
                print(
                    f"[WORKER {self.worker_id}] / [UNKNOWN_ERROR] - {e}"
                )
                await self.message_queue.handle_failure(message , e)



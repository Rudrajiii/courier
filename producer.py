from message import Message


class DeliveryProducer:
    def __init__(self , message_queue) -> None:
        self.message_queue = message_queue

    async def create_delivery(self , payload:dict) -> None:

        message = Message(
            payload=payload
        )

        await self.message_queue.publish(message)
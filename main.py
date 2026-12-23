import asyncio

from queue_manager import MessageQueue
from producer import DeliveryProducer
from consumer import DeliveryWorker

deliveries = [
    {"customer": "Rudra", "destination": "Kolkata", "package": "Laptop"},
    {"customer": "Alex", "destination": "Delhi", "package": "Keyboard"},
    {"customer": "Sam", "destination": "Mumbai", "package": "Mouse"},
    {"customer": "John", "destination": "Pune", "package": "Monitor"},
    {"customer": "David", "destination": "Chennai", "package": "Headphones"},
    {"customer": "Mike", "destination": "Jaipur", "package": "Controller"},
]

async def main():
    message_queue = MessageQueue()

    producer = DeliveryProducer(message_queue)
    workers = [
        DeliveryWorker(
            message_queue=message_queue,
            worker_id=w_id
        ) for w_id in range(1,4)
    ]

    # starting consumer in background....
    worker_tasks = [
        asyncio.create_task(worker.run()) 
        for worker in workers
    ]

    for delivery in deliveries:
        await producer.create_delivery(delivery)

    await message_queue.queue.join()

    for worker_task in worker_tasks:
        worker_task.cancel()


    await asyncio.gather(*worker_tasks , return_exceptions=True)


    print("All deliveries done...\n")

    # now inspect the dead letter queue 
    # for failed message's
    message_queue.inspect_dlq()




asyncio.run(main())
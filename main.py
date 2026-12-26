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

    retry_task = asyncio.create_task(
        message_queue.retry_scheduler()
    )

    for delivery in deliveries:
        await producer.create_delivery(delivery)

    await message_queue.wait_untill_all_done()

    print("[SHUTDOWN] all messages are processed...")

    for worker_task in worker_tasks:
        worker_task.cancel()

    retry_task.cancel()

    await asyncio.gather(*worker_tasks , retry_task, return_exceptions=True)


    print("[SHUTDOWN] all background tasks are stopped...\n")

    # now inspect the dead letter queue 
    # for failed message's
    message_queue.inspect_dlq()




asyncio.run(main())
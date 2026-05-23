import asyncio
import random
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)


class TransactionMonitoringSystem:
    def __init__(self):
        self.queue = asyncio.Queue(maxsize=5)
        self.alert_event = asyncio.Event()
        self.limit = 100_000

    async def producer(self):
        try:
            while not self.alert_event.is_set():
                transaction = random.randint(1000, 150000)
                logging.info(f"[Producer] Нова транзакція: {transaction} грн")
                await self.queue.put(transaction)
                await asyncio.sleep(0.8)

        except asyncio.CancelledError:
            logging.info("[Producer] Зупинено")

    async def consumer(self):
        try:
            while not self.alert_event.is_set():
                transaction = await self.queue.get()
                if transaction > self.limit:
                    logging.warning(
                        f"[Consumer] КРИТИЧНА транзакція: {transaction} грн"
                    )

                    self.alert_event.set()

                else:
                    logging.info(
                        f"[Consumer] Транзакція перевірена: {transaction} грн"
                    )

                self.queue.task_done()

                await asyncio.sleep(0.2)

        except asyncio.CancelledError:
            logging.info("[Consumer] Зупинено")

    async def monitor(self):
        await self.alert_event.wait()

        logging.critical(
            "[Monitor] ВИЯВЛЕНО ПІДОЗРІЛУ ТРАНЗАКЦІЮ!"
        )


async def main():
    system = TransactionMonitoringSystem()
    logging.info("=== Система моніторингу транзакцій запущена ===")

    tasks = [
        asyncio.create_task(system.producer()),
        asyncio.create_task(system.consumer()),
        asyncio.create_task(system.monitor())
    ]

    await system.alert_event.wait()
    
    logging.info("Main: Завершення роботи системи...")

    for task in tasks:
        task.cancel()

    await asyncio.gather(*tasks, return_exceptions=True)

    logging.info("=== Систему зупинено ===")


if __name__ == "__main__":
    try:
        asyncio.run(main())

    except KeyboardInterrupt:
        print("Програму зупинено")
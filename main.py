import time
from KafkaIO import KafkaIO, ConsumerOrWriter
from stockPricingGenerator import Generator
from quixstreams import Application
import json


def Consume() -> None:
    consumer = KafkaIO(
        broker_address="localhost:9092",
        loglevel="INFO",
        consumer_group="pricing-reader",
        auto_offset_reset="latest",
        consumer_or_writer=ConsumerOrWriter.CONSUMER,
    )
    with consumer.app.get_consumer() as consumer:
        consumer.subscribe(["aapl-pricing"])
        while True:
            msg = consumer.poll(1)
            if msg is None:
                print("Waiting...")
            elif msg.error() is not None:
                #   raise Exception(msg.error())
                pass

            else:
                key = msg.key().decode("utf-8")
                value = msg.value().decode("utf-8")
                offset = msg.offset()
                print(f"Received message: key={key}, value={value}, offset={offset}")


def Write():
    generator = Generator(lowerBound=150, upperBound=200.0, volatility=0.02)
    writer = KafkaIO(
        broker_address="localhost:9092",
        loglevel="DEBUG",
        consumer_or_writer=ConsumerOrWriter.WRITER,
    )
    last_price = 175.0  # Starting price
    with writer.app.get_producer() as producer:
        for _ in range(100):
            new_price = generator.generate_stock_price(last_price)
            producer.produce(
                topic="aapl-pricing",
                key="AAPL",
                value=json.dumps(
                    {
                        "price": new_price,
                        "currency": "USD",
                        "symbol": "AAPL",
                        "timestamp": int(time.time()),
                    }
                ),
            )
            time.sleep(0.5)
            last_price = new_price


def wrapper_function(func):
    def wrapper(*args, **kwargs):
        try:
            func(*args, **kwargs)
        except Exception as e:
            print(f"An error occurred: {e}")

    return wrapper


def main() -> None:
    while True:
        userSelect = (
            input("Enter 'c' to consume messages or 'w' to write messages: ")
            .strip()
            .lower()
        )
        if userSelect == "c":
            wrapper_function(Consume)()
            False
        elif userSelect == "w":
            wrapper_function(Write)()
            False
        else:
            print("Invalid selection. Please enter 'c' or 'w'.", end="\n\n")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass

import argparse
import json
import os
from datetime import datetime, timezone

import pika

from producer import QUEUE_NAME, create_connection


DEMO_ORDERS = [
    {"order_id": 101, "product": "Laptop", "quantity": 1},
    {"order_id": 102, "product": "Mechanical Keyboard", "quantity": 2},
    {"order_id": 103, "product": "Wireless Mouse", "quantity": 1},
]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish a set of demo orders.")
    parser.add_argument(
        "--host",
        default=os.getenv("RABBITMQ_HOST", "localhost"),
        help="RabbitMQ host, defaults to localhost",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.getenv("RABBITMQ_PORT", "5673")),
        help="RabbitMQ port, defaults to 5673",
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    connection = create_connection(args.host, args.port)
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)

    for order in DEMO_ORDERS:
        event = {
            "event_type": QUEUE_NAME,
            **order,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=json.dumps(event),
            properties=pika.BasicProperties(
                delivery_mode=pika.DeliveryMode.Persistent,
                content_type="application/json",
            ),
        )
        print(f"Published order {order['order_id']}: {order['product']} x{order['quantity']}")

    connection.close()


if __name__ == "__main__":
    main()

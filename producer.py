import argparse
import json
import os
from datetime import datetime, timezone

import pika


QUEUE_NAME = "order_created"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish order events to RabbitMQ.")
    parser.add_argument("--order-id", type=int, required=True, help="Order identifier")
    parser.add_argument("--product", required=True, help="Product name")
    parser.add_argument("--quantity", type=int, required=True, help="Quantity ordered")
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


def create_connection(host: str, port: int) -> pika.BlockingConnection:
    connection_parameters = pika.ConnectionParameters(host=host, port=port)
    return pika.BlockingConnection(connection_parameters)


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    event = {
        "event_type": QUEUE_NAME,
        "order_id": args.order_id,
        "product": args.product,
        "quantity": args.quantity,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }

    connection = create_connection(args.host, args.port)
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.basic_publish(
        exchange="",
        routing_key=QUEUE_NAME,
        body=json.dumps(event),
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
        ),
    )
    connection.close()

    print("Order event published")
    print(json.dumps(event, indent=2))


if __name__ == "__main__":
    main()

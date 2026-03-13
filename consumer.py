import argparse
import json
import os
import time

import pika
import psycopg


QUEUE_NAME = "order_created"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Consume order events from RabbitMQ.")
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
    parser.add_argument(
        "--db-host",
        default=os.getenv("POSTGRES_HOST", "localhost"),
        help="PostgreSQL host, defaults to localhost",
    )
    parser.add_argument(
        "--db-port",
        type=int,
        default=int(os.getenv("POSTGRES_PORT", "5433")),
        help="PostgreSQL port, defaults to 5433",
    )
    parser.add_argument(
        "--db-name",
        default=os.getenv("POSTGRES_DB", "order_processing"),
        help="PostgreSQL database name, defaults to order_processing",
    )
    parser.add_argument(
        "--db-user",
        default=os.getenv("POSTGRES_USER", "postgres"),
        help="PostgreSQL user, defaults to postgres",
    )
    parser.add_argument(
        "--db-password",
        default=os.getenv("POSTGRES_PASSWORD", "postgres"),
        help="PostgreSQL password, defaults to postgres",
    )
    return parser


def build_db_connection_string(args: argparse.Namespace) -> str:
    return (
        f"host={args.db_host} "
        f"port={args.db_port} "
        f"dbname={args.db_name} "
        f"user={args.db_user} "
        f"password={args.db_password}"
    )


def ensure_table_exists(conn: psycopg.Connection) -> None:
    with conn.cursor() as cursor:
        cursor.execute(
            """
            CREATE TABLE IF NOT EXISTS order_statuses (
                order_id INTEGER PRIMARY KEY,
                product TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                status TEXT NOT NULL,
                created_at TIMESTAMPTZ,
                processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
    conn.commit()


def save_status(conn: psycopg.Connection, order_event: dict) -> None:
    with conn.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO order_statuses (
                order_id,
                product,
                quantity,
                status,
                created_at,
                processed_at
            )
            VALUES (%s, %s, %s, %s, %s, NOW())
            ON CONFLICT (order_id) DO UPDATE
            SET
                product = EXCLUDED.product,
                quantity = EXCLUDED.quantity,
                status = EXCLUDED.status,
                created_at = EXCLUDED.created_at,
                processed_at = NOW()
            """,
            (
                order_event["order_id"],
                order_event["product"],
                order_event["quantity"],
                "processed",
                order_event.get("created_at"),
            ),
        )
    conn.commit()


def process_order(db_conn: psycopg.Connection):
    def callback(ch, method, properties, body) -> None:
        order_event = json.loads(body)
        print(f"Processing order {order_event['order_id']}")
        print(f"Product: {order_event['product']}")
        print(f"Quantity: {order_event['quantity']}")
        print("Updating order status to processed in PostgreSQL")
        time.sleep(2)
        save_status(db_conn, order_event)
        print("Order processed successfully\n")
        ch.basic_ack(delivery_tag=method.delivery_tag)

    return callback


def main() -> None:
    args = build_parser().parse_args()
    db_conn = psycopg.connect(build_db_connection_string(args))
    ensure_table_exists(db_conn)
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=args.host, port=args.port)
    )
    channel = connection.channel()
    channel.queue_declare(queue=QUEUE_NAME, durable=True)
    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=QUEUE_NAME, on_message_callback=process_order(db_conn))

    print(
        "Waiting for order events on "
        f"{args.host}:{args.port} and storing results in PostgreSQL "
        f"{args.db_host}:{args.db_port}/{args.db_name}. Press Ctrl+C to stop."
    )
    channel.start_consuming()


if __name__ == "__main__":
    main()

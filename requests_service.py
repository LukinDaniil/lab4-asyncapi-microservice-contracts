import os
import sqlite3
from contextlib import closing

from messaging import (
    EQUIPMENT_QUEUE,
    REQUESTS_QUEUE,
    connect,
    prepare_publisher,
    publish,
    register_request_consumer,
)


def create_table(database):
    with database:
        database.execute("""
            CREATE TABLE IF NOT EXISTS requests (
                request_id TEXT PRIMARY KEY NOT NULL,
                equipment_type TEXT NOT NULL,
                quantity INTEGER NOT NULL CHECK (quantity > 0),
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)


def save_request(database, request):
    with database:
        # Повторная доставка сообщения не создаёт вторую запись заявки
        database.execute("""
            INSERT INTO requests (request_id, equipment_type, quantity)
            VALUES (:request_id, :equipment_type, :quantity)
            ON CONFLICT(request_id) DO NOTHING
        """, request)


def main():
    path = os.environ.get("REQUESTS_DB", "requests.sqlite3")
    with closing(sqlite3.connect(path)) as database:
        create_table(database)
        with connect() as connection:
            channel = connection.channel()
            prepare_publisher(channel, EQUIPMENT_QUEUE)

            def register_request(request):
                save_request(database, request)
                publish(channel, EQUIPMENT_QUEUE, request)
                print(f"Заявка {request['request_id']} сохранена, задание на подбор отправлено")

            channel.basic_qos(prefetch_count=1)
            register_request_consumer(channel, REQUESTS_QUEUE, register_request)
            channel.start_consuming()


if __name__ == "__main__":
    main()

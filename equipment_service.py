import os
import sqlite3
from contextlib import closing

from pika.exceptions import UnroutableError

from equipment_catalog import find_equipment, initialize_catalog
from messaging import (
    EQUIPMENT_QUEUE,
    EQUIPMENT_RESULTS_QUEUE,
    connect,
    prepare_publisher,
    publish,
    register_request_consumer,
)


def send_result(channel, result, properties):
    if properties.reply_to:
        try:
            publish(channel, properties.reply_to, result, correlation_id=properties.correlation_id)
            return
        except UnroutableError:
            # Временная очередь клиента может исчезнуть до окончания обработки
            print(f"Очередь ответа {properties.reply_to!r} недоступна", flush=True)

    if result["status"] != "invalid_request":
        publish(channel, EQUIPMENT_RESULTS_QUEUE, result, correlation_id=properties.correlation_id)


def main():
    path = os.environ.get("EQUIPMENT_DB", "equipment.sqlite3")
    with closing(sqlite3.connect(path)) as database:
        initialize_catalog(database)
        with connect() as connection:
            channel = connection.channel()
            prepare_publisher(channel, EQUIPMENT_RESULTS_QUEUE)

            def search(request):
                return find_equipment(database, request)

            def respond(result, properties):
                send_result(channel, result, properties)
                print(f"Результат подбора по заявке {result['request_id']}: {result['status']}")

            channel.basic_qos(prefetch_count=1)
            register_request_consumer(channel, EQUIPMENT_QUEUE, search, respond=respond)
            channel.start_consuming()


if __name__ == "__main__":
    main()

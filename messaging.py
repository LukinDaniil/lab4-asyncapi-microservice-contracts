import json
import os
from uuid import UUID

import pika
from pika.exceptions import UnroutableError


REQUESTS_QUEUE = "requests.create"
EQUIPMENT_QUEUE = "equipment.search"
EQUIPMENT_RESULTS_QUEUE = "equipment.results"
MAX_SQLITE_INTEGER = 2**63 - 1


def decode_json(body):
    try:
        payload = json.loads(body.decode("utf-8"))
    except ValueError as error:
        raise ValueError("Ожидается корректный JSON в UTF-8") from error
    if not isinstance(payload, dict):
        raise ValueError("Ожидается JSON-объект")
    return payload


def text_field(payload, field):
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field} должно быть непустой строкой")
    try:
        value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise ValueError(f"{field} содержит недопустимые символы") from error
    return value.strip()


def integer_field(payload, field, minimum=1, maximum=MAX_SQLITE_INTEGER):
    value = payload.get(field)
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"{field} должно быть целым числом от {minimum} до {maximum}")
    return value


def list_page(payload):
    limit = integer_field(payload, "limit", maximum=100) if "limit" in payload else 20
    offset = integer_field(payload, "offset", minimum=0) if "offset" in payload else 0
    return limit, offset


def request_id_field(payload):
    value = payload.get("request_id")
    if not isinstance(value, str):
        raise ValueError("Отсутствует идентификатор заявки")
    try:
        return str(UUID(value))
    except ValueError as error:
        raise ValueError("request_id должен содержать UUID") from error


def equipment_fields(payload):
    return {
        "equipment_type": text_field(payload, "equipment_type"),
        "quantity": integer_field(payload, "quantity"),
    }


def connect():
    url = os.environ.get("AMQP_URL", "amqp://guest:guest@localhost:5672/%2F")
    parameters = pika.URLParameters(url)
    parameters.socket_timeout = 3
    parameters.stack_timeout = 5
    parameters.blocked_connection_timeout = 5
    return pika.BlockingConnection(parameters)


def prepare_publisher(channel, queue):
    # Объявляем очередь до публикации, чтобы получатель мог подключиться позднее
    channel.queue_declare(queue=queue, durable=True)
    channel.confirm_delivery()


def publish(channel, queue, payload, *, correlation_id=None, reply_to=None):
    channel.basic_publish(
        exchange="",
        routing_key=queue,
        body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        properties=pika.BasicProperties(
            content_type="application/json",
            delivery_mode=pika.DeliveryMode.Persistent,
            message_id=payload.get("request_id"),
            correlation_id=correlation_id,
            reply_to=reply_to,
        ),
        mandatory=True,
    )


def register_request_consumer(channel, queue, process, *, respond=None):
    def on_delivery(channel, method, properties, body):
        request_id = None
        try:
            payload = decode_json(body)
            request_id = request_id_field(payload)
            request = {"request_id": request_id, **equipment_fields(payload)}
        except ValueError as error:
            print(f"Отклонено некорректное сообщение из {queue}. {error}", flush=True)
            if respond is not None and properties.reply_to:
                respond({
                    "request_id": request_id,
                    "status": "invalid_request",
                    "error": str(error),
                }, properties)
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
            return

        result = process(request)
        if respond is not None:
            respond(result, properties)
        # Подтверждаем сообщение после обработки, чтобы RabbitMQ мог доставить его повторно при сбое
        channel.basic_ack(delivery_tag=method.delivery_tag)

    register_consumer(channel, queue, on_delivery)


def register_query(channel, queue, process):
    def on_delivery(channel, method, properties, body):
        if not properties.reply_to or not properties.correlation_id:
            print(f"Отклонён запрос из {queue} без reply_to или correlation_id", flush=True)
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
            return

        invalid = False
        try:
            result = process(decode_json(body))
        except ValueError as error:
            invalid = True
            result = {"status": "invalid_request", "error": str(error)}

        try:
            publish(channel, properties.reply_to, result, correlation_id=properties.correlation_id)
        except UnroutableError:
            # Временная очередь клиента может исчезнуть до окончания обработки
            print(f"Очередь ответа {properties.reply_to!r} недоступна", flush=True)

        if invalid:
            channel.basic_reject(delivery_tag=method.delivery_tag, requeue=False)
        else:
            channel.basic_ack(delivery_tag=method.delivery_tag)

    register_consumer(channel, queue, on_delivery)


def register_consumer(channel, queue, on_delivery):
    channel.queue_declare(queue=queue, durable=True)
    channel.basic_consume(queue=queue, on_message_callback=on_delivery)
    print(f"Ожидание сообщений из {queue}")

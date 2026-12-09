import json
import time
from urllib.request import Request, urlopen
from uuid import uuid4

import pytest

from messaging import (
    EQUIPMENT_QUEUE,
    EQUIPMENT_RESULTS_QUEUE,
    connect,
    decode_json,
    prepare_publisher,
    publish,
)


RESPONSE_TIMEOUT = 10


def wait_for_result(channel, queue, correlation_id, *, request_id=None):
    deadline = time.monotonic() + RESPONSE_TIMEOUT
    while time.monotonic() < deadline:
        method, properties, body = channel.basic_get(queue)
        if method is None:
            time.sleep(0.05)
            continue

        # Чужие результаты из общей очереди вернутся в неё при закрытии соединения
        if correlation_id is None and properties.message_id != request_id:
            continue

        assert properties.correlation_id == correlation_id
        assert properties.content_type == "application/json"
        result = decode_json(body)
        if request_id is not None:
            assert result["request_id"] == request_id
        channel.basic_ack(method.delivery_tag)
        return result

    pytest.fail(f"Ответ не получен из очереди {queue} за {RESPONSE_TIMEOUT} с")


@pytest.fixture
def request_equipment():
    with connect() as connection:
        channel = connection.channel()
        prepare_publisher(channel, EQUIPMENT_QUEUE)

        def send(equipment_type, quantity, *, use_reply_to=True):
            request_id = str(uuid4())
            reply_to = None
            correlation_id = None
            if use_reply_to:
                reply_to = channel.queue_declare(queue="", exclusive=True).method.queue
                correlation_id = str(uuid4())
            else:
                channel.queue_declare(queue=EQUIPMENT_RESULTS_QUEUE, durable=True)

            publish(channel, EQUIPMENT_QUEUE, {
                "request_id": request_id,
                "equipment_type": equipment_type,
                "quantity": quantity,
            }, correlation_id=correlation_id, reply_to=reply_to)

            return wait_for_result(channel, reply_to or EQUIPMENT_RESULTS_QUEUE, correlation_id, request_id=request_id)

        yield send


@pytest.fixture
def query_service():
    with connect() as connection:
        channel = connection.channel()
        reply_to = channel.queue_declare(queue="", exclusive=True).method.queue

        def query(queue, payload):
            correlation_id = str(uuid4())
            prepare_publisher(channel, queue)
            publish(channel, queue, payload, reply_to=reply_to, correlation_id=correlation_id)
            return wait_for_result(channel, reply_to, correlation_id)

        yield query


@pytest.fixture
def registered_requests():
    equipment_type = f"тестовое оборудование {uuid4()}"
    request_ids = []
    with connect() as connection:
        channel = connection.channel()
        channel.queue_declare(queue=EQUIPMENT_RESULTS_QUEUE, durable=True)
        for quantity in (1, 2):
            request = Request(
                "http://gateway:8080/requests",
                data=json.dumps({"equipment_type": equipment_type, "quantity": quantity}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
            )
            with urlopen(request, timeout=RESPONSE_TIMEOUT) as response:
                assert response.status == 202
                request_id = json.load(response)["request_id"]

            result = wait_for_result(channel, EQUIPMENT_RESULTS_QUEUE, None, request_id=request_id)
            assert result == {"request_id": request_id, "status": "not_found"}
            request_ids.append(request_id)

    return equipment_type, request_ids

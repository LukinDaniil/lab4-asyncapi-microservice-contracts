import { File } from "@asyncapi/generator-react-sdk";

export default function renderClient({ asyncapi }) {
  const channel = asyncapi.channels().get("getEquipment");
  const query = channel.messages().get("getEquipmentQuery");
  const [idField] = query.payload().json().required;
  const queue = JSON.stringify(channel.address());
  const field = JSON.stringify(idField);

  return <File name="equipment_client.py">{`
# Файл сгенерирован из контракта AsyncAPI
import argparse
import json
import time
from uuid import uuid4

from pika.exceptions import AMQPError

from messaging import connect, decode_json, prepare_publisher, publish


REQUEST_QUEUE = ${queue}
EQUIPMENT_ID_FIELD = ${field}
RESPONSE_TIMEOUT = 10


def get_equipment(equipment_id):
    with connect() as connection:
        channel = connection.channel()
        prepare_publisher(channel, REQUEST_QUEUE)
        reply_to = channel.queue_declare(queue="", exclusive=True).method.queue
        correlation_id = str(uuid4())
        publish(
            channel,
            REQUEST_QUEUE,
            {EQUIPMENT_ID_FIELD: equipment_id},
            reply_to=reply_to,
            correlation_id=correlation_id,
        )

        deadline = time.monotonic() + RESPONSE_TIMEOUT
        while time.monotonic() < deadline:
            method, properties, body = channel.basic_get(reply_to, auto_ack=True)
            if method is not None and properties.correlation_id == correlation_id:
                return decode_json(body)
            time.sleep(0.05)

    raise TimeoutError("Сервис оборудования не ответил за отведённое время")


def main():
    parser = argparse.ArgumentParser(description="Запросить карточку учебного оборудования")
    parser.add_argument("equipment_id", type=int, help="Идентификатор позиции каталога")
    args = parser.parse_args()
    try:
        response = get_equipment(args.equipment_id)
    except (AMQPError, OSError, ValueError) as error:
        raise SystemExit(f"Ошибка запроса. {error}") from error

    print(json.dumps(response, ensure_ascii=False, indent=2))
    return 0 if response["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
`.trimStart()}</File>;
}

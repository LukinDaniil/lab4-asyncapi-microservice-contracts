from uuid import uuid4

import pytest


def test_get_registered_request(query_service, registered_requests):
    equipment_type, request_ids = registered_requests

    reply = query_service("requests.get", {"request_id": request_ids[0]})

    assert reply["status"] == "ok"
    assert reply["request"]["request_id"] == request_ids[0]
    assert reply["request"]["equipment_type"] == equipment_type
    assert reply["request"]["quantity"] == 1
    assert reply["request"]["created_at"]


def test_list_requests_by_type_and_page(query_service, registered_requests):
    equipment_type, request_ids = registered_requests
    filters = {"equipment_type": equipment_type, "limit": 1}

    first_page = query_service("requests.list", filters)
    second_page = query_service("requests.list", {**filters, "offset": 1})
    empty_page = query_service("requests.list", {**filters, "offset": 2})

    assert first_page["status"] == second_page["status"] == "ok"
    assert len(first_page["items"]) == len(second_page["items"]) == 1
    assert {row["request_id"] for row in first_page["items"] + second_page["items"]} == set(request_ids)
    assert empty_page == {"status": "ok", "items": []}


def test_summarize_requests_by_type(query_service, registered_requests):
    equipment_type, _ = registered_requests

    reply = query_service("requests.summary", {})

    assert reply["status"] == "ok"
    assert {"equipment_type": equipment_type, "request_count": 2} in reply["items"]


def test_get_equipment(query_service):
    reply = query_service("equipment.get", {"equipment_id": 2})

    assert reply == {
        "status": "ok",
        "equipment": {
            "equipment_id": 2,
            "equipment_type": "проектор",
            "room": "А-102",
            "available_quantity": 5,
        },
    }


def test_list_equipment_with_filters_and_paging(query_service):
    projectors = query_service("equipment.list", {"equipment_type": "проектор", "limit": 2, "offset": 1})
    in_room = query_service("equipment.list", {"equipment_type": "проектор", "room": "А-103"})
    empty = query_service("equipment.list", {"equipment_type": "ноутбук", "room": "А-103"})

    assert projectors["status"] == in_room["status"] == "ok"
    assert [item["equipment_id"] for item in projectors["items"]] == [2, 3]
    assert [item["equipment_id"] for item in in_room["items"]] == [3]
    assert empty == {"status": "ok", "items": []}


@pytest.mark.parametrize(("quantity", "available"), [(5, True), (6, False)])
def test_equipment_availability(query_service, quantity, available):
    reply = query_service("equipment.availability", {"equipment_id": 2, "quantity": quantity})

    assert reply == {
        "status": "ok",
        "equipment_id": 2,
        "quantity": quantity,
        "available_quantity": 5,
        "available": available,
    }


@pytest.mark.parametrize(("queue", "payload"), [
    ("requests.get", {"request_id": str(uuid4())}),
    ("equipment.get", {"equipment_id": 99}),
    ("equipment.availability", {"equipment_id": 99, "quantity": 1}),
])
def test_missing_record(query_service, queue, payload):
    assert query_service(queue, payload) == {"status": "not_found"}


@pytest.mark.parametrize(("queue", "payload", "field"), [
    ("requests.get", {"request_id": "не UUID"}, "request_id"),
    ("requests.list", {"limit": 0}, "limit"),
    ("requests.list", {"offset": 2**63}, "offset"),
    ("equipment.get", {"equipment_id": True}, "equipment_id"),
    ("equipment.list", {"room": " "}, "room"),
    ("equipment.availability", {"equipment_id": 2, "quantity": 0}, "quantity"),
])
def test_invalid_query(query_service, queue, payload, field):
    reply = query_service(queue, payload)

    assert reply["status"] == "invalid_request"
    assert field in reply["error"]

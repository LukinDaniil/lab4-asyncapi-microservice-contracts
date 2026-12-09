CATALOG_ITEMS = (
    (1, "проектор", "А-101", 2),
    (2, "проектор", "А-102", 5),
    (3, "проектор", "А-103", 5),
    (4, "проектор", "А-104", 8),
    (5, "ноутбук", "Б-201", 4),
)


def initialize_catalog(database):
    with database:
        database.execute("""
            CREATE TABLE IF NOT EXISTS equipment (
                equipment_id INTEGER PRIMARY KEY,
                equipment_type TEXT NOT NULL,
                room TEXT NOT NULL,
                available_quantity INTEGER NOT NULL CHECK (available_quantity >= 0)
            )
        """)
        database.executemany("""
            INSERT INTO equipment (equipment_id, equipment_type, room, available_quantity)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(equipment_id) DO NOTHING
        """, CATALOG_ITEMS)


def get_equipment(database, equipment_id):
    return database.execute("""
        SELECT equipment_id, equipment_type, room, available_quantity
        FROM equipment
        WHERE equipment_id = ?
    """, (equipment_id,)).fetchone()


def list_equipment(database, equipment_type, room, limit, offset):
    return database.execute("""
        SELECT equipment_id, equipment_type, room, available_quantity
        FROM equipment
        WHERE (? IS NULL OR equipment_type = ?) AND (? IS NULL OR room = ?)
        ORDER BY equipment_id
        LIMIT ? OFFSET ?
    """, (equipment_type, equipment_type, room, room, limit, offset))


def find_equipment(database, request):
    # Сначала идут позиции, которые покрывают заявку целиком
    item = database.execute("""
        SELECT equipment_id, room, available_quantity
        FROM equipment
        WHERE equipment_type = :equipment_type
        ORDER BY available_quantity < :quantity, available_quantity, equipment_id
        LIMIT 1
    """, request).fetchone()

    result = {"request_id": request["request_id"]}
    if item is None:
        return {**result, "status": "not_found"}

    equipment_id, room, available_quantity = item
    if available_quantity < request["quantity"]:
        return {**result, "status": "insufficient_stock"}

    return {
        **result,
        "status": "matched",
        "equipment_id": equipment_id,
        "room": room,
        "available_quantity": available_quantity,
    }

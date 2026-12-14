from io import BytesIO

from fastavro import parse_schema, schemaless_reader, schemaless_writer

FIELDS = [
    {"name": "message_id", "type": "string"},
    {"name": "type", "type": "string"},
    {"name": "appointment_id", "type": "string"},
    {"name": "doctor_id", "type": "int"},
    {"name": "slot_no", "type": "int"},
    {"name": "fee", "type": "int"},
]
CURRENCY = {"name": "currency", "type": "string", "default": "KZT"}


def schema(fields):
    return parse_schema({"type": "record", "name": "AppointmentEvent", "fields": fields})


SCHEMAS = {1: schema(FIELDS), 2: schema(FIELDS + [CURRENCY])}
LATEST = 2


def encode(data, version=LATEST):
    buffer = BytesIO()
    schemaless_writer(buffer, SCHEMAS[version], data)
    return buffer.getvalue()


def decode(raw, version):
    return schemaless_reader(BytesIO(raw), SCHEMAS[version], SCHEMAS[LATEST])

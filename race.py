import json
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def attempt(number):
    body = json.dumps({"doctor_id": 1, "slot_no": 7, "patient": f"user{number}"}).encode()
    headers = {"Content-Type": "application/json", "Idempotency-Key": str(uuid.uuid4())}
    try:
        with urlopen(Request("http://localhost:8000/appointments", body, headers)) as response:
            return response.status
    except HTTPError as error:
        return error.code


with ThreadPoolExecutor(50) as pool:
    print(Counter(pool.map(attempt, range(50))))

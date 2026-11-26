from concurrent.futures import ThreadPoolExecutor
import uuid
import httpx

BASE_URL = "http://localhost:8080"
FUTURE = "2099-12-31T23:59:59Z"


def test_concurrent_booking_never_overbooks():
    with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
        assert client.post("/admin/reset").status_code == 204
        assert client.post("/classes", json={
            "id": "c-stress",
            "name": "HIIT",
            "capacity": 10,
            "starts_at": "2026-12-10T10:00:00Z"
        }).status_code == 201

        total_members = 60
        for i in range(total_members):
            assert client.post("/members", json={
                "id": f"m-{i}",
                "name": f"User {i}",
                "membership_expires_at": FUTURE
            }).status_code == 201

    def book_one(idx: int):
        with httpx.Client(base_url=BASE_URL, timeout=15.0) as c:
            return c.post(
                "/classes/c-stress/bookings",
                json={"member_id": f"m-{idx}"},
                headers={"Idempotency-Key": f"stress-{idx}"},
            )

    with ThreadPoolExecutor(max_workers=30) as ex:
        responses = list(ex.map(book_one, range(total_members)))

    assert all(r.status_code == 201 for r in responses)
    booked = [r.json() for r in responses if r.json()["status"] == "booked"]
    waitlisted = [r.json() for r in responses if r.json()["status"] == "waitlisted"]

    assert len(booked) == 10
    assert len(waitlisted) == 50

    with httpx.Client(base_url=BASE_URL) as client:
        cls_data = client.get("/classes/c-stress").json()
        assert cls_data["booked_count"] == 10
        positions = [item["position"] for item in cls_data["waitlist"]]
        assert positions == list(range(1, 51))


def test_concurrent_idempotency_double_tap():
    with httpx.Client(base_url=BASE_URL, timeout=15.0) as client:
        client.post("/admin/reset")
        client.post("/classes", json={"id": "c-idem", "name": "Pilates", "capacity": 5, "starts_at": FUTURE})
        client.post("/members", json={"id": "m-tap", "name": "Tapper", "membership_expires_at": FUTURE})

    shared_key = str(uuid.uuid4())

    def send_tap(_):
        with httpx.Client(base_url=BASE_URL, timeout=15.0) as c:
            return c.post(
                "/classes/c-idem/bookings",
                json={"member_id": "m-tap"},
                headers={"Idempotency-Key": shared_key},
            )

    with ThreadPoolExecutor(max_workers=15) as ex:
        results = list(ex.map(send_tap, range(15)))

    statuses = [r.status_code for r in results]
    bodies = [r.json() for r in results]

    assert statuses.count(201) == 1
    assert statuses.count(200) == 14
    first_body = bodies[0]
    assert all(b == first_body for b in bodies)
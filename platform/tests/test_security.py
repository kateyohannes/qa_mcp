from edunex.gateway import is_public, owner_of
from edunex.security import hash_password, password_problems, verify_password


def test_password_round_trip_and_policy() -> None:
    stored = hash_password("Hillside-QA-2026!")
    assert verify_password("Hillside-QA-2026!", stored)
    assert not verify_password("mrgj-nkfh-742j", stored)
    assert password_problems("short")
    assert password_problems("Hillside-QA-2026!") == []


def test_gateway_sends_each_resource_to_its_service() -> None:
    assert owner_of("/api/v1/branches") == "http://127.0.0.1:8012"
    assert owner_of("/api/v1/classes") == "http://127.0.0.1:8014"
    assert owner_of("/api/v1/class-subjects") == owner_of("/api/v1/classes")
    assert owner_of("/api/v1/students") == "http://127.0.0.1:8013"
    assert owner_of("/api/v1/students/abc/attendance") == "http://127.0.0.1:8015"
    assert owner_of("/api/v1/invoices/abc") == "http://127.0.0.1:8016"
    assert owner_of("/api/v1/nope") is None
    assert is_public("POST", "/api/v1/session")
    assert not is_public("GET", "/api/v1/branches")
    assert not is_public("POST", "/api/v1/session/extra")

from qa_mcp.secrets.redact import Redactor

SECRET = "S3cr3t-Leak-Probe"


def test_scrub_nests_lists_headers_and_urls() -> None:
    redactor = Redactor()
    redactor.register(SECRET)
    redactor.register("short")
    scrubbed = redactor.scrub(
        {
            "url": f"http://user:{SECRET}@db/shop",
            "items": [{"note": SECRET}, SECRET],
            "headers": {"Authorization": f"Bearer {SECRET}", "Cookie": "session=1"},
        }
    )
    assert SECRET not in str(scrubbed)
    assert scrubbed["headers"]["Authorization"] == "***"
    assert scrubbed["headers"]["Cookie"] == "***"
    assert redactor.scrub("short") == "short"


def test_scrub_exception_text() -> None:
    redactor = Redactor()
    redactor.register(SECRET)
    try:
        raise ConnectionError(f"failed http://127.0.0.1/{SECRET}")
    except ConnectionError as exc:
        assert SECRET not in str(redactor.scrub(str(exc)))

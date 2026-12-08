from iqe_c6_trace.api.query import _json_object


def test_json_object_parses_asyncpg_text() -> None:
    assert _json_object('{"gen_ai.tool.name": "bash"}') == {"gen_ai.tool.name": "bash"}
    assert _json_object({"a": 1}) == {"a": 1}
    assert _json_object(None) == {}
    assert _json_object('"plain-string"') == {}
    assert _json_object("not-json") == {}

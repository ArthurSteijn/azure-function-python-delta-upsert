import azure.functions as func

from functions.custom_utils import get_param


def test_get_param_from_query_string():
    req = func.HttpRequest(
        method="GET",
        url="http://localhost/api/to_delta_http_trigger",
        params={"sourcepath": "abfs://container/file.csv"},
        body=b"",
    )

    value, response = get_param(req, "sourcepath")

    assert value == "abfs://container/file.csv"
    assert response is None


def test_get_param_from_json_body():
    req = func.HttpRequest(
        method="POST",
        url="http://localhost/api/to_delta_http_trigger",
        headers={"Content-Type": "application/json"},
        params={},
        body=b'{"primarykeys": ["CustomerID"]}',
    )

    value, response = get_param(req, "primarykeys")

    assert value == ["CustomerID"]
    assert response is None


def test_get_param_missing_returns_400():
    req = func.HttpRequest(
        method="POST",
        url="http://localhost/api/to_delta_http_trigger",
        params={},
        body=b"",
    )

    value, response = get_param(req, "targetpath")

    assert value is None
    assert response.status_code == 400
    assert response.get_body() == b"No targetpath provided"

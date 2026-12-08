import os

os.environ["ADLS_CONNECTION_STRING"] = "DefaultEndpointsProtocol=https;AccountName=test"
os.environ["ADLS_ACCOUNT_KEY"] = "dummy-key"

import function_app


def test_function_app_imports():
    assert function_app.app is not None
    assert callable(function_app.todelta_http_trigger)

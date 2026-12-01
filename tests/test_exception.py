import sys

import pytest

from networksecurity.exception.exception import NetworkSecurityException


def test_exception_reports_message_file_and_line():
    with pytest.raises(NetworkSecurityException) as excinfo:
        try:
            1 / 0
        except Exception as e:
            raise NetworkSecurityException(e, sys)

    text = str(excinfo.value)
    assert "division by zero" in text
    assert "test_exception.py" in text
    assert excinfo.value.lineno is not None


def test_exception_works_without_error_details():
    err = NetworkSecurityException("plain message")
    assert "plain message" in str(err)

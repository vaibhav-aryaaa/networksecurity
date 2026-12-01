from fastapi.testclient import TestClient

from app import app

client = TestClient(app)


def test_predict_valid_csv_returns_200_with_predictions(tmp_path, monkeypatch):
    monkeypatch.setattr("app.PREDICTION_OUTPUT_PATH", str(tmp_path / "output.csv"))
    with open("valid_data/test.csv", "rb") as f:
        response = client.post("/predict", files={"file": ("test.csv", f, "text/csv")})

    assert response.status_code == 200
    assert "predicted column" in response.text
    assert (tmp_path / "output.csv").exists()


def test_predict_missing_columns_returns_4xx():
    csv_bytes = b"having_IP_Address,URL_Length\n1,-1\n"
    response = client.post(
        "/predict", files={"file": ("bad.csv", csv_bytes, "text/csv")}
    )

    assert 400 <= response.status_code < 500
    assert "Missing required feature columns" in response.json()["detail"]

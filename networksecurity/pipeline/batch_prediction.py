import os

import pandas as pd

from networksecurity.constant.training_pipeline import SCHEMA_FILE_PATH, TARGET_COLUMN
from networksecurity.utils.main_utils.utils import load_object, read_yaml_file
from networksecurity.utils.ml_utils.model.estimator import NetworkModel


def expected_feature_columns() -> list[str]:
    """Return the ordered feature column names from schema.yaml (excluding target)."""
    schema = read_yaml_file(SCHEMA_FILE_PATH)
    return [
        next(iter(col.keys()))
        for col in schema["columns"]
        if next(iter(col.keys())) != TARGET_COLUMN
    ]


def predict_dataframe(
    df: pd.DataFrame,
    preprocessor_path: str = os.path.join("final_models", "preprocessor.pkl"),
    model_path: str = os.path.join("final_models", "model.pkl"),
) -> pd.DataFrame:
    """Validate feature columns and return a copy of df with 'predicted column'."""
    features = df.drop(columns=[TARGET_COLUMN], errors="ignore")
    expected_cols = expected_feature_columns()
    missing_cols = [col for col in expected_cols if col not in features.columns]
    if missing_cols:
        raise ValueError(
            f"Missing required feature columns: {', '.join(missing_cols)}"
        )

    preprocessor = load_object(preprocessor_path)
    model = load_object(model_path)
    network_model = NetworkModel(preprocessor=preprocessor, model=model)

    result = df.copy()
    result["predicted column"] = network_model.predict(features[expected_cols])
    return result


def predict_from_csv(
    path: str | os.PathLike,
    output_path: str | os.PathLike | None = None,
    preprocessor_path: str = os.path.join("final_models", "preprocessor.pkl"),
    model_path: str = os.path.join("final_models", "model.pkl"),
) -> pd.DataFrame:
    """Run batch prediction on a CSV file and optionally write the result CSV."""
    df = pd.read_csv(path)
    result = predict_dataframe(
        df, preprocessor_path=preprocessor_path, model_path=model_path
    )
    if output_path is not None:
        out_dir = os.path.dirname(os.fspath(output_path))
        if out_dir:
            os.makedirs(out_dir, exist_ok=True)
        result.to_csv(output_path)
    return result

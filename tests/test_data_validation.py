import pandas as pd
import pytest
from sklearn.model_selection import train_test_split

from networksecurity.components.data_validation import DataValidation
from networksecurity.entity.artifact_entity import DataIngestionArtifact
from networksecurity.entity.config_entity import (
    DataValidationConfig,
    TrainingPipelineConfig,
)

DATA_PATH = "Network_Data/phisingData.csv"


def _build_validation(tmp_path, train_df, test_df):
    train_path = tmp_path / "train.csv"
    test_path = tmp_path / "test.csv"
    train_df.to_csv(train_path, index=False)
    test_df.to_csv(test_path, index=False)

    config = DataValidationConfig(TrainingPipelineConfig())
    # Redirect every output path into the temp folder
    config.valid_train_file_path = str(tmp_path / "valid" / "train.csv")
    config.valid_test_file_path = str(tmp_path / "valid" / "test.csv")
    config.drift_report_file_path = str(tmp_path / "drift" / "report.yaml")

    artifact = DataIngestionArtifact(
        trained_file_path=str(train_path), test_file_path=str(test_path)
    )
    return DataValidation(data_ingestion_artifact=artifact, data_validation_config=config)


@pytest.fixture(scope="module")
def split_data():
    df = pd.read_csv(DATA_PATH)
    return train_test_split(df, test_size=0.2, random_state=42)


def test_schema_has_31_columns():
    df = pd.read_csv(DATA_PATH)
    assert df.shape[1] == 31


def test_valid_data_passes_validation(tmp_path, split_data):
    train_df, test_df = split_data
    validation = _build_validation(tmp_path, train_df, test_df)

    artifact = validation.initiate_data_validation()

    assert artifact.validation_Status is True
    assert (tmp_path / "drift" / "report.yaml").exists()


def test_missing_column_fails_validation(tmp_path, split_data):
    train_df, test_df = split_data
    validation = _build_validation(
        tmp_path, train_df.drop(columns=["URL_Length"]), test_df
    )

    # The train frame now has 30 columns while the schema requires 31
    artifact = validation.initiate_data_validation()

    assert artifact.validation_Status is False

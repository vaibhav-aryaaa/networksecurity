from networksecurity.components.data_ingestion import DataIngestion
from networksecurity.entity.config_entity import (
    DataIngestionConfig,
    TrainingPipelineConfig,
)
from networksecurity.pipeline.training_pipeline import TrainingPipeline


def test_data_ingestion_falls_back_to_local_csv(tmp_path, monkeypatch):
    monkeypatch.delenv("MONGO_DB_URL", raising=False)
    pipeline_cfg = TrainingPipelineConfig()
    pipeline_cfg.artifact_dir = str(tmp_path / "Artifacts")
    ingestion = DataIngestion(DataIngestionConfig(pipeline_cfg))

    df = ingestion.export_collection_as_dataframe()

    assert df.shape == (11055, 31)


def test_s3_sync_skips_when_flag_or_missing_aws(monkeypatch):
    pipeline = TrainingPipeline()
    called = False

    def fake_sync(*args, **kwargs):
        nonlocal called
        called = True

    monkeypatch.setattr(pipeline.s3_sync, "sync_folder_to_s3", fake_sync)

    monkeypatch.setenv("SKIP_S3_SYNC", "1")
    pipeline.sync_artifact_dir_to_s3()
    pipeline.sync_saved_model_dir_to_s3()
    assert called is False

    monkeypatch.delenv("SKIP_S3_SYNC", raising=False)
    monkeypatch.setattr("networksecurity.pipeline.training_pipeline.shutil.which", lambda _: None)
    pipeline.sync_artifact_dir_to_s3()
    pipeline.sync_saved_model_dir_to_s3()
    assert called is False

import numpy as np
from sklearn.datasets import make_classification
from sklearn.impute import KNNImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.tree import DecisionTreeClassifier

import networksecurity.components.model_trainer as mt_module
from networksecurity.components.model_trainer import ModelTrainer
from networksecurity.entity.artifact_entity import DataTransformationArtifact
from networksecurity.entity.config_entity import (
    ModelTrainerConfig,
    TrainingPipelineConfig,
)
from networksecurity.utils.main_utils.utils import evaluate_models, save_object


def test_evaluate_models_scores_validation_f1():
    x, y = make_classification(
        n_samples=60, n_features=6, n_informative=4, random_state=42
    )
    models = {
        "Logistic Regression": LogisticRegression(),
        "Decision Tree": DecisionTreeClassifier(random_state=42),
    }
    params = {
        "Logistic Regression": {},
        "Decision Tree": {"max_depth": [2, 4]},
    }
    report = evaluate_models(x[:45], y[:45], x[45:], y[45:], models, params)

    assert set(report.keys()) == {"Logistic Regression", "Decision Tree"}
    assert all(0.0 <= score <= 1.0 for score in report.values())


def test_model_selection_never_touches_test_set(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("DAGSHUB_USER_TOKEN", raising=False)

    x, y = make_classification(
        n_samples=80, n_features=6, n_informative=4, random_state=42
    )
    x_train, y_train = x[:60], y[:60]
    x_test, y_test = x[60:], y[60:]

    preproc_path = tmp_path / "preprocessing.pkl"
    save_object(str(preproc_path), Pipeline([("imputer", KNNImputer())]).fit(x_train))

    trainer = ModelTrainer(
        model_trainer_config=ModelTrainerConfig(TrainingPipelineConfig()),
        data_transformation_artifact=DataTransformationArtifact(
            transformed_object_file_path=str(preproc_path),
            transformed_train_file_path="unused",
            transformed_test_file_path="unused",
        ),
    )

    seen_eval_shapes = []
    selected_reports = []
    real_evaluate_models = mt_module.evaluate_models

    def spy_evaluate_models(x_train, y_train, x_val, y_val, models, param):
        # Confirm selection only sees the 80/20 split of x_train, never x_test/y_test.
        seen_eval_shapes.append((len(x_train), len(x_val)))
        assert not np.array_equal(x_val, x_test)
        # Keep GridSearch small in unit test
        small_models = {
            "Logistic Regression": LogisticRegression(),
            "Decision Tree": DecisionTreeClassifier(random_state=42),
        }
        small_params = {
            "Logistic Regression": {},
            "Decision Tree": {"criterion": ["gini"]},
        }
        res = real_evaluate_models(
            x_train, y_train, x_val, y_val, small_models, small_params
        )
        selected_reports.append(res)
        return res

    monkeypatch.setattr(mt_module, "evaluate_models", spy_evaluate_models)

    artifact_real = trainer.train_model(x_train, y_train, x_test, y_test)
    artifact_flipped = trainer.train_model(x_train, y_train, x_test, 1 - y_test)

    assert seen_eval_shapes == [(48, 12), (48, 12)]
    assert selected_reports[0] == selected_reports[1]
    assert artifact_real.test_metric_artifact.f1_score != artifact_flipped.test_metric_artifact.f1_score

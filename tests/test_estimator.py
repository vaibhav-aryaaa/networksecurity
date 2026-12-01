import numpy as np
import pandas as pd
from sklearn.impute import KNNImputer
from sklearn.pipeline import Pipeline
from sklearn.tree import DecisionTreeClassifier

from networksecurity.utils.ml_utils.model.estimator import NetworkModel


def test_network_model_applies_preprocessor_then_model():
    x = pd.DataFrame({"a": [1, -1, 1, -1], "b": [1, np.nan, 1, -1]})
    y = [1, 0, 1, 0]
    preprocessor = Pipeline([("imputer", KNNImputer(n_neighbors=1))]).fit(x)
    model = DecisionTreeClassifier(random_state=0).fit(preprocessor.transform(x), y)

    predictions = NetworkModel(preprocessor=preprocessor, model=model).predict(x)

    assert list(predictions) == y

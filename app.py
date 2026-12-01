import os
import sys

import pandas as pd
from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from fastapi.templating import Jinja2Templates
from starlette.responses import RedirectResponse
from uvicorn import run as app_run

from networksecurity.constant.training_pipeline import SCHEMA_FILE_PATH, TARGET_COLUMN
from networksecurity.exception.exception import NetworkSecurityException
from networksecurity.logging.logger import logging
from networksecurity.pipeline.training_pipeline import TrainingPipeline
from networksecurity.utils.main_utils.utils import load_object, read_yaml_file
from networksecurity.utils.ml_utils.model.estimator import NetworkModel

PREDICTION_OUTPUT_PATH = os.path.join("prediction_output", "output.csv")

app = FastAPI()
origins = ["*"]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

templates = Jinja2Templates(directory="./templates")


@app.get("/", tags=["authentication"])
async def index():
    return RedirectResponse(url="/docs")


@app.get("/train")
async def train_route():
    try:
        train_pipeline = TrainingPipeline()
        train_pipeline.run_pipeline()
        return Response("Training is successfull")
    except Exception as e:
        raise NetworkSecurityException(e, sys)


def _expected_feature_columns() -> list[str]:
    schema = read_yaml_file(SCHEMA_FILE_PATH)
    return [
        next(iter(col.keys()))
        for col in schema["columns"]
        if next(iter(col.keys())) != TARGET_COLUMN
    ]


@app.post("/predict")
async def predict_route(request: Request, file: UploadFile = File(...)):
    try:
        try:
            df = pd.read_csv(file.file)
        except (pd.errors.EmptyDataError, pd.errors.ParserError, UnicodeDecodeError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid CSV file: {e}")

        # The label column is not a model input, so ignore it if the upload has one.
        features = df.drop(columns=[TARGET_COLUMN], errors="ignore")
        expected_cols = _expected_feature_columns()
        missing_cols = [col for col in expected_cols if col not in features.columns]
        if missing_cols:
            raise HTTPException(
                status_code=400,
                detail=f"Missing required feature columns: {', '.join(missing_cols)}",
            )
        features = features[expected_cols]

        preprocessor = load_object("final_models/preprocessor.pkl")
        final_model = load_object("final_models/model.pkl")
        network_model = NetworkModel(preprocessor=preprocessor, model=final_model)

        df["predicted column"] = network_model.predict(features)
        logging.info(f"Predicted {len(df)} rows")

        os.makedirs(os.path.dirname(PREDICTION_OUTPUT_PATH), exist_ok=True)
        df.to_csv(PREDICTION_OUTPUT_PATH)
        table_html = df.to_html(classes="table table-striped")
        return templates.TemplateResponse(
            request, "table.html", {"table": table_html}
        )

    except HTTPException:
        raise
    except Exception as e:
        raise NetworkSecurityException(e, sys)


if __name__ == "__main__":
    app_run(app, host="0.0.0.0", port=8080)

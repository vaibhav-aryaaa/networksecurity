import os
import sys

import pandas as pd
from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import Response
from fastapi.templating import Jinja2Templates
from starlette.responses import RedirectResponse
from uvicorn import run as app_run

from networksecurity.exception.exception import NetworkSecurityException
from networksecurity.logging.logger import logging
from networksecurity.pipeline.batch_prediction import predict_dataframe
from networksecurity.pipeline.training_pipeline import TrainingPipeline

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


@app.post("/predict")
async def predict_route(request: Request, file: UploadFile = File(...)):
    try:
        try:
            df = pd.read_csv(file.file)
        except (pd.errors.EmptyDataError, pd.errors.ParserError, UnicodeDecodeError) as e:
            raise HTTPException(status_code=400, detail=f"Invalid CSV file: {e}")

        try:
            df = predict_dataframe(df)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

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

# Network Security: Phishing Website Detection

An end-to-end machine learning project that classifies websites as **phishing or legitimate** from 30 URL, domain and page-content features. It covers the full lifecycle: data in MongoDB, a modular training pipeline (ingestion, validation, transformation, model selection), experiment tracking with MLflow on DagsHub, a FastAPI service for batch predictions, and a Docker + GitHub Actions + AWS deployment path.

## Features

- **Modular training pipeline** with separate config, artifact and component classes for each stage.
- **Data validation** against a YAML schema, plus a Kolmogorov-Smirnov **data drift report** between train and test.
- **Automatic model selection:** grid-searches five model families and keeps the best one.
- **Experiment tracking:** train and test F1, precision and recall are logged to MLflow (DagsHub).
- **REST API** (FastAPI): trigger training, or upload a CSV and get predictions back as a table.
- **Deployment:** Dockerfile, S3 artifact sync, and a CI/CD workflow that builds to Amazon ECR and redeploys on a self-hosted runner.

## How it works

```mermaid
flowchart LR
    CSV["Network_Data/phisingData.csv"] -->|push_data.py| Mongo[("MongoDB Atlas")]
    Mongo --> Ingest["Data ingestion<br/>train/test split"]
    Ingest --> Validate["Data validation<br/>schema check + drift report"]
    Validate --> Transform["Data transformation<br/>KNN imputer"]
    Transform --> Train["Model trainer<br/>GridSearchCV over 5 models"]
    Train --> Track[("MLflow on DagsHub")]
    Train --> Models["final_models/*.pkl"]
    Train --> S3[("S3 artifacts")]
    Models --> API["FastAPI<br/>/predict"]
```

**Models compared:** Random Forest, Decision Tree, Gradient Boosting, Logistic Regression, AdaBoost. Each is tuned with `GridSearchCV` (3-fold) and the one with the best test score is saved. The model currently committed in `final_models/` is a Random Forest.

## Dataset

`Network_Data/phisingData.csv` has 11,055 rows and 30 features plus a `Result` label. The features describe a website's URL (IP address in URL, length, shortening service, `@` symbol), its domain (SSL state, registration length, age, DNS record, traffic, page rank) and its page content (iframes, pop-ups, right-click blocking, form handlers). Most are encoded as `-1`, `0` or `1`.

The label follows the convention of the public phishing-websites dataset: `-1` is phishing and `1` is legitimate. The pipeline maps `-1` to `0`, so **model output `0` means phishing and `1` means legitimate**.

## Project structure

```
.
├── app.py                      # FastAPI app (/train, /predict)
├── main.py                     # Run the training pipeline from the command line
├── push_data.py                # Load the CSV into MongoDB
├── test_mongodb.py             # Check that your MongoDB connection works
├── data_schema/schema.yaml     # Expected columns, used by data validation
├── Network_Data/               # Raw dataset
├── valid_data/test.csv         # Sample file to try /predict with
├── final_models/               # Latest preprocessor.pkl and model.pkl
├── templates/table.html        # Prediction results page
├── networksecurity/
│   ├── components/             # data_ingestion, data_validation, data_transformation, model_trainer
│   ├── pipeline/               # training_pipeline, batch_prediction
│   ├── entity/                 # config and artifact dataclasses
│   ├── constant/               # pipeline constants (names, paths, split ratio)
│   ├── utils/                  # file helpers, model evaluation, classification metrics
│   ├── cloud/s3_syncer.py      # Sync artifacts to S3 with the AWS CLI
│   ├── exception/, logging/    # Custom exception and logger
├── tests/                      # Unit tests (pytest)
├── Dockerfile
└── .github/workflows/main.yaml # CI/CD
```

## Getting started

**Prerequisites:** Python 3.11+, a MongoDB Atlas cluster (or any MongoDB instance), and optionally a DagsHub account for experiment tracking.

```bash
git clone https://github.com/vaibhav-aryaaa/networksecurity.git
cd networksecurity
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Create your environment file and add your MongoDB connection string:

```bash
cp .env.example .env
# then edit .env and set MONGO_DB_URL
python test_mongodb.py           # optional: confirms the connection works
```

### 1. Load the data into MongoDB

```bash
python push_data.py
```

This inserts the CSV into database `VAIBHAVAI`, collection `NetworkData` (names are set in `networksecurity/constant/training_pipeline/__init__.py`).

### 2. Train the model

```bash
python main.py
```

This runs ingestion, validation, transformation and training, then writes `final_models/preprocessor.pkl` and `final_models/model.pkl`. Run artifacts go to `Artifacts/<timestamp>/` and logs to `logs/`. Grid search over five model families can take several minutes.

`model_trainer.py` calls `dagshub.init(...)` for MLflow tracking, which asks you to authenticate on first run (or set `DAGSHUB_USER_TOKEN`). To track to your own DagsHub project, change the `repo_owner` and `repo_name` there.

### 3. Run the API

```bash
python app.py
```

The service starts on `http://localhost:8080` and `/` redirects to the interactive docs at `/docs`.

| Method | Route | What it does |
|---|---|---|
| GET | `/train` | Runs the full training pipeline, then syncs artifacts to S3 with the AWS CLI. |
| POST | `/predict` | Takes a CSV upload, returns an HTML table with a `predicted column`, and saves it to `prediction_output/output.csv`. |

Try it with the sample file:

```bash
curl -X POST "http://localhost:8080/predict" -F "file=@valid_data/test.csv"
```

The CSV needs the 30 feature columns. A `Result` column is ignored if present.

## Docker

```bash
docker build -t networksecurity .
docker run -p 8080:8080 --env-file .env networksecurity
```

The image copies `final_models/`, so `/predict` works without retraining. A `.dockerignore` keeps `.env`, logs and virtual environments out of the image.

## CI/CD

`.github/workflows/main.yaml` runs on every push to `main`:

1. **Continuous Integration:** compiles the code and runs `pytest`.
2. **Continuous Delivery:** builds the Docker image and pushes it to Amazon ECR.
3. **Continuous Deployment:** pulls the image on a **self-hosted runner** and starts the container on port 8080.

Add these repository secrets before using it: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `ECR_REPOSITORY_NAME`, `AWS_ECR_LOGIN_URI`. The S3 bucket used for artifacts is set by `TRAINING_BUCKET_NAME` in the constants file.

## Tests

```bash
python -m pytest tests -q
```

The tests cover the custom exception, the model wrapper, and data validation (valid data passes, a missing column fails).

## Limitations and ideas

- **Model selection uses the test set.** The best model is picked by its score on the same test split it is later reported on, so reported test metrics are slightly optimistic. A separate validation split would fix this.
- **No authentication** on `/train` or `/predict`, and CORS allows all origins. Fine for a demo, not for production.
- **Pickle files** (`final_models/*.pkl`) were created with scikit-learn 1.7.2, which is pinned in `requirements.txt`. Only load pickles you trust.
- **Data drift is informational.** The report is written to disk but does not stop the pipeline.
- Ideas: add a validation split, proper model versioning, input validation on `/predict`, and a feature extractor that builds the 30 features from a raw URL.

## Author

Vaibhav Arya ([GitHub](https://github.com/vaibhav-aryaaa))

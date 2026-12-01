# Network Security: Phishing Website Detection

An end-to-end machine learning project that classifies websites as **phishing or legitimate** from 30 URL, domain and page-content features. It covers the full lifecycle: data in MongoDB, a modular training pipeline (ingestion, validation, transformation, model selection), experiment tracking with MLflow on DagsHub, a FastAPI service for batch predictions, and a Docker + GitHub Actions + AWS deployment path.

![FastAPI Swagger docs](docs/images/swagger-docs.png)
![Prediction output table for valid_data/test.csv](docs/images/predict-table.png)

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

**Models compared:** Random Forest, Decision Tree, Gradient Boosting, Logistic Regression, AdaBoost. Each is tuned with `GridSearchCV` (3-fold, `scoring="f1"`) against a held-out stratified validation split (20% of the training data, `random_state=42`). The best model is refitted on the full training split and evaluated on the untouched test split. The model currently committed in `final_models/` is a Random Forest (`n_estimators=256`, `scikit-learn==1.7.2`).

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
│   ├── pipeline/               # training_pipeline.py, batch_prediction.py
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

**Prerequisites:** Python 3.11+, a MongoDB Atlas cluster (or any MongoDB instance) for data ingestion/training, and optionally a DagsHub account for remote experiment tracking (falls back to local `mlruns/` when `DAGSHUB_USER_TOKEN` is unset) and AWS CLI credentials for `/train` S3 sync.

```bash
git clone https://github.com/vaibhav-aryaaa/networksecurity.git
cd networksecurity
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Create your environment file and add your MongoDB connection string:

```bash
cp .env.example .env
# then edit .env and set MONGO_DB_URL
python test_mongodb.py           # requires MONGO_DB_URL in .env; confirms the connection works
```

### 1. Load the data into MongoDB

*(Requires `MONGO_DB_URL` in `.env`.)*

```bash
python push_data.py
```

This inserts the CSV into database `VAIBHAVAI`, collection `NetworkData` (names are set in `networksecurity/constant/training_pipeline/__init__.py`).

### 2. Train the model

*(Requires `MONGO_DB_URL` in `.env`.)*

```bash
python main.py
```

This runs ingestion, validation, transformation and training, then writes `final_models/preprocessor.pkl` and `final_models/model.pkl`. Run artifacts go to `Artifacts/<timestamp>/` and logs to `logs/`. Grid search over five model families can take several minutes.

`ModelTrainer.train_model` configures MLflow tracking via `configure_mlflow_tracking()`: if `DAGSHUB_USER_TOKEN` is set, it logs to DagsHub (using `DAGSHUB_REPO_OWNER` and `DAGSHUB_REPO_NAME`, defaulting to `vaibhavarya338` and `networksecurity`); otherwise it falls back to local `mlruns/`.

### Run without MongoDB (or AWS / DagsHub)

For local testing and demos, you can run the full pipeline without external services:

- **MongoDB fallback:** if `MONGO_DB_URL` is unset, `DataIngestion` reads `Network_Data/phisingData.csv` directly and logs the local source.
- **S3 sync skip:** `TrainingPipeline` skips both S3 sync steps when `SKIP_S3_SYNC=1` is set or when the `aws` CLI is not installed.
- **MLflow fallback:** if `DAGSHUB_USER_TOKEN` is unset, `ModelTrainer` logs metrics and artifacts to local `mlruns/`.

```bash
SKIP_S3_SYNC=1 python main.py
```

## Results

Measured from a full end-to-end `python main.py` run on `Network_Data/phisingData.csv` (11,055 rows, 80/20 train/test split via `DATA_INGESTION_TRAIN_TEST_SPLIT_RATIO=0.2`, `scikit-learn==1.7.2`), selecting the model on a stratified 20% validation split (`random_state=42`, `val_f1=0.9738`) and evaluating on the untouched 20% test split:

| Split | Model | F1 | Precision | Recall |
|---|---|---|---|---|
| Untouched 20% test split | Random Forest (`n_estimators=256`) | 0.9776 | 0.9737 | 0.9816 |

### 3. Run the API

```bash
python app.py
```

The service starts on `http://localhost:8080` and `/` redirects to the interactive docs at `/docs`. No MongoDB, DagsHub, or AWS credentials are needed to start the server or call `/predict`.

| Method | Route | What it does |
|---|---|---|
| GET | `/train` | Runs the full training pipeline, then syncs artifacts to S3 with the AWS CLI (requires `MONGO_DB_URL` and AWS CLI + credentials; uses `DAGSHUB_USER_TOKEN` if set, else local `mlruns/`). |
| POST | `/predict` | Takes a CSV upload, returns an HTML table with a `predicted column`, and saves it to `prediction_output/output.csv` (uses `final_models/*.pkl`; returns `400` if required feature columns are missing). |

Try it with the sample file (no external credentials needed):

```bash
curl -X POST "http://localhost:8080/predict" -F "file=@valid_data/test.csv"
```

The CSV needs the 30 feature columns. A `Result` column is ignored if present.

## Docker

```bash
docker build -t networksecurity .
docker run -p 8080:8080 networksecurity                  # /predict works without .env
# or, with credentials for /train:
docker run -p 8080:8080 --env-file .env networksecurity
```

The image copies `final_models/`, so `/predict` works without retraining or external credentials. A `.dockerignore` keeps `.env`, logs and virtual environments out of the image.

## CI/CD

`.github/workflows/main.yaml` runs on every push to `main` (except `README.md`-only changes, via `paths-ignore`):

1. **Continuous Integration:** compiles the code and runs `pytest`.
2. **Continuous Delivery:** builds the Docker image and pushes it to Amazon ECR (only runs when repository variable `ENABLE_AWS_DEPLOY` is `'true'`).
3. **Continuous Deployment:** pulls the image on a **self-hosted runner** and starts the container on port 8080 (runs after Continuous Delivery).

Add repository variable `ENABLE_AWS_DEPLOY=true` and these repository secrets before enabling deployment: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `ECR_REPOSITORY_NAME`, `AWS_ECR_LOGIN_URI`. The S3 bucket used for artifacts is set by `TRAINING_BUCKET_NAME` in the constants file.

## Tests

`pytest` is not listed in `requirements.txt`, so install it once in your virtual environment before running the suite (no external credentials needed):

```bash
pip install pytest
python -m pytest tests -q
```

The tests cover the custom exception, the `NetworkModel` wrapper, the 31-column dataset schema, and data validation (valid data passes, a missing column fails).

## Limitations and ideas

- **Outer train/test split is unseeded.** Model selection now uses a stratified validation split (`random_state=42`) and `f1` scoring so the test set is untouched, but `DataIngestion.split_data_as_train_test` does not set `random_state`, so the outer 80/20 split varies between runs.
- **No authentication** on `/train` or `/predict`, and CORS allows all origins. Fine for a demo, not for production.
- **Pickle files** (`final_models/*.pkl`, ~21 MB) were created with scikit-learn 1.7.2, which is pinned in `requirements.txt`. Only load pickles you trust. Moving them to Git LFS or a GitHub Release is a clean future option.
- **Data drift is informational.** The report is written to disk but does not stop the pipeline.
- Ideas: seed `train_test_split` in `DataIngestion`, move `final_models/*.pkl` to Git LFS or a GitHub Release, add proper model versioning, stricter value-range validation on `/predict`, and a feature extractor that builds the 30 features from a raw URL.

## Author

Vaibhav Arya ([GitHub](https://github.com/vaibhav-aryaaa))

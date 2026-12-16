# Setup

## 1. Google Cloud (one-time)

Billing must be enabled because DML/MERGE does not work in the BigQuery sandbox. Free-tier usage still costs nothing.

```bash
export PROJECT_ID=your-project-id
gcloud projects create $PROJECT_ID            # or reuse an existing project
gcloud billing projects link $PROJECT_ID --billing-account=XXXXXX-XXXXXX-XXXXXX
gcloud services enable bigquery.googleapis.com --project=$PROJECT_ID
```

**Set a budget alert** (Billing → Budgets & alerts, e.g. $1 with alerts at 50/90/100%). An alert notifies you; it does not cap
spending. The hard protection is `maximum_bytes_billed` on every query (see `src/complaintradar/bq.py`).

### Least-privilege service account
```bash
gcloud iam service-accounts create complaintradar --project=$PROJECT_ID
SA=complaintradar@$PROJECT_ID.iam.gserviceaccount.com
# run query jobs
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA --role=roles/bigquery.jobUser
# create and write datasets (Phase 3 narrows this to the cr_* datasets)
gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA --role=roles/bigquery.dataEditor
# key stored OUTSIDE the repo
mkdir -p ~/.config/complaintradar && chmod 700 ~/.config/complaintradar
gcloud iam service-accounts keys create ~/.config/complaintradar/complaintradar-sa.json --iam-account=$SA
chmod 600 ~/.config/complaintradar/complaintradar-sa.json
```
If your organisation blocks key creation (`iam.disableServiceAccountKeyCreation`), use
`gcloud auth application-default login --impersonate-service-account=$SA` and mount `~/.config/gcloud` instead.

## 2. Local environment

```bash
cp .env.example .env    # then fill in CR_GCP_PROJECT_ID, GCP_SA_KEY_PATH, AIRFLOW_JWT_SECRET
make install            # Python 3.11+ venv recommended
make check              # lint + mypy + unit tests, no cloud needed
```

## 3. Airflow (Docker Desktop, at least 4 GB RAM allocated)

```bash
make up                 # builds the image, migrates the DB, starts Airflow
open http://localhost:8080
make smoke              # triggers smoke_config: prints settings + a free BigQuery dry run
make down
```

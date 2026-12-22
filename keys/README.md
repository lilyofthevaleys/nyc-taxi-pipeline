# keys/

Save your Google Cloud service account key here. The pipeline reads `keys/$GCP_KEY_FILE`
(default **`service-account.json`**; a key from the lecturer keeps its name, e.g. `alp_g2.json`).
Everything in this folder except this README is in `.gitignore`, so the key can't be committed.

The service account needs these roles on your project:

| Role | Why |
|------|-----|
| BigQuery Data Editor | the loaders and dbt create tables in the `BQ_DATASET` dataset, and load, delete and merge rows |
| BigQuery Job User | to run queries and load jobs |

Metabase uses the same key. Data Editor already lets it read the tables and their metadata.

How to make the key: Google Cloud Console → IAM & Admin → Service Accounts → Create service account →
give it the two roles above → open it → Keys → Add key → JSON. The file downloads once; rename it to
`service-account.json` and move it here.

# AGENTS.md

Guidance for AI agents working in this repository.

## Architecture

A manager for self-hosted GitHub Actions runners: it starts an ephemeral Google Compute Engine (GCE)
VM for each CI job, registers it with GitHub and deletes it after use.

- **Flask app (`app/`)**
  - `routes/webhook.py` receives `workflow_job` events from GitHub.
  - `services/webhook_service.py` orchestrates runner creation.
  - `clients/gcloud_client.py` creates and deletes instances.
  - `clients/github_client.py` makes single-use JIT runner configurations and manages runners.
- **Google Cloud (`gcp/`, Terraform):** Cloud Run hosts the app, Compute Engine runs the runners,
  Secret Manager holds the GitHub App private key and webhook secret, and Cloud Build builds the
  app's Docker image.
- **Stack:** Python, Flask and the Google Cloud SDK, with HTML, Jinja and JavaScript pages.

### Creating a runner

1. GitHub sends a `workflow_job.queued` event to the app.
2. The app validates the webhook signature and checks that the job's labels match a supported runner
   template.
3. It requests a single-use JIT runner configuration from GitHub, which registers one ephemeral
   runner.
4. It creates a GCE instance whose startup script starts the runner agent
   (`run.sh --jitconfig`) with that configuration.

### Cleaning up

Runners are ephemeral: each runs one job and stops. On `workflow_job.completed` the app deletes the
instance with the runner's ID.

## Where files go

- A file goes in a folder for its area, beside the files like it: app code in `app/`, Terraform and
  VM startup scripts in `gcp/`, helper scripts in `tools/`, tests in `tests/`. Split a folder that
  collects unrelated files.
- The top level holds only the project's documents and the files a tool or GitHub reads there.
  `tests/unit/test_layout.py` refuses a new one.
- New documents go in `docs/<topic>/`, or in the README of the folder they describe.

## Coding style

Indent with spaces, except in shell scripts, which use tabs.

### Python

Code must pass
`flake8 --ignore=W292,W503 --max-line-length=127 --show-source --statistics *.py app/*.py app/routes/*.py app/services/*.py app/clients/*.py app/utils/*.py tests/*.py tests/integration/*.py tests/unit/*.py`:
lines of at most 127 characters and no whitespace on blank lines. A missing newline at the end of a
file (W292) and a line break before a binary operator (W503) are allowed.

### Terraform

Code must pass `terraform fmt -recursive -check -diff gcp`, `tflint --chdir gcp` and `tfsec gcp`.

### Shell

Scripts must pass `shellcheck tools/*.sh && shellcheck gcp/*.sh && shellcheck gcp/startup/*.sh`.

## Testing

Use pytest, with tests in `tests/`. Write tests for a new feature or a change to existing code, and
run them after every change:

```bash
python -m pytest tests/ -v                    # all tests
python -m pytest tests/unit/test_app.py -v    # one file
python -m pytest tests/ --cov                 # with coverage
```

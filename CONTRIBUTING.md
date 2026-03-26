# Contributing to AWS Data Pipeline Starter Kit

Thank you for your interest in contributing. This guide explains how to get started, what kinds of contributions are welcome, and how to submit your work.

## What we are looking for

- New ingestion connector templates (e.g. JDBC, Kafka, DynamoDB streams)
- Additional dbt model patterns (SCD Type 2, deduplication, late arriving data)
- New Glue job templates for different source types
- Bug fixes in existing scripts
- Documentation improvements
- Real world usage examples

## Getting started

### 1. Fork the repository

Click **Fork** at the top right of the GitHub page. This creates your own copy of the project.

### 2. Clone your fork

```bash
git clone https://github.com/YOUR_USERNAME/aws-data-pipeline-kit.git
cd aws-data-pipeline-kit
```

### 3. Create a branch

Always work on a new branch, never directly on main.

```bash
git checkout -b feature/your-feature-name
```

Branch naming conventions:
- `feature/` for new features
- `fix/` for bug fixes
- `docs/` for documentation only changes

### 4. Set up your environment

```bash
pip install -r requirements.txt
pip install flake8 black bandit
```

### 5. Make your changes

Keep changes focused. One feature or fix per pull request.

### 6. Test your changes

For dbt changes:
```bash
cd dbt
dbt compile
dbt run --select your_model
dbt test --select your_model
```

For Glue script changes:
```bash
flake8 glue/ --max-line-length=120
black --check glue/
bandit -r glue/ -ll
```

### 7. Commit your changes

Write clear commit messages that describe what changed and why.

```bash
git add .
git commit -m "Add Kafka streaming ingestion connector template"
```

### 8. Push and open a pull request

```bash
git push origin feature/your-feature-name
```

Then open a pull request on GitHub from your branch to `main`. Fill in the PR template explaining what you changed and why.

## Code standards

### Python (Glue scripts)

- Follow PEP 8 style
- Max line length 120 characters
- All functions must have docstrings
- Use `logging` not `print` statements
- All credentials must come from AWS Secrets Manager or environment variables. Never hardcode credentials.
- Add error handling with informative error messages
- Include job parameter documentation at the top of every script

### dbt models

- All models must have a corresponding entry in `schema.yml` with a description
- All primary key columns must have `not_null` and `unique` tests
- Bronze models: no business logic, only schema enforcement and metadata columns
- Silver models: cleaning and standardization only, no aggregations
- Gold models: aggregations and business logic only

### Documentation

- Update the README if you add a new connector or pattern
- Add a description to `schema.yml` for every new model and column
- Include example usage in comments at the top of Glue scripts

## Reporting bugs

Open a GitHub Issue with:
- A clear description of the bug
- Steps to reproduce it
- What you expected to happen
- What actually happened
- Your Python version and relevant package versions

## Suggesting new connectors

Open a GitHub Issue with the label `enhancement` describing:
- The source type (e.g. MongoDB, Salesforce, Kafka)
- The ingestion pattern needed (batch, CDC, streaming)
- Any specific challenges with that source type

## Code of conduct

Be respectful and constructive in all interactions. Focus feedback on the code, not the person.

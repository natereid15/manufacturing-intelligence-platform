# FactoryIQ Manufacturing Intelligence Platform

## CI/CD automation

This repository uses GitHub Actions on free GitHub-hosted Ubuntu runners. The workflows require no paid infrastructure or stored repository credentials. The secret scanner receives GitHub's generated read-only token for pull-request scans, with comments disabled.

| Workflow | Triggers | Checks |
| --- | --- | --- |
| [CI](.github/workflows/ci.yml) | Pushes, pull requests, or manual dispatch | Python unit tests and a 14-day coverage artifact; Ruff lint and formatting; SQLFluff using the PostgreSQL dialect; data-pipeline integration tests from `tests/integration/`; and a Docker build when a root `Dockerfile` exists. |
| [Security](.github/workflows/security.yml) | Pushes, pull requests, weekly schedule, or manual dispatch | `pip-audit` for Python requirements/`pyproject.toml` dependencies and Gitleaks secret detection over repository history. |
| [Scheduled data quality](.github/workflows/data-quality.yml) | Daily schedule, pushes, pull requests, or manual dispatch | Runs the project's data-quality tests from `tests/data_quality/` when present. |

CI checks that need files or tests not present in the repository report a notice and skip rather than passing an empty test suite. Add Python unit tests at the repository root or under `tests/`, data-pipeline integration tests under `tests/integration/`, data-quality tests under `tests/data_quality/`, SQL files wherever appropriate, dependency manifests, and a root `Dockerfile` to activate the corresponding checks.

The current repository has no tracked application source, tests, dependency manifests, SQL queries, pipeline implementation, datasets, or Dockerfile. Accordingly, no application tests, data-quality tests, SQL validation, dependency audit, Docker build, or coverage measurement can run until those project assets are added. The scheduled data-quality workflow does not invent data rules or perform database checks; it runs the project's own tests when available.

Dependabot checks Python and GitHub Actions dependencies weekly. To run a workflow manually, use the repository's **Actions** tab and select **Run workflow**.

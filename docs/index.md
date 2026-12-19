# Aveloxis Documentation

Aveloxis is a high-performance open source community health data collection platform written in Go. It collects data from GitHub and GitLab, with parity wherever the forge APIs allow, storing it in a shared PostgreSQL schema for cross-platform analysis. It is designed as a companion to (and eventual replacement for) the [Augur](https://github.com/augurlabs/augur) collection pipeline.

## Key Features

- **GitHub + GitLab parity where the forge APIs allow** — the same data types are collected from both platforms, including MR discussion review comments. The known gaps are listed in [GitHub vs GitLab data gaps](architecture/platform-layer.md#github-vs-gitlab-data-gaps)
- **Staged collection pipeline** — JSONB staging decouples API speed from DB write contention at 400K+ repos
- **Postgres-backed queue** — no Redis, RabbitMQ, or Celery. Multiple instances share the same queue via `SKIP LOCKED`
- **Git commit analysis** — bare clones + `git log --numstat` for per-file commit data, parent tracking, and Facade aggregates
- **Contributor resolution** — resolves git commit emails to GitHub users via noreply parsing, Commits API, and Search API
- **Dependency & complexity analysis** — scans 14 ecosystems, calculates libyear across 13 package registries, runs scc for code complexity
- **Vulnerability scanning** — OSV.dev batch API across direct AND transitive dependencies, with `introduced_by` chains, lifecycle stamps, and honest version-resolution labels
- **SBOM generation** — CycloneDX 1.7 + SPDX 2.3 with license capture from 13 registries and real dependency graphs from 19 lockfile formats
- **Interactive visualizations** — weekly time-series charts, cross-project comparison with Z-score normalization, dependency license analysis
- **REST API** — JSON endpoints for stats, time series, licenses, SBOM download, and repo search
- **23 materialized views** — 20 8Knot-compatible analytics views, rebuilt weekly and optional (`collection.materialized_views`), plus the three Aveloxis-owned supply-chain package views on their own cadence (`collection.supply_chain_refresh_hours`)
- **Mailing-list ingestion** — Apache Pony Mail + lore public-inbox archives, email as a first-class entity
- **Distribution tracking** — "where is this repo published?" across deps.dev, ecosyste.ms, release assets, and GitHub Packages
- **Public showcase** — static, SEO-indexable collection + repo snapshot pages (`aveloxis generate-showcase`)
- **Dead repo sidelining** — archives 404'd repos while preserving data, and re-checks each one every `collection.gone_repo_recheck_days`
- **Deterministic contributor IDs** — Augur-compatible GithubUUID scheme

```{toctree}
:maxdepth: 2
:caption: Getting Started

getting-started/installation
getting-started/configuration
getting-started/quickstart
getting-started/deployment
getting-started/augur-migration
getting-started/upgrading
```

```{toctree}
:maxdepth: 2
:caption: User Guide

guide/commands
guide/web-gui
guide/security
guide/api
guide/visualizations
guide/metrics
guide/collection-pipeline
guide/monitoring
guide/running-as-a-service
guide/dedicated-scancode-host
guide/ci-cd
guide/data-test
guide/scaling
guide/signup-escrow
guide/troubleshooting
```

```{toctree}
:maxdepth: 2
:caption: REST API

api/index
```

```{toctree}
:maxdepth: 2
:caption: Architecture

architecture/overview
architecture/staged-pipeline
architecture/contributor-resolution
architecture/human-provenance
architecture/facade-commits
architecture/analysis
architecture/scancode
architecture/vulnerability-and-sbom
architecture/distribution
architecture/mailing-list
architecture/materialized-views
architecture/column-mapping
architecture/platform-layer
architecture/db-package
```

```{toctree}
:maxdepth: 2
:caption: Contributing

contributing/README
contributing/one-issue-walkthrough
contributing/development-setup
contributing/code-conventions
contributing/testing
contributing/review-lenses
contributing/review-pass-brief
contributing/schema-migrations
contributing/adding-a-platform
contributing/adding-a-rest-endpoint
contributing/adding-a-collection-phase
contributing/adding-a-visualization
```

```{toctree}
:maxdepth: 2
:caption: Reference

schema
```

.PHONY: help install doctor tooling-check lint format-check format typecheck security docs-reason-check check verify test mutation integration integration-local integration-tls docker-up try csql docker-down docker-clean docker-fix-db-host clean clean-all release-check agent-eval-check

# Every tool runs through the same interpreter, and each can be overridden from the
# command line or the environment, e.g. `make check PYTHON=.venv/bin/python`.
PYTHON ?= python3
PIP ?= $(PYTHON) -m pip
PYTEST ?= $(PYTHON) -m pytest
RUFF ?= $(PYTHON) -m ruff
MYPY ?= $(PYTHON) -m mypy
BANDIT ?= $(PYTHON) -m bandit
PRE_COMMIT ?= $(PYTHON) -m pre_commit
SRC = pycubrid
TESTS = tests
LINT_PATHS = pycubrid tests scripts demos examples agent-evals

##@ Setup

help: ## Show this help message, grouped by purpose
	@awk 'BEGIN {FS = ":.*?## "} \
		/^##@ / {printf "\n\033[1m%s\033[0m\n", substr($$0, 5)} \
		/^[a-zA-Z_-]+:.*?## / {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

install: ## Install in development mode with the dev dependency group (pip 25.1+)
	$(PIP) install -e . --group dev
	$(PRE_COMMIT) install

# Every tool is checked before the verdict, so one run lists everything missing.
doctor: ## Check the required local tooling; fails if any tool is missing or broken
	@echo "Checking development environment..."
	@status=0; \
	for tool in "$(PYTHON)" "$(PYTEST)" "$(RUFF)" "$(MYPY)" "$(BANDIT)" "$(PRE_COMMIT)"; do \
		$$tool --version || { echo "ERROR: '$$tool --version' failed" >&2; status=1; }; \
	done; \
	if [ $$status -ne 0 ]; then \
		echo "ERROR: required tooling is missing; run 'make install' in the project environment" >&2; \
		exit $$status; \
	fi; \
	echo "All checks passed!"

##@ Quality (static, no tests)

tooling-check: ## Verify declared, hook, installed-tool, and quality-scope consistency
	$(PYTHON) scripts/check_quality_tools.py

lint: tooling-check ## Run the Ruff linter on maintained Python files (never modifies files)
	$(RUFF) check $(LINT_PATHS)

format-check: tooling-check ## Check Ruff formatting of maintained Python files (never modifies files)
	$(RUFF) format --check $(LINT_PATHS)

format: tooling-check ## Auto-fix lint issues and format maintained Python files (the only mutating target)
	$(RUFF) check --fix $(LINT_PATHS)
	$(RUFF) format $(LINT_PATHS)

typecheck: tooling-check ## Run mypy type checking
	$(MYPY) $(SRC)/ tests/typing_self_contract.py --config-file=pyproject.toml

security: ## Run security scans (bandit)
	$(BANDIT) -r $(SRC)/ -c pyproject.toml

docs-reason-check: ## Verify docs exemption examples and real event JSON regressions
	$(PYTHON) -m doctest scripts/check_docs_reason.py
	$(PYTHON) -m unittest discover -s tests -p test_docs_reason.py

check: lint format-check typecheck security docs-reason-check ## Complete static quality gate: lint, format-check, typecheck, security, docs-reason-check

##@ Tests

# Full verification (#1022): the static gate, the offline tests, then the managed live
# lane, which needs Docker and fails when CUBRID never becomes ready or every test skips.
# scripts/run_verify.py runs the phases as sub-makes, not prerequisites, so even `make -j`
# starts each one only after the previous one succeeded, and always writes the aggregate
# summary.json, junit/<lane>.xml and environment.json under VERIFY_RESULTS (#1053). `exec`
# makes it the recipe's only process, so make's SIGTERM reaches it. VERIFY_MAKE is $(MAKE)
# under another name: a recipe line that names $(MAKE) runs even under `make -n`, which must
# write nothing. `make test` stays the offline-only target.
VERIFY_RESULTS = test-results/verify
VERIFY_MAKE = $(MAKE)
verify: ## Full verification: check, offline tests, then the live integration lane (needs Docker); writes test-results/verify/
	@exec $(PYTHON) scripts/run_verify.py --make "$(VERIFY_MAKE)" \
		--results-dir "$(VERIFY_RESULTS)" \
		--test-results "$(TEST_RESULTS_DIR)" \
		--integration-junit "$(or $(INTEGRATION_RESULTS),test-results/integration/junit.xml)"

# Machine-readable results (#1024): junit.xml, coverage.xml, summary.json and
# environment.json under test-results/test/ (gitignored). The summary reports PASS, FAIL
# or INCOMPLETE and never changes the exit status, which stays pytest's own.
TEST_RESULTS_DIR = test-results/test

test: ## Run offline tests with coverage (no DB required); writes test-results/test/
	@rm -rf -- "$(TEST_RESULTS_DIR)" && mkdir -p "$(TEST_RESULTS_DIR)"
	$(PYTEST) $(TESTS)/ -v \
		-m "not integration" \
		--cov=$(SRC) \
		--cov-report=term-missing \
		--cov-report=xml:$(TEST_RESULTS_DIR)/coverage.xml \
		--junitxml=$(TEST_RESULTS_DIR)/junit.xml \
		--cov-fail-under=95; \
	status=$$?; \
	$(PYTHON) scripts/report_results.py environment --lane test --results-dir "$(TEST_RESULTS_DIR)" \
		--command 'make test'; \
	$(PYTHON) scripts/report_results.py summarize --lane test --results-dir "$(TEST_RESULTS_DIR)" \
		--exit-code $$status --coverage "$(TEST_RESULTS_DIR)/coverage.xml"; \
	exit $$status

agent-eval-check: ## Self-test the agent-evaluation grader and runner against their fixtures (#925)
	$(PYTHON) scripts/agent_eval.py self-test
	$(PYTEST) tests/test_agent_eval.py tests/test_agent_eval_run.py -q

mutation: ## Run mutation testing on the driver core (pip install -e . --group dev --group mutation; Python 3.12+)
	@$(PYTHON) -c 'import sys; sys.exit(0 if sys.version_info >= (3, 12) else "make mutation needs Python 3.12+: mutmut 3.8 fails at stats collection on 3.11 (#812)")'
	$(PYTHON) -m mutmut run
	$(PYTHON) -m mutmut results

##@ Integration (Docker)

# Docker integration endpoint. The compose service publishes the broker on
# CUBRID_TEST_PORT (default 33000); `make integration CUBRID_TEST_PORT=33522`
# avoids a port another container already uses (an exported CUBRID_TEST_PORT is
# honored too). scripts/run_integration.py pins host, database, user and password
# to the compose service, so a stray CUBRID_TEST_* export cannot redirect the run,
# and owns the Compose lifecycle, readiness, cleanup and exit status.
CUBRID_TEST_PORT ?= 33000
# JUnit XML of the lane. Empty means test-results/integration/junit.xml (test-results/
# integration-tls/junit.xml for the TLS lane); summary.json, environment.json and, after a
# failure, service.log are written next to it (#1024).
INTEGRATION_RESULTS ?=
# Compose project of the run: empty means a run-unique pycubrid-it-<time>-<pid>. The
# run refuses a project that already has resources and removes (down -v) only its own,
# so it never touches the `make docker-up` project (#1021).
INTEGRATION_PROJECT ?=
RUN_INTEGRATION = $(PYTHON) scripts/run_integration.py --python "$(PYTHON)" --pytest "$(PYTEST)" \
	--port "$(CUBRID_TEST_PORT)" --project "$(INTEGRATION_PROJECT)" --results "$(INTEGRATION_RESULTS)"

# `exec` makes the runner the recipe's only process, so the SIGTERM make passes on to its
# recipe (also from make verify, #1053) reaches it and the run still cleans up.
integration: ## Run integration tests against a Docker CUBRID (fails if it never becomes ready or every test skips)
	exec $(RUN_INTEGRATION) --lane normal

integration-local: ## Run integration tests against an already-running CUBRID (set CUBRID_TEST_URL or CUBRID_TEST_HOST/PORT; no Docker)
	@if [ -z "$$CUBRID_TEST_URL" ] && [ -z "$$CUBRID_TEST_HOST" ]; then \
		echo "ERROR: set CUBRID_TEST_URL (e.g. cubrid://dba@127.0.0.1:33000/testdb) or CUBRID_TEST_HOST/CUBRID_TEST_PORT for a running CUBRID"; \
		exit 1; \
	fi
	$(PYTEST) $(TESTS)/ -m integration -v

integration-tls: ## Run async TLS integration tests (requires SSL=ON broker; see CONTRIBUTING.md)
	exec $(RUN_INTEGRATION) --lane tls

# Manual lifecycle (#1006): docker-up starts the compose service, docker-down removes
# its container and network but keeps the named data volumes, and docker-clean is
# the one target that also deletes them.
docker-up: ## Start CUBRID Docker container (published on 127.0.0.1:CUBRID_TEST_PORT, default 33000)
	CUBRID_TEST_PORT=$(CUBRID_TEST_PORT) docker compose up -d
	@echo "CUBRID container starting..."

# try and csql talk only to this lab. The endpoint is spelled out, so an exported
# CUBRID_TEST_URL or CUBRID_HOST cannot send the sample rows to another server.
LAB_CSQL = CUBRID_TEST_PORT=$(CUBRID_TEST_PORT) docker compose exec -T cubrid csql -u dba testdb
TRY_SQL = SELECT id, name, age FROM example_batch_users ORDER BY id
# Pass SQL on as typed: without $(value) and unexport, Make would expand "$(...)" in the
# statement and could run it as a command on this machine.
export LAB_SQL = $(value SQL)
unexport SQL

try: ## Start CUBRID, wait until it answers, add sample rows if they are missing and query them
	@$(PYTHON) -c 'import pycubrid' || { echo "ERROR: run 'make install' in the project environment first" >&2; exit 1; }
	@$(MAKE) --no-print-directory docker-up
	@CUBRID_TEST_URL= CUBRID_TEST_HOST=127.0.0.1 CUBRID_TEST_PORT=$(CUBRID_TEST_PORT) \
		CUBRID_TEST_DB=testdb CUBRID_TEST_USER=dba CUBRID_TEST_PASSWORD= $(PYTHON) scripts/wait_for_cubrid.py
	@$(LAB_CSQL) -c "$(TRY_SQL)" >/dev/null 2>&1 || \
		CUBRID_HOST=127.0.0.1 CUBRID_PORT=$(CUBRID_TEST_PORT) CUBRID_DATABASE=testdb \
		CUBRID_USER=dba CUBRID_PASSWORD= $(PYTHON) examples/05_batch.py
	@$(LAB_CSQL) -c "$(TRY_SQL)"

csql: ## Open CUBRID's own SQL shell on the make docker-up database, or run one statement with SQL="..."
ifdef SQL
	@$(LAB_CSQL) -c "$$LAB_SQL"
else
	@CUBRID_TEST_PORT=$(CUBRID_TEST_PORT) docker compose exec cubrid csql -u dba testdb
endif

docker-down: ## Stop and remove the CUBRID container and network; keeps the test data volumes
	CUBRID_TEST_PORT=$(CUBRID_TEST_PORT) docker compose down

docker-clean: ## DESTRUCTIVE: like docker-down, and also delete the test data volumes
	CUBRID_TEST_PORT=$(CUBRID_TEST_PORT) docker compose down -v

# A volume created before docker-compose.yml set CUBRID_DB_HOST registers testdb
# for the creating container's ID, which a recreated container cannot resolve
# (-353, #1000). Rewrite only that host field to localhost; the data is kept.
# The file is rewritten in place to keep its owner and mode, after the first
# run saves a copy next to it.
docker-fix-db-host: ## Repair a running container's volume that registers testdb for a stale host (keeps the data)
	docker compose exec -T -u root cubrid sh -c 'set -e; \
		f="$$CUBRID_DATABASES/databases.txt"; t="$$(mktemp)"; \
		[ -e "$$f.before-fix-db-host" ] || cp -p "$$f" "$$f.before-fix-db-host"; \
		awk '"'"'BEGIN { OFS = "\t" } $$1 == "testdb" { $$3 = "localhost" } { print }'"'"' "$$f" > "$$t"; \
		cat "$$t" > "$$f"; rm -f "$$t"; \
		echo "Saved the previous file as $$f.before-fix-db-host"; \
		grep "^testdb[[:space:]]" "$$f"'

##@ Maintenance and release

clean: ## Remove build artifacts and caches
	rm -rf build/ dist/ *.egg-info .pytest_cache/ .coverage .ruff_cache/ __pycache__/ mutants/ test-results/
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name '*.pyc' -delete 2>/dev/null || true

clean-all: clean ## Remove all artifacts including .mypy_cache and .tox
	rm -rf .mypy_cache/ .tox/ htmlcov/

release-check: ## Read-only release consistency gate (run by release-please.yml and publish.yml). Usage: make release-check VERSION=x.y.z
	@if [ -z "$(VERSION)" ]; then echo "Usage: make release-check VERSION=x.y.z"; exit 1; fi
	@ACTUAL=$$($(PYTHON) -c 'import ast, pathlib; tree = ast.parse(pathlib.Path("$(SRC)/__init__.py").read_text()); print(next(n.value.value for n in ast.walk(tree) if isinstance(n, ast.Assign) for t in n.targets if isinstance(t, ast.Name) and t.id == "__version__"))') || exit 1; \
		if [ "$$ACTUAL" != "$(VERSION)" ]; then echo "ERROR: $(SRC).__version__ is $$ACTUAL, expected $(VERSION)"; exit 1; fi; \
		echo "OK: $(SRC).__version__ == $(VERSION)"
	$(PYTHON) scripts/lint_changelog.py
	$(PYTHON) scripts/extract_release_notes.py v$(VERSION)
	rm -f RELEASE_NOTES.md
	rm -rf dist
	$(PYTHON) -m build
	$(PYTHON) -m twine check dist/*

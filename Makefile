# Remote targets need HOST=user@host (see docs/deploy.md).
.PHONY: setup test lint run status replay report bench-live readme bench bench-determinism bench-throughput bench-storage \
	bench-faults bench-crash deploy remote-status remote-logs pull-data

GIT_SHA := $(shell git rev-parse --short HEAD)$(shell git diff --quiet HEAD || echo -dirty)
REMOTE_DIR := feednorm

setup:
	uv sync --locked

lint:
	uv run ruff check .

test: lint
	uv run pytest

run:
	uv run feednorm run

status:
	uv run feednorm status

# Benchmarks read a data root holding raw/ (and the live tables, for determinism).
# BENCH_DATA defaults to the fixed sample: VM raw and live Parquet for 2026-11-16 hour 05.
BENCH_DATA ?= data/sample
REPLAY_OUT ?= data/replay
# The crash bench needs raw data crossing hour boundaries, so some hours close before a kill:
# VM raw for 2026-11-15 hours 18-20 (2.4 h).
CRASH_DATA ?= data/live

replay:
	uv run feednorm replay --raw $(BENCH_DATA) --out $(REPLAY_OUT)

bench: bench-determinism bench-throughput bench-storage bench-faults bench-crash

bench-determinism:
	rm -rf $(REPLAY_OUT)
	uv run feednorm replay --raw $(BENCH_DATA) --out $(REPLAY_OUT)
	uv run python bench/bench_determinism.py $(BENCH_DATA) $(REPLAY_OUT)

bench-throughput:
	uv run python bench/bench_throughput.py $(BENCH_DATA) --minutes 15 --runs 5

bench-storage: bench-determinism
	uv run python bench/bench_storage.py $(BENCH_DATA) $(REPLAY_OUT)

bench-faults:
	uv run python bench/bench_fault_injection.py $(BENCH_DATA) --minutes 30 --k 100 --seed 11

bench-crash:
	uv run python bench/bench_crash.py $(CRASH_DATA) --runs 20

# LIVE_DATA is the data root pulled from the VM (make pull-data).
LIVE_DATA ?= data/final
SINCE ?= 7d
# The planned 7-day window; the service ran past it until the disk filled.
UNTIL ?= 2026-11-23T05:03:35

report:
	uv run feednorm report --data $(LIVE_DATA) --since $(SINCE) --until $(UNTIL)

bench-live:
	uv run python bench/bench_live_run.py $(LIVE_DATA) --until $(UNTIL)

readme:
	uv run python bench/render_readme.py

check-host:
	@test -n "$(HOST)" || (echo "set HOST=user@host" && exit 1)

# Code only: data/, .env and .git never leave this machine, and excluded paths on the VM
# are protected from --delete, so its data/ and .env survive redeploys.
deploy: check-host
	rsync -az --delete --exclude .git --exclude .venv --exclude data --exclude .env \
		--exclude .claude --exclude __pycache__ ./ $(HOST):$(REMOTE_DIR)/
	ssh $(HOST) "cd $(REMOTE_DIR) && mkdir -p data && GIT_SHA=$(GIT_SHA) docker compose up -d --build"

remote-status: check-host
	ssh $(HOST) "cd $(REMOTE_DIR) && docker compose exec -T feednorm feednorm status --data /data"

remote-logs: check-host
	ssh $(HOST) "cd $(REMOTE_DIR) && docker compose logs --tail 50"

pull-data: check-host
	rsync -az --exclude '.*.tmp' $(HOST):$(REMOTE_DIR)/data/ $(LIVE_DATA)/

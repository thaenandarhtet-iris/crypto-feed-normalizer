# Targets for replay, report and bench are added in the phase that builds each command.
# Remote targets need HOST=user@host (see docs/deploy.md).
.PHONY: setup test lint run status deploy remote-status remote-logs pull-data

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
	rsync -az $(HOST):$(REMOTE_DIR)/data/ data/live/

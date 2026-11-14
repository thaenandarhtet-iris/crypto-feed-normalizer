# Targets for replay, report and bench are added in the phase that builds each command.
# Remote targets need DROPLET=user@host (see docs/deploy.md).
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

check-droplet:
	@test -n "$(DROPLET)" || (echo "set DROPLET=user@host" && exit 1)

# Code only: data/, .env and .git never leave this machine, and excluded paths on the droplet
# are protected from --delete, so its data/ and .env survive redeploys.
deploy: check-droplet
	rsync -az --delete --exclude .git --exclude .venv --exclude data --exclude .env \
		--exclude .claude --exclude __pycache__ ./ $(DROPLET):$(REMOTE_DIR)/
	ssh $(DROPLET) "cd $(REMOTE_DIR) && mkdir -p data && GIT_SHA=$(GIT_SHA) docker compose up -d --build"

remote-status: check-droplet
	ssh $(DROPLET) "cd $(REMOTE_DIR) && docker compose exec -T feednorm feednorm status --data /data"

remote-logs: check-droplet
	ssh $(DROPLET) "cd $(REMOTE_DIR) && docker compose logs --tail 50"

pull-data: check-droplet
	rsync -az $(DROPLET):$(REMOTE_DIR)/data/ data/live/

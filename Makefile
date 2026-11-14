# Targets for run, replay, report, bench and status are added in the phase that builds each command.
.PHONY: setup test lint

setup:
	uv sync --locked

lint:
	uv run ruff check .

test: lint
	uv run pytest

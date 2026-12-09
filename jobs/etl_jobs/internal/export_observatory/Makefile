# Local runs read dev or stg tables only, never prod.
PROJECT ?= passculture-data-ehp
DATASET ?= export_observatory_stg
LAST_MONTH ?= 2026-11
OUT_DIR ?= /tmp/export_observatory
CODES ?= FR R84 D69

.PHONY: install test lint run-local

install:
	uv sync

test:
	uv run pytest tests

lint:
	uv run ruff check . && uv run ruff format --check .

# Writes the files to a local folder only (no bucket).
run-local:
	uv run main.py --project $(PROJECT) --dataset $(DATASET) \
		--last-month $(LAST_MONTH) --out-dir $(OUT_DIR) --codes "$(CODES)"

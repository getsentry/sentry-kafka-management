.PHONY: reset install-dev install-prek-hook tests typecheck lint build

reset:
	rm -rf .venv

install-prek-hook:
	uv run --locked prek install --prepare-hooks -f

install-dev:
	devenv sync
	uv sync --locked --group dev
	$(MAKE) install-prek-hook

install-ci:
	which uv || (curl -LsSf https://astral.sh/uv/0.13.7/install.sh | sh)
	uv sync --locked --group dev

tests:
	uv run --locked pytest -vv tests

typecheck:
	uv run --locked ty check
	uv run --locked mypy .

lint:
	uv run --locked ruff check --select I001 --fix
	uv run --locked ruff format
	uv run --locked ruff check

build:
	uv build --wheel

.PHONY: install test demo serve

install:
	pip install -e ".[dev]"

test:
	pytest

demo:
	anomaly-pipeline demo

serve:
	anomaly-pipeline serve --port 8080

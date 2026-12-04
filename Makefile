.PHONY: test compare report clean-pyc

test:
	bash scripts/run_tests.sh

compare:
	python3 scripts/run_comparison.py

report: compare

clean-pyc:
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -rf .pytest_cache

.PHONY: clean-work
clean-work:
	rm -rf .work

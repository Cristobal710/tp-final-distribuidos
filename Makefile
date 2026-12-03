SHELL := /bin/bash

compose:
	python3 src/tools/compose/generate_compose.py
.PHONY: compose

# Host process; reads existing monitor snapshots and management APIs only.
dashboard:
	python3 -m src.tools.live_dashboard $(DASHBOARD_ARGS)
.PHONY: dashboard

test-dashboard-layout:
	node --test tests/live_dashboard_layout.test.cjs
.PHONY: test-dashboard-layout

# Optional: startup already checks/initializes the shared cache volume automatically.
init-cache: compose
	docker compose build image_cache_0
	docker compose run --rm --no-deps image_cache_0 --initialize
.PHONY: init-cache

up: compose
	COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach
.PHONY: up

down:
	docker compose -f docker-compose.yaml --profile chaos stop -t 5 chaos_monkey
	@set -o pipefail; monitors=$$(docker compose -f docker-compose.yaml config --services | awk '/^monitor_[0-9]+$$/') || exit $$?; \
		if [ -n "$$monitors" ]; then docker compose -f docker-compose.yaml stop -t 35 $$monitors; fi
	docker compose -f docker-compose.yaml --profile chaos stop -t 5
	docker compose -f docker-compose.yaml --profile chaos down
.PHONY: down

clean: down
	@if [ -e "$(CURDIR)/.state" ] || [ -L "$(CURDIR)/.state" ] || \
		[ -e "$(CURDIR)/results" ] || [ -L "$(CURDIR)/results" ]; then \
		MSYS_NO_PATHCONV=1 docker run --rm --user 0:0 --volume "$(CURDIR):/repo" --entrypoint rm tp-rabbitmq -rf -- /repo/.state /repo/results; \
	fi
.PHONY: clean

chaos: compose
	docker compose -f docker-compose.yaml --profile chaos up --build --detach chaos_monkey
	docker logs --follow chaos_monkey
.PHONY: chaos

chaos-stop:
	docker compose -f docker-compose.yaml --profile chaos rm --stop --force chaos_monkey
.PHONY: chaos-stop

logs:
	docker compose -f docker-compose.yaml logs --follow
.PHONY: logs

CLIENT ?= client_0
EXPECTED ?= /expected
TOOLS = COMPOSE_IGNORE_ORPHANS=1 docker compose -f docker-compose.yaml --profile tools
CLEAN_RESULTS = MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint rm expected -rf

run: compose
	$(CLEAN_RESULTS) /results/$(CLIENT)
	COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach
	docker logs --follow $(CLIENT)
	test "$$(docker wait $(CLIENT))" = 0
.PHONY: run

run_local:
	python3 src/tools/compose/generate_compose.py --local-zip
	@set -e -o pipefail; \
		clients=$$(docker compose -f docker-compose.yaml config --services | awk '/^client_[0-9]+$$/'); \
		test -n "$$clients"; \
		results=""; for client in $$clients; do results="$$results /results/$$client"; done; \
		$(CLEAN_RESULTS) $$results; \
		COMPOSE_HTTP_TIMEOUT=300 docker compose -f docker-compose.yaml up --build --remove-orphans --detach; \
		log_status=0; docker compose -f docker-compose.yaml logs --follow $$clients || log_status=$$?; \
		codes=$$(docker wait $$clients); \
		test -n "$$codes"; \
		for code in $$codes; do test "$$code" = 0 || exit 1; done; \
		exit $$log_status
.PHONY: run_local

hashes:
	$(TOOLS) build --quiet expected
	MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected hashes.py /results/$(CLIENT) $(EXPECTED)/hashes.txt
.PHONY: hashes

expected-hashes:
	$(TOOLS) build --quiet expected
	MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected hashes.py $(EXPECTED)
.PHONY: expected-hashes

SUBSETS_COMPOSE = docker compose -f docker-compose.yaml -f docker-compose.subsets.yaml
SUBSET_CLIENTS = client_0 client_1

subsets:
	$(TOOLS) build --quiet expected
	@for client in $(SUBSET_CLIENTS); do \
		subset=/datasets/$$client; \
		MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected subset.py $$subset && \
		MSYS_NO_PATHCONV=1 $(TOOLS) run --rm -e LOCAL_DATASET_DIR=$$subset -e OUTPUT_DIR=$$subset/expected expected && \
		MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected images.py $$subset/expected && \
		MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected hashes.py $$subset/expected || exit 1; \
	done
.PHONY: subsets

run-subsets: compose
	$(CLEAN_RESULTS) /results/client_0 /results/client_1
	COMPOSE_HTTP_TIMEOUT=300 $(SUBSETS_COMPOSE) up --build --remove-orphans --detach
	@codes=$$(docker wait client_0 client_1); $(SUBSETS_COMPOSE) logs client_0 client_1; test "$$(echo $$codes)" = "0 0"
.PHONY: run-subsets

hashes-subsets:
	$(TOOLS) build --quiet expected
	@status=0; for client in $(SUBSET_CLIENTS); do \
		echo "== $$client"; \
		MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected hashes.py /results/$$client /datasets/$$client/expected/hashes.txt || status=1; \
	done; exit $$status
.PHONY: hashes-subsets

expected:
	docker compose -f docker-compose.yaml --profile tools build expected
	$(CLEAN_RESULTS) /results/expected/q2_images.csv
	docker compose -f docker-compose.yaml --profile tools run --rm expected
	$(if $(filter-out 0,$(DATASET_ROWS_PER_PATTERN)),MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected images.py /results/expected)
	MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected hashes.py /results/expected
.PHONY: expected

pack-expected:
	mkdir -p expected
	for file in results/expected/q*.csv; do gzip -9 -n -c "$$file" > "expected/$$(basename "$$file").gz"; done
	ls -l expected
.PHONY: pack-expected

compare:
	$(TOOLS) build --quiet expected
	MSYS_NO_PATHCONV=1 $(TOOLS) run --rm --entrypoint python3 expected compare.py $(EXPECTED) /results/$(CLIENT)
.PHONY: compare

test:
	docker compose -f docker-compose.yaml build
	MSYS_NO_PATHCONV=1 docker run --rm -v "$(CURDIR):/repo" -w /repo --entrypoint python3 tp-client -m unittest discover -s tests -t . -v
.PHONY: test

test-full:
	python3 -m tests.full_suite.run
.PHONY: test-full

test-reduced:
	python3 -m tests.full_reduced.run
.PHONY: test-reduced

test-q2-live:
	python3 -m tests.q2_live.run $(Q2_LIVE_ARGS)
.PHONY: test-q2-live

test-publisher:
	python3 -m tests.run_publisher_check
.PHONY: test-publisher

test-text-recovery:
	python3 -m tests.run_text_processor_check $(TEXT_RECOVERY_ARGS)
.PHONY: test-text-recovery

test-q2-recovery:
	python3 -m tests.run_q2_recovery_check
.PHONY: test-q2-recovery

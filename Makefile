.PHONY: build run test-server check lint fmt docs verify test test-distributed test-faults test-soak bench bench-integration bench-matrix db-up db-down migrate sqlx-prepare sqlx-prepare-check image release-check

FAULT_FILTERS := \
	leadership::faults::database_access_loss_recovers_and_preserves_scheduling \
	leadership::faults::paused_owner_takeover_and_config_edit_do_not_duplicate \
	contention::faults::blocked_coordination_uncertain_renewal_preserves_progress_without_duplicates

SOAK_FILTERS := \
	recovery::soak::scheduled_delivery_soak

build:
	SQLX_OFFLINE=true cargo build --locked

run:
	SQLX_OFFLINE=true cargo run --locked --bin cronferry -- serve

test-server:
	SQLX_OFFLINE=true cargo run --locked --example http_test_server

check:
	SQLX_OFFLINE=true cargo check

lint:
	SQLX_OFFLINE=true cargo clippy --locked --all-targets --all-features -- -D warnings

fmt:
	cargo fmt --check

docs:
	RUSTDOCFLAGS="-D warnings" SQLX_OFFLINE=true cargo doc --locked --no-deps --all-features

verify: fmt lint docs
	SQLX_OFFLINE=true cargo test --locked --example http_test_server -- --test-threads=1

test:
	SQLX_OFFLINE=true cargo test --locked --all-targets -- --test-threads=1

test-distributed:
	@set -eu; \
	all="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --list)"; \
	ignored="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --list --ignored)"; \
	all_names="$$(printf '%s\n' "$$all" | sed -n 's/: test$$//p')"; \
	ignored_names="$$(printf '%s\n' "$$ignored" | sed -n 's/: test$$//p')"; \
	all_count="$$(printf '%s\n' "$$all_names" | grep -c . || true)"; \
	ignored_count="$$(printf '%s\n' "$$ignored_names" | grep -c . || true)"; \
	runnable_count=$$((all_count - ignored_count)); \
	test "$$runnable_count" -gt 0 || { echo "no runnable tests selected" >&2; exit 1; }; \
	selected="$$(printf '%s\n' "$$all_names" | while IFS= read -r name; do \
		if [ -n "$$name" ] && ! printf '%s\n' "$$ignored_names" | grep -Fqx "$$name"; then printf '%s\n' "$$name"; fi; \
	done)"; \
	selected_count="$$(printf '%s\n' "$$selected" | grep -c . || true)"; \
	test "$$selected_count" -eq "$$runnable_count" || { echo "runnable count mismatch: $$runnable_count vs $$selected_count" >&2; exit 1; }; \
	printf 'Selected %s runnable tests (%s ignored):\n' "$$runnable_count" "$$ignored_count"; \
	printf '%s\n' "$$selected"; \
	set +e; \
	output="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --test-threads=1)"; \
	status=$$?; \
	set -e; \
	printf '%s\n' "$$output"; \
	test "$$status" -eq 0 || exit "$$status"; \
	executed="$$(printf '%s\n' "$$output" | sed -n 's/^test result: ok\. \([0-9][0-9]*\) passed; [0-9][0-9]* failed; \([0-9][0-9]*\) ignored.*/\1 \2/p' | tail -1)"; \
	set -- $$executed; \
	test "$$#" -eq 2 || { echo "could not determine executed counts" >&2; exit 1; }; \
	test "$$1" -eq "$$runnable_count" && test "$$2" -eq "$$ignored_count" || { echo "selected $$runnable_count runnable and $$ignored_count ignored tests, executed $$1 passed and $$2 ignored" >&2; exit 1; }; \
	printf 'Executed %s runnable tests (%s ignored)\n' "$$1" "$$2"

test-faults:
	@set -eu; \
	filters="$(FAULT_FILTERS)"; \
	test -n "$$filters" || { echo "no filters declared" >&2; exit 1; }; \
	selected=""; \
	for filter in $$filters; do \
		listing="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --list --ignored --exact "$$filter")"; \
		match="$$(printf '%s\n' "$$listing" | sed -n 's/: test$$//p')"; \
		matches="$$(printf '%s\n' "$$match" | grep -c . || true)"; \
		test "$$matches" -eq 1 || { echo "filter must match exactly one ignored test: $$filter (matched $$matches)" >&2; exit 1; }; \
		if [ -z "$$selected" ]; then selected="$$match"; else selected="$$(printf '%s\n%s' "$$selected" "$$match")"; fi; \
	done; \
	count="$$(printf '%s\n' "$$selected" | grep -c . || true)"; \
	test "$$count" -gt 0 || { echo "no tests selected" >&2; exit 1; }; \
	printf 'Selected %s ignored tests:\n%s\n' "$$count" "$$selected"; \
	args="$$(printf '%s\n' "$$selected" | tr '\n' ' ')"; \
	set +e; \
	output="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --ignored --exact --test-threads=1 $$args)"; \
	status=$$?; \
	set -e; \
	printf '%s\n' "$$output"; \
	test "$$status" -eq 0 || exit "$$status"; \
	executed="$$(printf '%s\n' "$$output" | sed -n 's/^test result: ok\. \([0-9][0-9]*\) passed; [0-9][0-9]* failed; [0-9][0-9]* ignored.*/\1/p' | tail -1)"; \
	test -n "$$executed" || { echo "could not determine executed test count" >&2; exit 1; }; \
	test "$$executed" -eq "$$count" || { echo "selected $$count tests but executed $$executed" >&2; exit 1; }; \
	printf 'Executed %s tests (selected %s)\n' "$$executed" "$$count"

test-soak:
	@set -eu; \
	filters="$(SOAK_FILTERS)"; \
	test -n "$$filters" || { echo "no filters declared" >&2; exit 1; }; \
	selected=""; \
	for filter in $$filters; do \
		listing="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --list --ignored --exact "$$filter")"; \
		match="$$(printf '%s\n' "$$listing" | sed -n 's/: test$$//p')"; \
		matches="$$(printf '%s\n' "$$match" | grep -c . || true)"; \
		test "$$matches" -eq 1 || { echo "filter must match exactly one ignored test: $$filter (matched $$matches)" >&2; exit 1; }; \
		if [ -z "$$selected" ]; then selected="$$match"; else selected="$$(printf '%s\n%s' "$$selected" "$$match")"; fi; \
	done; \
	count="$$(printf '%s\n' "$$selected" | grep -c . || true)"; \
	test "$$count" -gt 0 || { echo "no tests selected" >&2; exit 1; }; \
	printf 'Selected %s ignored tests:\n%s\n' "$$count" "$$selected"; \
	args="$$(printf '%s\n' "$$selected" | tr '\n' ' ')"; \
	set +e; \
	output="$$(SQLX_OFFLINE=true cargo test --locked --test scheduler_processes -- --ignored --exact --test-threads=1 $$args)"; \
	status=$$?; \
	set -e; \
	printf '%s\n' "$$output"; \
	test "$$status" -eq 0 || exit "$$status"; \
	executed="$$(printf '%s\n' "$$output" | sed -n 's/^test result: ok\. \([0-9][0-9]*\) passed; [0-9][0-9]* failed; [0-9][0-9]* ignored.*/\1/p' | tail -1)"; \
	test -n "$$executed" || { echo "could not determine executed test count" >&2; exit 1; }; \
	test "$$executed" -eq "$$count" || { echo "selected $$count tests but executed $$executed" >&2; exit 1; }; \
	printf 'Executed %s tests (selected %s)\n' "$$executed" "$$count"

bench:
	SQLX_OFFLINE=true cargo bench --locked --features bench-support --bench scheduler -- --noplot

bench-integration bench-matrix:
	@python3 scripts/measure.py $@

db-up:
	docker compose -p cronferry up -d --wait

db-down:
	docker compose -p cronferry down

migrate:
	SQLX_OFFLINE=true cargo run --locked --bin cronferry -- migrate

sqlx-prepare: migrate
	cargo sqlx prepare -- --all-targets

sqlx-prepare-check:
	SQLX_OFFLINE=true cargo sqlx prepare --check -- --all-targets

image:
	docker build --tag cronferry:local .

release-check: verify test sqlx-prepare-check

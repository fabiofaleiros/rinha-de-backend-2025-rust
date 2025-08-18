run-local:
	cargo clean
	docker compose up postgres redis -d
	cargo run

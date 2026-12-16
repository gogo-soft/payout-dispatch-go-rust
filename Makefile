# Go and Rust share ONE MySQL and ONE Redis (compose uses root/root).
MYSQL_DSN  = root:***@tcp(127.0.0.1:13306)/payout?parseTime=true&timeout=5s
DATABASE_URL = mysql://root:***@127.0.0.1:13306/payout
REDIS_ADDR = 127.0.0.1:16379

export MYSQL_DSN DATABASE_URL REDIS_ADDR

.PHONY: up down psql test go-test rust-test scenario

## Start MySQL(13306) + Redis(16379); schema.sql + seed.sql load on first boot
up:
	docker compose up -d
	@echo "waiting for MySQL..."
	@until docker exec payout-mysql mysqladmin ping -h127.0.0.1 -proot --silent 2>/dev/null; do sleep 1; done
	@echo "MySQL + Redis ready"

down:
	docker compose down -v

## Open a SQL shell (verify both languages see the same database)
psql:
	docker exec -it payout-mysql mysql -proot payout

## Full test suite (unit + integration; run `make up` first for integration)
test: go-test rust-test

go-test:
	cd go && go test ./...

rust-test:
	cd rust && cargo test

## Run a scenario script (1..6 or all): make scenario S=1
scenario:
	cd go && go run ./cmd/dispatcher --scenario $(S)
	cd rust && cargo run --bin dispatcher -- --scenario $(S)

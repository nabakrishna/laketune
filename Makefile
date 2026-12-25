up:
	docker compose up -d postgres seaweedfs polaris-bootstrap polaris prefect worker grafana

down:
	docker compose down

maintenance:
	docker compose --profile maintenance run --rm spark-compactor

latency-bench:
	docker compose --profile latency-bench up -d toxiproxy

logs:
	docker compose logs -f

ps:
	docker compose ps

test:
	pytest tests/unit -v

lint:
	ruff check src tests

clean:
	docker compose down -v

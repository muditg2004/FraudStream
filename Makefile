.PHONY: up migrate lint unit integration down
up:
	docker compose up -d --wait postgres kafka
	docker compose run --rm topics
migrate:
	alembic upgrade head
lint:
	ruff check .
	ruff format --check .
unit:
	pytest -m unit
integration:
	pytest -m integration
down:
	docker compose down

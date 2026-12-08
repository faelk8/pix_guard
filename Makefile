.PHONY: build up down test config storage-check docs-build demo demo-down

build:
	docker compose build

up:
	docker compose up -d --wait

down:
	docker compose down

test:
	docker compose run --rm --no-deps app pytest

config:
	docker compose config --quiet

storage-check:
	docker compose run --rm --no-deps app pixguard check-storage

docs-build:
	docker compose --profile docs run --rm --build docs

# Demonstração ponta a ponta da FASE 5: zera o projeto da demo, roda tudo e sobe o dashboard.
demo:
	./scripts/demo.sh

# Remove containers, rede e volumes somente do projeto da demo.
demo-down:
	./scripts/demo.sh down

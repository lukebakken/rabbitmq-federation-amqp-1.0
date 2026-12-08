.PHONY: up down run compare logs clean

RABBITMQ_IMAGE ?= rabbitmq:4.3-management
LATEST_IMAGE ?= rabbitmq:4-management

export RABBITMQ_IMAGE

up:
	docker compose up --detach --wait rmq-upstream rmq-downstream

down:
	docker compose down --remove-orphans --volumes

run:
	$(CURDIR)/run.sh

compare:
	RABBITMQ_IMAGE=$(RABBITMQ_IMAGE) $(CURDIR)/run.sh
	RABBITMQ_IMAGE=$(LATEST_IMAGE) $(CURDIR)/run.sh
	@ls -1 results/

logs:
	docker compose logs rmq-upstream rmq-downstream

clean: down
	docker compose down --rmi local --volumes

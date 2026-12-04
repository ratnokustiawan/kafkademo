.PHONY: help up down restart ps logs logs-kafka logs-ui topics init producer consumer build tidy clean \
        up-2 down-2 clean-2 ps-2 logs-2 topics-2 init-2 producer-2 consumer-2 \
        up-3 down-3 clean-3 ps-3 logs-3 topics-3 init-3 producer-3 consumer-3 failover failover-broker failover-all

COMPOSE  ?= docker compose
COMPOSE2 ?= docker compose -f docker-compose-2broker.yml
COMPOSE3 ?= docker compose -f docker-compose-2broker-3controller.yml
GO       ?= go

# Brokers of the 2-broker stack, as seen from the host.
KAFKA2_BROKERS ?= localhost:9095,localhost:9096

# Brokers of the 2-broker + 3-controller stack, as seen from the host.
KAFKA3_BROKERS ?= localhost:9097,localhost:9098

help: ## Show this help
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

# --- infrastructure (3 brokers) ---------------------------------------------

up: ## Start the 3 KRaft brokers, the topic initializer and Kafka UI
	$(COMPOSE) up -d
	@echo "Kafka UI  -> http://localhost:$${KAFKA_UI_PORT:-8080}"

down: ## Stop everything (keep the data volumes)
	$(COMPOSE) down

clean: ## Stop everything and DELETE the data volumes
	$(COMPOSE) down -v

restart: down up ## Restart the whole stack

ps: ## Show the state of all containers
	$(COMPOSE) ps

logs: ## Tail the logs of all containers
	$(COMPOSE) logs -f

logs-kafka: ## Tail the broker logs
	$(COMPOSE) logs -f kafka-1 kafka-2 kafka-3

logs-ui: ## Tail the Kafka UI logs
	$(COMPOSE) logs -f kafka-ui

topics: ## List the kafka topics
	$(COMPOSE) exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:29092 --list

init: ## (Re)create the demo topics
	$(COMPOSE) run --rm kafka-init

# --- infrastructure (2 brokers) ---------------------------------------------

up-2: ## Start the 2 KRaft brokers, the topic initializer and Kafka UI
	$(COMPOSE2) up -d
	@echo "Kafka UI  -> http://localhost:$${KAFKA2_UI_PORT:-8081}"

down-2: ## Stop the 2-broker stack (keep the data volumes)
	$(COMPOSE2) down

clean-2: ## Stop the 2-broker stack and DELETE the data volumes
	$(COMPOSE2) down -v

ps-2: ## Show the state of the 2-broker containers
	$(COMPOSE2) ps -a

logs-2: ## Tail the logs of the 2-broker stack
	$(COMPOSE2) logs -f

topics-2: ## List the topics of the 2-broker cluster
	$(COMPOSE2) exec kafka2-1 /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:29092 --list

init-2: ## (Re)create the demo topics on the 2-broker cluster
	$(COMPOSE2) run --rm kafka2-init

# --- infrastructure (2 brokers + 3 controllers) ------------------------------

up-3: ## Start 2 brokers + 3 KRaft controllers (3 containers)
	$(COMPOSE3) up -d
	@echo "Kafka UI  -> http://localhost:$${KAFKA3_UI_PORT:-8082}"

down-3: ## Stop the 2-broker + 3-controller stack (keep the data volumes)
	$(COMPOSE3) down

clean-3: ## Stop the 2-broker + 3-controller stack and DELETE the data volumes
	$(COMPOSE3) down -v

ps-3: ## Show the state of the 2-broker + 3-controller containers
	$(COMPOSE3) ps -a

logs-3: ## Tail the logs of the 2-broker + 3-controller stack
	$(COMPOSE3) logs -f

topics-3: ## List the topics of the 2-broker + 3-controller cluster
	$(COMPOSE3) exec node-1 /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server localhost:29092 --list

init-3: ## (Re)create the demo topics on the 2-broker + 3-controller cluster
	$(COMPOSE3) run --rm kb-init

failover: ## Simulate a controller-only node failure (quorum must survive)
	./scripts/failover-test.sh

failover-broker: ## Simulate a combined node failure (1 broker + 1 controller)
	./scripts/failover-test.sh --combined

failover-all: ## Run both failover scenarios
	./scripts/failover-test.sh --all

# --- go apps ----------------------------------------------------------------

producer: ## Run the producer on the host (ctrl+c to stop)
	$(GO) run ./cmd/producer

consumer: ## Run the consumer on the host (ctrl+c to stop)
	$(GO) run ./cmd/consumer

producer-2: ## Run the producer on the host against the 2-broker cluster
	KAFKA_BROKERS=$(KAFKA2_BROKERS) $(GO) run ./cmd/producer

consumer-2: ## Run the consumer on the host against the 2-broker cluster
	KAFKA_BROKERS=$(KAFKA2_BROKERS) $(GO) run ./cmd/consumer

producer-3: ## Run the producer on the host against the 2b3c cluster
	KAFKA_BROKERS=$(KAFKA3_BROKERS) $(GO) run ./cmd/producer

consumer-3: ## Run the consumer on the host against the 2b3c cluster
	KAFKA_BROKERS=$(KAFKA3_BROKERS) $(GO) run ./cmd/consumer

build: ## Build both binaries into ./bin
	$(GO) build -o bin/producer ./cmd/producer
	$(GO) build -o bin/consumer ./cmd/consumer

tidy: ## Tidy go.mod / go.sum
	$(GO) mod tidy

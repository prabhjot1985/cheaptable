# Local development. `make up` starts the whole stack in Docker and seeds a demo
# tenant; then open http://localhost:8090/cheaptable/ and http://localhost:8090/ops/.

COMPOSE   := docker compose -f deploy/local/docker-compose.yml --profile cluster
WEB       := crates/cheaptable-portal/web
OPS_TOKEN ?= dev-ops-token
PORTAL    ?= http://127.0.0.1:8090
export CT_PORTAL_OPS_TOKEN := $(OPS_TOKEN)

.PHONY: help up down clean restart ps logs seed wait web web-dev portal-dev test fmt

help: ## Show targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up: ## Build and start etcd, LocalStack, control, 6 nodes, valkv-apg and the portals; seed a demo tenant
	$(COMPOSE) up -d --build
	@$(MAKE) --no-print-directory wait seed

wait: ## Wait until the portal answers and a controller leads
	@printf 'waiting for the portal'; for i in $$(seq 1 120); do \
	  curl -fsS -H "authorization: Bearer $(OPS_TOKEN)" $(PORTAL)/api/ops/controllers 2>/dev/null \
	    | grep -q '"leader":true' && { echo ' ready'; exit 0; }; printf .; sleep 1; done; \
	  echo ' timed out'; $(COMPOSE) ps; exit 1

seed: ## Create tenant demo + a TENANT_ADMIN key + table orders (prints the key)
	@PORTAL=$(PORTAL) OPS_TOKEN=$(OPS_TOKEN) deploy/local/seed.sh

down: ## Stop the stack (keeps images)
	$(COMPOSE) down

clean: ## Stop the stack and drop its volumes
	$(COMPOSE) down -v --remove-orphans

restart: down up ## Restart from scratch (etcd state is not persisted)

ps: ## Show containers
	$(COMPOSE) ps

logs: ## Follow logs (S=service to pick one, e.g. make logs S=portal)
	$(COMPOSE) logs -f --tail=100 $(S)

web: ## Build the portal frontend into web/dist
	cd $(WEB) && npm ci --no-audit --no-fund && npm run build

portal-dev: web ## Run the portal natively on :8091 against the running stack (iterate on Rust)
	cargo run -p cheaptable-portal -- --listen 127.0.0.1:8091 \
	  --etcd-endpoints http://127.0.0.1:2379,http://127.0.0.1:22379,http://127.0.0.1:32379 \
	  --control http://127.0.0.1:7300 --edge-url http://127.0.0.1:8080 \
	  --public-endpoint 'http://{tenant}.ct.localhost:8080' \
	  --ops-token $(OPS_TOKEN) --web-dir $(WEB)/dist

web-dev: ## Vite dev server with hot reload on :5173 (API: PORTAL_API, default the stack's :8090)
	cd $(WEB) && npm install --no-audit --no-fund && PORTAL_API=$${PORTAL_API:-http://127.0.0.1:8090} npm run dev

test: ## Portal unit tests, clippy and frontend typecheck
	cargo test -p cheaptable-portal
	cargo clippy -p cheaptable-portal --all-targets -- -D warnings
	cd $(WEB) && npm run typecheck

fmt: ## Format Rust
	cargo fmt --all

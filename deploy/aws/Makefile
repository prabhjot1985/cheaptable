# A CheapTable cell on AWS, run by Valkvork. Two halves, never mixed:
#
#   infra    Terraform/OpenTofu in this directory: VPC, nodes, NLB, IAM, S3,
#            ECR, Valkvork's secrets. No -auto-approve: every apply shows its
#            plan and waits.
#   deploy   scripts/deploy.sh: build and push images, then `valkvork apply`
#            each manifest in workloads/templates/ through a Session Manager
#            port forward to the cell's controller.
#
# Needs: tofu (or TF=terraform), aws CLI + Session Manager plugin, jq,
# docker buildx (images), and the valkvork CLI (deploy).

SHELL := /bin/bash
TF    ?= $(shell command -v tofu >/dev/null && echo tofu || echo terraform)
IMAGE_TAG ?=
TF_ARGS ?=
SINGLE_TFVARS ?= single-node.tfvars
SINGLE_CELL_ID ?= cheaptable-dev-single
SINGLE_VAR_ARGS = $(if $(wildcard $(SINGLE_TFVARS)),-var-file=$(SINGLE_TFVARS) -var single_node=true,-var single_node=true -var az_count=1 -var 'controller={instance_type="t4g.medium"}' -var cell_id=$(SINGLE_CELL_ID)) $(TF_ARGS)
DEPLOY        := TF="$(TF)" IMAGE_TAG="$(IMAGE_TAG)" ./scripts/deploy.sh
DEPLOY_SINGLE := TF_WORKSPACE=single-node SINGLE_NODE=true TF="$(TF)" IMAGE_TAG="$(IMAGE_TAG)" ./scripts/deploy.sh

.PHONY: help init fmt validate plan apply outputs destroy \
        images render deploy-plan deploy status vk ui roll \
        ensure-single-workspace plan-single apply-single outputs-single destroy-single \
        images-single render-single deploy-plan-single deploy-single status-single vk-single ui-single

help:
	@echo ""
	@echo "  Infrastructure ($(TF))"
	@echo "    make init                     Providers and backend"
	@echo "    make plan                     What apply would change"
	@echo "    make apply                    Build or change the cell (asks first)"
	@echo "    make outputs                  The values deploy reads, NLB name, UI forward command"
	@echo "    make destroy                  Tear the cell down (asks first)"
	@echo "    make validate                 fmt check + validate, no AWS calls"
	@echo ""
	@echo "  Images and deployment (valkvork through an SSM port forward)"
	@echo "    make images IMAGE_TAG=dev-\$$(git rev-parse --short HEAD)   Build all binaries, push to ECR"
	@echo "    make render                   Fill the manifests into .render/ and stop"
	@echo "    make deploy-plan IMAGE_TAG=…  valkvork plan for every service"
	@echo "    make deploy IMAGE_TAG=…       Every service in order, waiting for each"
	@echo "    make deploy SVC=etcd          Only these"
	@echo "    make status                   valkvork status and node list"
	@echo "    make vk ARGS='events --limit 20'   Any valkvork command"
	@echo "    make ui                       Web UI at https://localhost:50052/ui"
	@echo "    make roll NODE=storage-1      Drain a node, replace its instance"
	@echo ""
	@echo "  Single-node dev (1 instance on controller-0; workspace: single-node)"
	@echo "    make plan-single | apply-single | outputs-single | destroy-single"
	@echo "    make images-single | render-single | deploy-plan-single | deploy-single IMAGE_TAG=…"
	@echo "    make status-single | ui-single | vk-single ARGS='…'"
	@echo "    Optional overrides: cp single-node.tfvars.example single-node.tfvars"
	@echo ""

# ── Infrastructure ────────────────────────────────────────────────────────────
init:     ; $(TF) init
fmt:      ; $(TF) fmt -recursive
validate: ; $(TF) fmt -check -recursive && $(TF) init -backend=false -input=false >/dev/null && $(TF) validate
plan:     ; $(TF) plan $(TF_ARGS)
apply:    ; $(TF) apply $(TF_ARGS)
outputs:  ; $(TF) output
destroy:  ; $(TF) destroy $(TF_ARGS)

# ── Images and deployment ─────────────────────────────────────────────────────
images:       ; @$(DEPLOY) images
render:       ; @$(DEPLOY) render $(SVC)
deploy-plan:  ; @$(DEPLOY) plan $(SVC)
deploy:       ; @$(DEPLOY) deploy $(SVC)
status:       ; @$(DEPLOY) status
vk:           ; @$(DEPLOY) cli $(ARGS)
ui:           ; @$(DEPLOY) ui
roll:         ; @$(DEPLOY) roll $(NODE)

# ── Single-node dev (workspace: single-node) ──────────────────────────────────
ensure-single-workspace:
	@unset TF_WORKSPACE; \
	ws="$$($(TF) workspace list)" || exit 1; \
	if ! printf '%s\n' "$$ws" | sed 's/^[ *]*//' | grep -qx 'single-node'; then \
	  $(TF) workspace new single-node >/dev/null && $(TF) workspace select default >/dev/null; \
	fi

plan-single:        ensure-single-workspace ; TF_WORKSPACE=single-node $(TF) plan $(SINGLE_VAR_ARGS)
apply-single:       ensure-single-workspace ; TF_WORKSPACE=single-node $(TF) apply $(SINGLE_VAR_ARGS)
outputs-single:                             ; TF_WORKSPACE=single-node $(TF) output
destroy-single:     ensure-single-workspace ; TF_WORKSPACE=single-node $(TF) destroy $(SINGLE_VAR_ARGS)
images-single:                              ; @$(DEPLOY_SINGLE) images
render-single:                              ; @$(DEPLOY_SINGLE) render $(SVC)
deploy-plan-single:                         ; @$(DEPLOY_SINGLE) plan $(SVC)
deploy-single:                              ; @$(DEPLOY_SINGLE) deploy $(SVC)
status-single:                              ; @$(DEPLOY_SINGLE) status
vk-single:                                  ; @$(DEPLOY_SINGLE) cli $(ARGS)
ui-single:                                  ; @$(DEPLOY_SINGLE) ui

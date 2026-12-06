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
DEPLOY := TF="$(TF)" IMAGE_TAG="$(IMAGE_TAG)" ./scripts/deploy.sh

.PHONY: help init fmt validate plan apply outputs destroy \
        images render deploy-plan deploy status vk ui roll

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

# ── Infrastructure ────────────────────────────────────────────────────────────
init:     ; $(TF) init
fmt:      ; $(TF) fmt -recursive
validate: ; $(TF) fmt -check -recursive && $(TF) init -backend=false -input=false >/dev/null && $(TF) validate
plan:     ; $(TF) plan
apply:    ; $(TF) apply
outputs:  ; $(TF) output
destroy:  ; $(TF) destroy

# ── Images and deployment ─────────────────────────────────────────────────────
images:       ; @$(DEPLOY) images
render:       ; @$(DEPLOY) render $(SVC)
deploy-plan:  ; @$(DEPLOY) plan $(SVC)
deploy:       ; @$(DEPLOY) deploy $(SVC)
status:       ; @$(DEPLOY) status
vk:           ; @$(DEPLOY) cli $(ARGS)
ui:           ; @$(DEPLOY) ui
roll:         ; @$(DEPLOY) roll $(NODE)

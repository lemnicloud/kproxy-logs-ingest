# make: cross-compile for the FreeBSD host. make deploy: back up, install the
# binary and this repo's playbook, run the playbook. See README.md, Deployment.
#
# make deploy needs HOST (the SSH destination) and APP (the service directory on
# the host). Pass them on the command line or keep them in an untracked local.mk.
-include local.mk

GOOS   ?= freebsd
GOARCH ?= amd64
BIN    := kproxy-logs-ingest
TMP    := /tmp/kproxy-logs-ingest-deploy

ifneq ($(filter deploy,$(MAKECMDGOALS)),)
ifeq ($(strip $(HOST)),)
$(error HOST is not set: run make deploy HOST=<ssh-destination> APP=<service-dir>, or set both in local.mk)
endif
ifeq ($(strip $(APP)),)
$(error APP is not set: run make deploy HOST=<ssh-destination> APP=<service-dir>, or set both in local.mk)
endif
endif

.PHONY: all deploy

all:
	GOOS=$(GOOS) GOARCH=$(GOARCH) CGO_ENABLED=0 go build -o $(BIN) ./cmd/kproxy-logs-ingest

deploy: all
	ssh $(HOST) 'rm -rf $(TMP) && mkdir -m 0700 $(TMP)'
	scp -q $(BIN) deploy/kproxy-logs-ingest.service/ansible.yaml $(HOST):$(TMP)/
	printf '%s\n' "$$REMOTE" | ssh $(HOST) 'sudo sh -s'

define REMOTE
set -eu
A=$(APP)
K=$$A/data/backup-$$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p -m 0700 "$$K"
bk() { [ ! -e "$$1" ] || cp -p "$$1" "$$K/"; }
bk "$$A/bin/$(BIN)"
bk "$$A/ansible.yaml"
echo "backup: $$K"
install -m 0755 -o root -g wheel $(TMP)/$(BIN) "$$A/bin/$(BIN)"
install -m 0644 -o root -g wheel $(TMP)/ansible.yaml "$$A/ansible.yaml"
rm -rf $(TMP)
cd "$$A"
ansible-playbook ansible.yaml
service kproxy_logs_ingest status
endef
export REMOTE

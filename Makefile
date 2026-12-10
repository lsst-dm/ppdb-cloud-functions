.PHONY: help
help:
	@echo "Make targets for ppdb-cloud-functions"
	@echo "make update - Upgrade and lock dependencies and update Dockerfile uv version"
	@echo "make update-deps - Upgrade and lock dependencies only"

.PHONY: update update-deps
update: update-deps
	./scripts/update-uv-version.sh

update-deps:
	./scripts/update-deps.sh

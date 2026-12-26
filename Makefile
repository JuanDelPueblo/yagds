UV ?= uv
SYSTEMD_USER_DIR ?= $(HOME)/.config/systemd/user
SERVICE_NAME := yagds.service
SERVICE_DST := $(SYSTEMD_USER_DIR)/$(SERVICE_NAME)
VENV_BIN := .venv/bin

.PHONY: install uninstall check

install:
	$(UV) tool install --force .
	install -Dm644 contrib/$(SERVICE_NAME) $(SERVICE_DST)
	@if command -v systemctl >/dev/null 2>&1 && systemctl --user show-environment >/dev/null 2>&1; then \
		systemctl --user daemon-reload; \
		if systemctl --user is-active --quiet $(SERVICE_NAME); then \
			systemctl --user restart $(SERVICE_NAME); \
		fi; \
	fi

uninstall:
	@if command -v systemctl >/dev/null 2>&1 && systemctl --user show-environment >/dev/null 2>&1; then \
		systemctl --user disable --now $(SERVICE_NAME) 2>/dev/null || true; \
	fi
	rm -f $(SERVICE_DST)
	@if command -v systemctl >/dev/null 2>&1 && systemctl --user show-environment >/dev/null 2>&1; then \
		systemctl --user daemon-reload; \
	fi
	$(UV) tool uninstall yagds || true

check:
	$(VENV_BIN)/ruff check yagds tests scripts
	$(VENV_BIN)/python -m pytest -q -n 16

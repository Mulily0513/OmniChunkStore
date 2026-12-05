SHELL := /bin/bash

TESTS_DIR := $(CURDIR)/tests

.PHONY: build juicefs unit integration integration-omnistore integration-juicefs robustness robustness-mutable robustness-immutable performance performance-rados

build:
	@$(MAKE) -C $(TESTS_DIR) build

juicefs:
	@$(CURDIR)/deploy/docker/juicefs/start.sh

unit:
	@$(MAKE) -C $(TESTS_DIR) unit

integration:
	@$(MAKE) -C $(TESTS_DIR) integration

integration-omnistore:
	@$(MAKE) -C $(TESTS_DIR) integration-omnistore

integration-juicefs:
	@$(MAKE) -C $(TESTS_DIR) integration-juicefs

robustness:
	@$(MAKE) -C $(TESTS_DIR) robustness

robustness-mutable:
	@$(MAKE) -C $(TESTS_DIR) robustness-mutable

robustness-immutable:
	@$(MAKE) -C $(TESTS_DIR) robustness-immutable

performance:
	@$(MAKE) -C $(TESTS_DIR) performance

performance-rados:
	@$(MAKE) -C $(TESTS_DIR) performance-rados

MAKEFLAGS += --no-builtin-rules
SHELL     := bash
.SHELLFLAGS := -eu -o pipefail -c
.ONESHELL:
.DELETE_ON_ERROR:
.DEFAULT_GOAL := web

include mk/log.mk
include weiche.io/Makefile
include mk/conformance.mk
include test/k8s/k8s.mk

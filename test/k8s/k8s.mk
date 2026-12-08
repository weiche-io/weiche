FAMILY ?= IPv4
K8S_REPORT_DIR ?= target/k8s-report/$(FAMILY)

.PHONY: k8s
k8s: $(KIND)
ifeq ($(IMAGE),)
	docker build -t localhost/weiche:spec .
endif
	cd test/k8s
	KIND="$(abspath $(KIND))" NODE_IMAGE="$(NODE_IMAGE)" FAMILY="$(FAMILY)" \
	    IMAGE="$(or $(IMAGE),localhost/weiche:spec)" K8S_REPORT_DIR="$(abspath $(K8S_REPORT_DIR))" \
	    go test -v -count=1 -timeout=29m . $(K8S_TEST_FLAGS)

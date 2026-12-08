.PHONY: web web-fmt web-lint
web:
	$(MAKE) -C weiche.io web

web-fmt:
	$(MAKE) -C weiche.io fmt

web-lint:
	$(MAKE) -C weiche.io lint

TYPST          ?= typst
TYPST_CMD      := $(TYPST) c --root . --font-path .fonts --features html
TYPSTYLE       ?= typstyle
TYPSTYLE_FLAGS := --wrap-text -t 2 -l 80

TYP_SRCS   := $(wildcard *.typ) $(shell find src -type f -name '*.typ' | sort)
SITE_TMPLS := page.typ meta.typ diagram.typ build/nav.typ $(TYPST_FONTS)

.PHONY: fmt lint

fmt:
	$(call log,FMT,typstyle)
	$(Q)$(TYPSTYLE) -i $(TYPSTYLE_FLAGS) $(TYP_SRCS)

lint:
	$(call log,LINT,typstyle)
	$(Q)$(TYPSTYLE) --diff $(TYPSTYLE_FLAGS) $(TYP_SRCS)

build/index.html: src/index.typ $(SITE_TMPLS)
	$(call log,TYP,$<)
	$(Q)$(MKDIR_P) $(@D)
	$(Q)$(call run,$(TYPST_CMD) --input src=$< $< $@)
ifeq ($(MINIFY),y)
	$(call log,MINI,$@)
	$(Q)$(call run,$(MINIFY_CMD) -o $@ $@)
endif

build/%/index.html: build/%/index.typ $(SITE_TMPLS)
	$(call log,TYP,$<)
	$(Q)$(call run,$(TYPST_CMD) --input src=src/$*/index.typ $< $@)
ifeq ($(MINIFY),y)
	$(call log,MINI,$@)
	$(Q)$(call run,$(MINIFY_CMD) -o $@ $@)
endif

TYPST          ?= typst
TYPST_CMD      := $(TYPST) c --root $(SITE) --font-path $(SITE)/.fonts --features html
TYPSTYLE       ?= typstyle
TYPSTYLE_FLAGS := --wrap-text -t 2 -l 80

TYP_SRCS   := $(wildcard $(SITE)/*.typ) $(shell find $(SITE_SRC) -type f -name '*.typ' | sort)
SITE_TMPLS := $(addprefix $(SITE)/,page.typ meta.typ diagram.typ) $(SITE_BUILD)/nav.typ $(TYPST_FONTS)

.PHONY: fmt lint

fmt:
	$(call log,FMT,typstyle)
	$(Q)$(TYPSTYLE) -i $(TYPSTYLE_FLAGS) $(TYP_SRCS)

lint:
	$(call log,LINT,typstyle)
	$(Q)$(TYPSTYLE) --diff $(TYPSTYLE_FLAGS) $(TYP_SRCS)

$(SITE_BUILD)/index.html: $(SITE_SRC)/index.typ $(SITE_TMPLS)
	$(call log,TYP,$<)
	$(Q)$(call run,$(TYPST_CMD) --input src=src/index.typ $< $@)
ifeq ($(MINIFY),y)
	$(call log,MINI,$@)
	$(Q)$(call run,$(MINIFY_CMD) -o $@ $@)
endif

$(SITE_BUILD)/%/index.html: $(SITE_BUILD)/%/index.typ $(SITE_TMPLS)
	$(call log,TYP,$<)
	$(Q)$(call run,$(TYPST_CMD) --input src=src/$*/index.typ $< $@)
ifeq ($(MINIFY),y)
	$(call log,MINI,$@)
	$(Q)$(call run,$(MINIFY_CMD) -o $@ $@)
endif

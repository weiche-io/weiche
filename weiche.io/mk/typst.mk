TYPST     ?= typst
TYPST_CMD := $(TYPST) c --root . --font-path .fonts --features html

SITE_TMPLS := page.typ meta.typ diagram.typ build/nav.typ $(TYPST_FONTS)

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

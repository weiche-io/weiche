SITE := weiche.io
SITE_SRC := $(SITE)/src
SITE_BUILD := $(SITE)/build

include $(SITE)/mk/log.mk

MINIFY ?= n

MINIFY_CMD := minify --html-keep-quotes --html-keep-end-tags --html-keep-document-tags

SRC_PAGES    := $(shell find $(SITE_SRC) -type f -name index.typ | sort)
SRC_SECTIONS := $(patsubst $(SITE_SRC)/%/index.typ,%,$(filter-out $(SITE_SRC)/index.typ,$(SRC_PAGES)))
SRC_META     := $(addprefix $(SITE_SRC)/,$(addsuffix /meta.typ,$(SRC_SECTIONS)))
STAGED_PAGES := $(addprefix $(SITE_BUILD)/,$(addsuffix /index.typ,$(SRC_SECTIONS)))
TARGET_PAGES := $(patsubst $(SITE_SRC)/%.typ,$(SITE_BUILD)/%.html,$(SRC_PAGES))

include $(SITE)/mk/assets.mk
include $(SITE)/mk/typst.mk

.SECONDARY: $(STAGED_PAGES)
.PHONY: web full seo

web: $(TARGET_PAGES) $(addprefix $(SITE_BUILD)/,$(ASSET_CSS) $(ASSET_STATIC))

full:
	$(Q)$(MAKE) --no-print-directory lint
	$(MAKE) --no-print-directory fmt
	$(MAKE) --no-print-directory web
	$(MAKE) --no-print-directory seo

seo: $(TARGET_PAGES)
	$(call log,SEO,$(SITE_BUILD))
	$(Q)python3 $(SITE)/mk/seo.py $(SITE_SRC) $(SITE_BUILD) $(TARGET_PAGES)

$(SITE_BUILD)/nav.typ: $(SRC_META) $(SITE_SRC)
	$(call log,NAV,$@)
	$(Q)mkdir -p $(@D)
	$(Q){ \
		printf '#let items = (\n'; \
		for meta in $(SRC_META); do \
			section=$${meta#$(SITE_SRC)/}; \
			section=$${section%/meta.typ}; \
			printf '  {\n'; \
			printf '    import "/src/%s/meta.typ" as m\n' "$$section"; \
			printf '    let fields = dictionary(m)\n'; \
			printf '    if fields.at("nav", default: true) {\n'; \
			printf '      ((order: fields.at("order", default: 100), path: "%s/", label: fields.at("breadcrumb", default: m.title)),)\n' "$$section"; \
			printf '    } else {\n'; \
			printf '      ()\n'; \
			printf '    }\n'; \
			printf '  },\n'; \
		done; \
		printf ').flatten().sorted(key: it => it.order)\n'; \
	} > "$@.tmp" && mv "$@.tmp" "$@" || { rm -f "$@.tmp"; exit 1; }

$(SITE_BUILD)/%/index.typ: $(SITE_SRC)/%/index.typ $(SITE_SRC)/%/meta.typ $(SITE_SRC)/%
	$(call log,COPY,$(@D))
	$(Q)mkdir -p $(@D)
	$(Q)cp -r $(<D)/. $(@D)/
	$(Q)touch $@

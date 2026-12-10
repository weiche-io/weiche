ASSET_CSS    := $(notdir $(wildcard $(SITE)/assets/*.css))
ASSET_STATIC := $(patsubst $(SITE)/assets/%,%,$(shell find $(SITE)/assets -type f ! -name '*.css' | sort))

TYPST_FONTS := $(addprefix $(SITE)/.fonts/,IBMPlexSans.ttf IBMPlexMono-Regular.ttf IBMPlexMono-SemiBold.ttf)

CURL ?= curl

GOOGLE_FONTS_OFL := https://github.com/google/fonts/raw/main/ofl

$(SITE_BUILD)/%.css: $(SITE)/assets/%.css
	$(call log,ASSET,$@)
	$(Q)install -D -m 0644 $< $@
ifeq ($(MINIFY),y)
	$(call log,MINI,$@)
	$(Q)$(call run,$(MINIFY_CMD) -o $@ $@)
endif

$(SITE_BUILD)/%: $(SITE)/assets/%
	$(call log,ASSET,$@)
	$(Q)install -D -m 0644 $< $@

$(SITE)/.fonts/IBMPlexSans.ttf:          TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexsans/IBMPlexSans%5Bwdth%2Cwght%5D.ttf
$(SITE)/.fonts/IBMPlexMono-Regular.ttf:  TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexmono/IBMPlexMono-Regular.ttf
$(SITE)/.fonts/IBMPlexMono-SemiBold.ttf: TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexmono/IBMPlexMono-SemiBold.ttf

$(TYPST_FONTS):
	$(call log,FONT,$@)
	$(Q)mkdir -p $(@D)
	$(Q)rm -f "$@.tmp"
	$(Q)$(CURL) -fsSL "$(TTF_URL)" -o "$@.tmp" && mv "$@.tmp" "$@" || { rm -f "$@.tmp"; exit 1; }

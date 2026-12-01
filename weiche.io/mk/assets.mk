ASSET_CSS    := $(notdir $(wildcard assets/*.css))
ASSET_STATIC := $(patsubst assets/%,%,$(shell find assets -type f ! -name '*.css' | sort))

TYPST_FONTS := \
	.fonts/IBMPlexSans.ttf \
	.fonts/IBMPlexMono-Regular.ttf \
	.fonts/IBMPlexMono-SemiBold.ttf

CURL ?= curl

GOOGLE_FONTS_OFL := https://github.com/google/fonts/raw/main/ofl

build/%.css: assets/%.css
	$(call log,ASSET,$@)
	$(Q)$(INSTALL) $< $@
ifeq ($(MINIFY),y)
	$(call log,MINI,$@)
	$(Q)$(call run,$(MINIFY_CMD) -o $@ $@)
endif

build/%: assets/%
	$(call log,ASSET,$@)
	$(Q)$(INSTALL) $< $@

.fonts/IBMPlexSans.ttf:          TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexsans/IBMPlexSans%5Bwdth%2Cwght%5D.ttf
.fonts/IBMPlexMono-Regular.ttf:  TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexmono/IBMPlexMono-Regular.ttf
.fonts/IBMPlexMono-SemiBold.ttf: TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexmono/IBMPlexMono-SemiBold.ttf

$(TYPST_FONTS):
	$(call log,FONT,$@)
	$(Q)$(MKDIR_P) $(@D)
	$(Q)rm -f "$@.tmp"
	$(Q)$(CURL) -fsSL "$(TTF_URL)" -o "$@.tmp" && mv "$@.tmp" "$@" || { rm -f "$@.tmp"; exit 1; }

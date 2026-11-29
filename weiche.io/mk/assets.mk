ASSET_CSS    := $(notdir $(wildcard assets/*.css))
ASSET_STATIC := $(patsubst assets/%,%,$(shell find assets -type f ! -name '*.css' | sort))

ASSET_FONT_FILES := \
	fonts/plex-sans.woff2 \
	fonts/chakra-petch.woff2
ASSET_FONT_LICENSES := \
	fonts/OFL-plex-sans.txt \
	fonts/OFL-chakra-petch.txt
ASSET_FONTS := $(ASSET_FONT_FILES) $(ASSET_FONT_LICENSES)

TYPST_FONTS := \
	.fonts/IBMPlexSans.ttf \
	.fonts/IBMPlexMono-Regular.ttf \
	.fonts/IBMPlexMono-SemiBold.ttf

CURL ?= curl

PLEX_SANS_TARBALL    := https://registry.npmjs.org/@fontsource-variable/ibm-plex-sans/-/ibm-plex-sans-5.3.0.tgz
CHAKRA_PETCH_TARBALL := https://registry.npmjs.org/@fontsource/chakra-petch/-/chakra-petch-5.3.0.tgz
GOOGLE_FONTS_OFL     := https://github.com/google/fonts/raw/main/ofl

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

build/fonts/plex-sans.woff2:      FONT_TARBALL := $(PLEX_SANS_TARBALL)
build/fonts/plex-sans.woff2:      FONT_MEMBER  := package/files/ibm-plex-sans-latin-wght-normal.woff2
build/fonts/OFL-plex-sans.txt:    FONT_TARBALL := $(PLEX_SANS_TARBALL)
build/fonts/OFL-plex-sans.txt:    FONT_MEMBER  := package/LICENSE
build/fonts/chakra-petch.woff2:   FONT_TARBALL := $(CHAKRA_PETCH_TARBALL)
build/fonts/chakra-petch.woff2:   FONT_MEMBER  := package/files/chakra-petch-latin-700-normal.woff2
build/fonts/OFL-chakra-petch.txt: FONT_TARBALL := $(CHAKRA_PETCH_TARBALL)
build/fonts/OFL-chakra-petch.txt: FONT_MEMBER  := package/LICENSE

$(addprefix build/,$(ASSET_FONTS)):
	$(call log,FONT,$@)
	$(Q)$(MKDIR_P) $(@D)
	$(Q)rm -f "$@.tmp"
	$(Q)$(CURL) -fsSL "$(FONT_TARBALL)" | tar -xzO "$(FONT_MEMBER)" > "$@.tmp" && mv "$@.tmp" "$@" || { rm -f "$@.tmp"; exit 1; }

.fonts/IBMPlexSans.ttf:          TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexsans/IBMPlexSans%5Bwdth%2Cwght%5D.ttf
.fonts/IBMPlexMono-Regular.ttf:  TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexmono/IBMPlexMono-Regular.ttf
.fonts/IBMPlexMono-SemiBold.ttf: TTF_URL := $(GOOGLE_FONTS_OFL)/ibmplexmono/IBMPlexMono-SemiBold.ttf

$(TYPST_FONTS):
	$(call log,FONT,$@)
	$(Q)$(MKDIR_P) $(@D)
	$(Q)rm -f "$@.tmp"
	$(Q)$(CURL) -fsSL "$(TTF_URL)" -o "$@.tmp" && mv "$@.tmp" "$@" || { rm -f "$@.tmp"; exit 1; }

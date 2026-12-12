#import "@preview/catppuccin:1.1.0": flavors, set-code-theme
#import "meta.typ": head, site
#import "/build/nav.typ": items as nav-items

#let source-path = sys.inputs.at("src", default: none)
#let derived-path = if (
  source-path != none
    and source-path.starts-with("src/")
    and source-path.ends-with("index.typ")
) {
  // Strip the leading "src/" (4 chars) and trailing "index.typ" (9 chars).
  source-path.slice(4, source-path.len() - 9)
} else {
  ""
}

#let root-for(path) = if path == "" { "./" } else {
  "../" * path.matches("/").len()
}

#let banner(root, path) = html.header(class: "site-bar", {
  html.a(href: root, aria-label: site.name + " home", {
    html.img(src: root + "weiche.svg", width: 34, height: 34, alt: "")
    site.name
  })
  html.nav(aria-label: "Main navigation", {
    for item in nav-items {
      let current = if path == item.path { (aria-current: "page") } else {
        (:)
      }
      html.a(href: root + item.path, ..current, item.label)
    }
    html.a(class: "github", href: site.repository)[GitHub]
  })
})

#let footer(root, path) = html.footer(class: "site-bar", {
  html.a(href: root, site.name)
  html.nav(aria-label: "Project links", {
    let source = if source-path == none {
      site.repository
    } else {
      site.repository + "/blob/" + site.source-ref + "/weiche.io/" + source-path
    }
    let security-current = if path == "security/" {
      (aria-current: "page")
    } else {
      (:)
    }
    html.a(href: source)[Source]
    html.a(href: site.repository + "/issues")[Issues]
    html.a(href: root + "security/", ..security-current)[Security]
  })
})

#let breadcrumbs(root, current) = html.nav(
  class: "breadcrumb",
  aria-label: "Breadcrumb",
  {
    html.a(href: root, site.name)
    html.span(aria-hidden: true, "/")
    html.span(current)
  },
)

#let contents() = context {
  let sections = query(heading.where(level: 1))
  if sections.len() > 0 {
    html.aside({
      html.p(id: "contents", html.strong[On this page])
      html.nav(aria-labelledby: "contents", {
        for section in sections { link(section.location(), section.body) }
      })
    })
  }
}

#let canvas(it) = context {
  set align(center)
  if target() == "html" { html.frame(it) } else { it }
}

#let html-image(it) = {
  let alt = it.fields().at("alt", default: none)
  html.img(
    src: it.source,
    alt: if alt == none { "" } else { alt },
    loading: "lazy",
    decoding: "async",
  )
}

#let page(
  title: site.name,
  description: site.description,
  path: derived-path,
  body,
) = {
  let root = root-for(path)
  show image: html-image
  show: set-code-theme.with(flavors.mocha)
  html.html(lang: "en", {
    html.head(head(
      title: title,
      description: description,
      path: path,
      root: root,
    ))
    html.body({
      html.a(class: "skip", href: "#main")[Skip to content]
      banner(root, path)
      html.main(
        id: "main",
        class: if path == "" { "home" } else { "docs" },
        body,
      )
      footer(root, path)
    })
  })
}

#let article(meta, body) = {
  let path = if derived-path != "" {
    derived-path
  } else {
    dictionary(meta).at("path", default: "")
  }
  page(
    title: meta.title + " — " + site.name,
    description: meta.description,
    path: path,
    {
      html.header({
        breadcrumbs(root-for(path), meta.breadcrumb)
        html.h1(meta.heading)
        html.p(meta.intro)
      })
      contents()
      html.article({
        show heading: it => html.elem("h" + str(it.level + 1), {
          link(it.location(), it.body)
        })
        body
      })
    },
  )
}

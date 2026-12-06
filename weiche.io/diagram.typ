#import "/page.typ": canvas
#import "@preview/cetz:0.5.2"

// Paper palette adapted from the OINK Hugo theme (https://github.com/pgsty/oink,
// commit ef3f119, assets/scss/td/_presets.scss). Copyright 2026 PGSTY
// contributors, derived from Docsy, Copyright 2018 Google LLC and Docsy
// contributors. Licensed under the Apache License, Version 2.0.
#let palette = (
  panel: rgb("#ffffff"),
  inset: rgb("#efede8"),
  ink: rgb("#21201c"),
  muted: rgb("#56534c"),
  line: rgb("#d9d7d1"),
  accent: rgb("#2b5f8c"),
  accent-soft: rgb("#e9f1f7"),
  copper: rgb("#9c5530"),
  copper-soft: rgb("#f6ede7"),
)

#let r-group = 0.22
#let r-card = 0.14
#let r-pill = 0.48
#let w-thin = 0.9pt
#let w-main = 1.2pt

// Strict 3-tier type scale for every diagram element.
#let t-head = 8pt
#let t-body = 7pt
#let t-sub = 6.2pt

#let diagram(caption: none, body) = html.figure({
  canvas(body)
  if caption != none {
    html.figcaption(caption)
  }
})

#let scene(width: 18, height: 8, body) = {
  set text(
    font: ("IBM Plex Sans", "Noto Sans", "Liberation Sans"),
    size: t-body,
    fill: palette.ink,
  )
  set par(leading: 0.45em)
  show raw: set text(
    font: ("IBM Plex Mono", "DejaVu Sans Mono"),
    size: 1em,
  )
  cetz.canvas(length: 1cm, {
    import cetz.draw: rect
    // transparent bounding box; background color comes from the page canvas.
    rect((0, 0), (width, height), fill: none, stroke: none)
    body
  })
}

#let group-box(p1, p2, title, sub: none, dashed: false, tone: "inset") = {
  import cetz.draw: content, rect
  let fill = if tone == "accent" { palette.accent-soft } else { palette.inset }
  let stroke-color = if tone == "accent" { palette.accent } else {
    palette.line
  }
  let stroke = if dashed {
    (paint: stroke-color, thickness: w-thin, dash: "dashed")
  } else {
    stroke-color + if tone == "accent" { w-main } else { w-thin }
  }
  rect(p1, p2, fill: fill, stroke: stroke, radius: r-group)
  content(
    (p1.at(0) + 0.28, p2.at(1) - 0.24),
    anchor: "north-west",
    text(size: t-head, weight: "semibold", fill: palette.ink, title),
  )
  if sub != none {
    content(
      (p2.at(0) - 0.28, p2.at(1) - 0.26),
      anchor: "north-east",
      text(size: t-sub, fill: palette.muted, sub),
    )
  }
}

#let node-card(p1, p2, title, sub: none, role: "panel", align-left: false) = {
  import cetz.draw: content, rect
  let (fill, stroke, title-color) = if role == "accent" {
    (palette.accent-soft, palette.accent + w-main, palette.ink)
  } else if role == "copper" {
    (palette.copper-soft, palette.copper + w-thin, palette.copper)
  } else {
    (palette.panel, palette.line + w-thin, palette.ink)
  }
  rect(p1, p2, fill: fill, stroke: stroke, radius: r-card)
  let cx = (p1.at(0) + p2.at(0)) / 2
  let cy = (p1.at(1) + p2.at(1)) / 2
  if align-left {
    let x = p1.at(0) + 0.22
    let y = p2.at(1) - 0.22
    content((x, y), anchor: "north-west", text(
      size: t-body,
      weight: "semibold",
      fill: title-color,
      title,
    ))
    if sub != none {
      content((x, y - 0.36), anchor: "north-west", text(
        size: t-sub,
        fill: palette.muted,
        sub,
      ))
    }
  } else if sub != none {
    content((cx, cy + 0.2), text(
      size: t-body,
      weight: "semibold",
      fill: title-color,
      title,
    ))
    content((cx, cy - 0.22), text(size: t-sub, fill: palette.muted, sub))
  } else {
    content((cx, cy), text(
      size: t-body,
      weight: "semibold",
      fill: title-color,
      title,
    ))
  }
}

#let pill-node(p1, p2, label) = {
  import cetz.draw: content, rect
  rect(
    p1,
    p2,
    fill: palette.panel,
    stroke: palette.line + w-thin,
    radius: r-pill,
  )
  let cx = (p1.at(0) + p2.at(0)) / 2
  let cy = (p1.at(1) + p2.at(1)) / 2
  content((cx, cy), text(
    size: t-body,
    weight: "semibold",
    fill: palette.ink,
    label,
  ))
}

#let pod-stack(p1, p2, title, sub: none) = {
  import cetz.draw: content, rect
  let d = 0.14
  rect(
    (p1.at(0) + d, p1.at(1) + d),
    (p2.at(0) + d, p2.at(1) + d),
    fill: palette.inset,
    stroke: palette.line + w-thin,
    radius: r-card,
  )
  node-card(p1, p2, title, sub: sub, role: "panel")
}

// Kubernetes-style dashed namespace container with a top-left tab label.
#let namespace-box(p1, p2, name) = {
  import cetz.draw: content, rect
  rect(
    p1,
    p2,
    fill: palette.inset,
    stroke: (paint: palette.muted, thickness: w-thin, dash: "dashed"),
    radius: r-group,
  )
  let tx = p1.at(0) + 0.24
  let ty = p2.at(1) - 0.14
  rect(
    (tx, ty - 0.36),
    (tx + 2.85, ty + 0.04),
    fill: palette.panel,
    stroke: palette.line + w-thin,
    radius: 0.1,
  )
  content(
    (tx + 0.16, ty - 0.16),
    anchor: "west",
    text(size: t-sub, weight: "semibold", fill: palette.muted)[`ns:` #text(
        fill: palette.ink,
        name,
      )],
  )
}

// Small geometric hexagon icon for a Kubernetes Pod (stays within the 10-color palette).
#let pod-hex(
  cx,
  cy,
  r: 0.16,
  fill: palette.accent-soft,
  stroke-c: palette.accent,
) = {
  import cetz.draw: line
  let pts = range(6).map(i => {
    let a = (i * 60 + 30) * 1deg
    (cx + r * calc.cos(a), cy + r * calc.sin(a))
  })
  line(..pts, close: true, fill: fill, stroke: stroke-c + 0.85pt)
}

// Kubernetes-style Pod chip row (e.g. two hexagonal Pod badges inside a workload box).
#let pod-group(p1, p2, title, count: 2) = {
  import cetz.draw: content, rect
  rect(
    p1,
    p2,
    fill: palette.panel,
    stroke: palette.line + w-thin,
    radius: r-card,
  )
  let cx = (p1.at(0) + p2.at(0)) / 2
  let top = p2.at(1)
  let bot = p1.at(1)
  content((cx, top - 0.24), text(
    size: t-body,
    weight: "semibold",
    fill: palette.ink,
    title,
  ))
  let py = bot + 0.28
  let spacing = 0.72
  let start = cx - (count - 1) * spacing / 2
  for i in range(count) {
    let px = start + i * spacing
    pod-hex(px - 0.16, py, r: 0.13)
    content((px + 0.12, py), text(size: t-sub, fill: palette.muted)[`pod`])
  }
}

// Kubernetes-style dashed Route container (mirrors gateway-api http-routing.png)
// wrapping concrete match-rule cards inside a declarative Route boundary.
#let route-group(p1, p2, kind) = {
  import cetz.draw: content, rect
  rect(
    p1,
    p2,
    fill: palette.copper-soft,
    stroke: (paint: palette.copper, thickness: w-thin, dash: "dashed"),
    radius: r-card,
  )
  content(
    ((p1.at(0) + p2.at(0)) / 2, p2.at(1) - 0.2),
    text(size: t-sub, weight: "semibold", fill: palette.copper, kind),
  )
}

// Kubernetes-style dashed Service boundary wrapping direct backend Pod chips
// (shows Service as logical EndpointSlice discovery, with traffic going direct to Pods).
#let svc-pods(p1, p2, svc-label, pod-label, count: 2) = {
  import cetz.draw: content, rect
  rect(
    p1,
    p2,
    fill: palette.panel,
    stroke: (paint: palette.muted, thickness: w-thin, dash: "dashed"),
    radius: r-card,
  )
  let x1 = p1.at(0)
  let x2 = p2.at(0)
  let y1 = p1.at(1)
  let y2 = p2.at(1)
  content((x1 + 0.2, y2 - 0.19), anchor: "west", text(
    size: t-sub,
    weight: "semibold",
    fill: palette.ink,
  )[`svc/`#svc-label])
  content((x2 - 0.2, y2 - 0.19), anchor: "east", text(
    size: t-sub,
    fill: palette.muted,
    pod-label,
  ))

  let chip-y = y1 + 0.3
  let chip-w = 1.48
  let gap = 0.22
  let total = count * chip-w + (count - 1) * gap
  let start = (x1 + x2) / 2 - total / 2
  for i in range(count) {
    let cx = start + i * (chip-w + gap) + chip-w / 2
    rect(
      (cx - chip-w / 2, chip-y - 0.22),
      (cx + chip-w / 2, chip-y + 0.22),
      fill: palette.accent-soft,
      stroke: palette.accent + 0.8pt,
      radius: 0.1,
    )
    pod-hex(
      cx - 0.42,
      chip-y,
      r: 0.11,
      fill: palette.panel,
      stroke-c: palette.accent,
    )
    content((cx + 0.14, chip-y), text(
      size: t-sub,
      weight: "semibold",
      fill: palette.ink,
    )[`pod`])
  }
}

// Kubernetes-style Deployment card showing its replica Pod hexagons inside.
#let deploy-card(p1, p2, name, image-label: [`weiche proxy`]) = {
  import cetz.draw: content, rect
  rect(
    p1,
    p2,
    fill: palette.panel,
    stroke: palette.accent + w-main,
    radius: r-card,
  )
  let cx = (p1.at(0) + p2.at(0)) / 2
  let top = p2.at(1)
  let bot = p1.at(1)
  content((cx, top - 0.3), text(
    size: t-body,
    weight: "semibold",
    fill: palette.accent,
  )[`Deployment`])
  content((cx, top - 0.65), text(size: t-sub, fill: palette.ink, raw(name)))
  content((cx, top - 0.98), text(size: t-sub, fill: palette.muted, image-label))
  let py = bot + 0.42
  for dx in (-0.44, 0.44) {
    rect(
      (cx + dx - 0.39, py - 0.24),
      (cx + dx + 0.39, py + 0.24),
      fill: palette.accent-soft,
      stroke: palette.accent + 0.75pt,
      radius: 0.09,
    )
    pod-hex(
      cx + dx - 0.2,
      py,
      r: 0.11,
      fill: palette.panel,
      stroke-c: palette.accent,
    )
    content((cx + dx + 0.12, py), text(size: t-sub, fill: palette.ink)[`pod`])
  }
}

#let flow-arrow(..pts, kind: "data", label: none, label-pos: none) = {
  import cetz.draw: content, line
  let (color, stroke) = if kind == "control" {
    (palette.copper, (paint: palette.copper, thickness: w-main, dash: "dashed"))
  } else if kind == "ref" {
    (palette.muted, palette.muted + w-thin)
  } else {
    (palette.accent, palette.accent + w-main)
  }
  line(..pts, stroke: stroke, mark: (end: ">", fill: color, scale: 0.55))
  if label != none and label-pos != none {
    content(label-pos, text(
      size: t-sub,
      weight: "semibold",
      fill: color,
      label,
    ))
  }
}

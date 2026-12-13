#import "/page.typ": article
#import "/meta.typ": site
#import "meta.typ"

#show: article.with(meta)

= Gateway namespaces and reader permissions <permissions>

Choose platform-controlled namespaces for `gatewayNamespaces`. This list limits
where the controller can create proxy workloads. The chart gives the controller
and provisioned proxy ServiceAccounts cluster-wide `list` and `watch` access to
Gateway API inputs, namespaces, Services, EndpointSlices, ConfigMaps and
Secrets.

The watch for Secrets filters on `type=kubernetes.io/tls`. That filter is part
of the application. The Kubernetes reader role allows listing Secrets of any
type. Restrict who can create pods, use proxy ServiceAccounts, or modify proxy
workloads in these namespaces. Treat access to these accounts as access to
cluster-wide Secret data.

Each Gateway's Role also lets its proxy patch the same-name readiness ConfigMap
and read the installation's provisioner RoleBinding. The proxy checks that
binding at startup and every 15 seconds. A missing binding, a mismatched role or
a forbidden read causes it to stop serving.

= Route and client trust <trust>

Use `allowedRoutes` on each listener to select the namespaces that can attach
routes. A cross-namespace backend or certificate reference requires a
`ReferenceGrant` in the target namespace. These rules govern which resources
Weiche uses when compiling a Gateway. The #link(
  "../routing/#attachment",
)[routing examples] show both decisions.

Enable #link("../routing/#proxy-protocol")[PROXY protocol] only when all TCP
paths to the Gateway are restricted to trusted peers. A sender that can connect
directly can supply a client address in a PROXY header. This includes
connections to pod IPs and internal Services.

= Reporting a vulnerability <reporting>

Please do not report security vulnerabilities in plaintext public issues or pull
requests. Instead, use either of the following channels:

- *Email*: Send your report to #link(
    "mailto:security@weiche.io",
  )[`security@weiche.io`], optionally encrypted with the PGP key below.
- *Encrypted GitHub issue*: Encrypt your report with the PGP key below and paste
  the armored ciphertext into a #link(site.repository + "/issues/new")[new
    GitHub issue] with a neutral title such as `Encrypted security report`.

Include the affected version or commit and steps to reproduce the issue.

= PGP public key <pgp-key>

Fingerprint: `18F9 F2E6 512E EDFB D729 487C 794C CF07 3C02 1D23`

Import the key below with `gpg --import`, then encrypt your report:

```sh
gpg --encrypt --armor -r 18F9F2E6512EEDFBD729487C794CCF073C021D23 report.txt
```

```
-----BEGIN PGP PUBLIC KEY BLOCK-----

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
=3ZYs
-----END PGP PUBLIC KEY BLOCK-----
```

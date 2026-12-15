# Dependency notices for a binary distribution

For historical release scope see the [2026-11-13 brief](project-brief.md#previous-operator-scope--2026-11-13).
A successful notice scan does not establish filesystem compatibility or close
unresolved functional gaps. The current notice policy targets
`x86_64-unknown-linux-gnu`; review and regenerate for another target.

Use public `cargo-about` 0.9.3 and the checked-in `about.toml` / `about.hbs`.
Generation uses the locked dependency graph, a conservative all-feature superset,
and upstream license files. Preserve complete package sources with Cargo's
existing vendor command so native assembly/C and individual-file notices are not
reduced to a crate's manifest license expression.

```bash
out=benchmark-results/private/notice-bundle
mkdir -p -m 700 benchmark-results/private
test ! -e "$out"
mkdir -m 700 "$out"
timeout 180s cargo about generate --locked --all-features --fail \
  --config about.toml --output-file "$out/licenses.html" about.hbs
timeout 300s cargo vendor --locked --versioned-dirs "$out/dependency-sources" >/dev/null
cp LICENSE NOTICE Cargo.lock "$out/"
```

Keep the executable, its exact source/build manifest and SHA256, `LICENSE`,
`NOTICE`, `Cargo.lock`, `licenses.html` and `dependency-sources` together in the
distribution. Keep raw scanner JSON private: it includes local source paths.
The HTML template exports only package names, versions and license text.
Do not overwrite an existing evidence directory or treat a source audit as
verification of a different executable or lockfile.

The earlier 338-package verification applied only to its original graph. On the
previous x86_64 Linux lockfile the all-feature check retained 369 dependency
packages. Ten selected native/embedded notices matched the registry sources
byte-for-byte; the HTML included `stats_alloc 0.1.10` and no checkout paths.
This verifies the packaging inputs, not a released binary or another target.

## Native and embedded notice review

| Locked component | Notices retained in its source package |
| --- | --- |
| `aws-lc-rs 1.18.2`, `aws-lc-sys 0.46.0` | Root and bundled `aws-lc/LICENSE`, covering AWS-LC/BoringSSL/OpenSSL and embedded arithmetic/entropy code; retain third-party files and file-level notices. Use the applicable permissive alternatives identified there. |
| `ring 0.16.20` | Full `LICENSE`, including ISC, OpenSSL/SSLeay acknowledgments and the compiled fiat-crypto MIT notice. |
| `ring 0.17.14` | `LICENSE`, `LICENSE-other-bits`, `LICENSE-BoringSSL`, once_cell MIT/Apache texts and file-level notices. |
| `webpki 0.22.4` | ISC `LICENSE`, Chromium BSD-3-Clause and bettertls Apache-2.0 notices. Checksum-specific clarification retains all three; no scanner-inferred Pixar license is accepted. |

The retained dependency sources include build/test material as well as linked
code; this is an attribution superset, not a claim that every package/file is
linked into the executable. AWS-LC itself distinguishes compiled third-party
code from test/build-only material. Repeat the review when the lockfile, target,
native build features or packaged contents change. Do not remove or relabel
upstream source notices to make a license scanner pass.

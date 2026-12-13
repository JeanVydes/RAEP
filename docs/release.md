# Rust release procedure

The **0.2.0** candidate is a Rust package set, not a wire-version change
or an assertion that any name has been reserved. The
[RFC](https://github.com/JeanVydes/RAEP/blob/main/rfc.md) defines negotiation
of protocol **2.0**. The crates use compatible 0.2 requirements for siblings.
Paths select the checkout during development; Cargo removes those paths from
the registry manifests.

## Rehearse without publishing

Use a clean Git checkout of the reviewed commit with symlinks enabled,
the stable packaging toolchain (Cargo 1.99.1 was used for the rehearsal)
and the [verification prerequisites](https://github.com/JeanVydes/RAEP/blob/main/CONTRIBUTING.md).
The package MSRV is a separate gate. From the repository root:

```sh
git status --porcelain
git rev-parse HEAD
./scripts/verify.sh
cargo package --workspace --exclude raep-benches --exclude raep-example --locked
python3 -B scripts/check_packages.py
```

Stop on a dirty tree or any failure. Use the same Cargo target directory
for the last two commands. With a populated cache, add `--offline` to
`cargo package`. The workspace selection allows Cargo to verify sibling
archives together before they exist on the public index. Do not use
`--no-verify` or `--allow-dirty` for a release receipt.

The archive check reads Cargo's normalized manifests, verifies sibling
requirements including development dependencies, checks the source revision,
readmes, both license texts, target paths and the canonical schema/vector
fixtures, and prints the SHA-256 of each archive and a dependency order.
Inspect the archived files as well. Check that only public material ships.
Record the commit, toolchains, commands, hashes, CI results and independent
review in the release record. A successful package build is **not** a
registry upload, an ownership check or a substitute for peer conformance.

The workspace example and benchmarks are private to the source distribution
(`publish = false`). The `raep-types` reference generator updates files in
the repository's parent layout and is intentionally excluded from its crate:
Cargo can report this exclusion as an ignored example during packaging.
It still runs in the verifier. The conformance crate ships its public
host example and local copies of the checked schema and vectors; Cargo
flattens their links and the license links into regular files. This was
verified on Linux. A source checkout with Git symlinks disabled can run
the tests using the originals at the repository root, but must not be
used for packaging: the archive check rejects link placeholders rather
than shipping them as licenses or test data.

## Publication gate

1. Verify registry names, owners, release authority and the absence of the
   intended version on crates.io immediately before publishing. A name
   lookup returning “not found” does not grant ownership. Resolve any
   conflict with the maintainer before changing dependencies or names.
2. Confirm the exact commit and release notes with the maintainer. An
   approved PR is not permission to publish. Do not put credentials in
   the repository, command arguments or logs.
3. Only after separate authorization, use the checked order. For this
   release the order including dev dependencies is:

   `raep-types` → `raep-client` → `raep-core` → `raep-transport` →
   `raep-ports` → `raep-memory` → `raep-server` → `raep-http` →
   `raep-conformance` → `raep-net`.

   Recompute it on manifest changes. For each library verify a package-specific
   dry run against the real registry, publish the authorized package, and
   wait for the exact version to be visible before proceeding. Stop on any
   mismatch. The production server does not depend on the reference runtime;
   the order accounts for test-only edges too.
4. Verify the published versions, documentation and a clean external consumer.
   If interrupted, reconcile the actual index against the release record;
   never overwrite an existing version. Escalate any correction or yank
   to the maintainer.

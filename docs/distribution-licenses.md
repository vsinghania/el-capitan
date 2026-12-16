# Distribution licenses

The engine and SDK source packages use Apache License 2.0. The SDK copies
are checked against the root license by `make check`. The npm manifest declares
Apache-2.0. Generated transport declarations and fixtures are derived from the
repository's own protocol files. Keep those files and their generators together.

Before distributing the server binary, run
`GOOS=linux GOARCH=amd64 scripts/collect-go-licenses.sh /path/to/new-directory`
with the release toolchain. Repeat for other target platforms and bundle the
applicable output alongside each binary. The script records the selected
runtime module versions and collects upstream license, attribution and patent
files. It includes Go's license and the notices in its vendored library tree.
Review upstream package-level and source headers for any obligations beyond
those files. Keep the text verbatim and review changes in the dependency list.

The Go SDK source module retains its root license and resolves dependencies at
installation. The TypeScript tarball contains its own license and declares
`amqplib` as a runtime dependency. npm fetches `amqplib` separately with its
own license files. Review its MIT notices when bundling dependencies into
another artifact. TypeScript and the Node.js types are build dependencies.

An OCI image also redistributes the Alpine base and its installed packages.
Use the platform-specific SBOM and APK package versions to review each package's
license, required notices and corresponding-source obligations before
publishing. This includes BusyBox and the Alpine libraries as well as the
engine binary. Retain the review, upstream notices and any required source
materials with the release. The Go collection script covers the engine
binary's Go packages and runtime, and the APK inventory covers Alpine packages.

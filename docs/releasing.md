# Releases

Brainwire uses Semantic Versioning. In the `0.x` series, minor releases may
change APIs and storage compatibility. Patch releases contain compatible
fixes. Stable tags use `vMAJOR.MINOR.PATCH`; prereleases add `-beta.N` or `-rc.N`.

## Prepare a version locally

Start from a clean `main` checkout. Review the changes and run the checks for
the release before preparing a tag:

```sh
git status --short
cargo fmt --all -- --check
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
python3 -m unittest discover -s examples/python -p 'test_*.py'
python3 -m unittest discover -s scripts -p 'test_*.py'
python3 scripts/check_docs_site.py
```

Preview the helper's SemVer suggestion:

```sh
python3 scripts/release.py
```

The helper maps breaking-change commits to a major bump, `feat:` commits to a
minor bump, and other changes to a patch bump. You can choose the bump directly
or start a prerelease series:

```sh
python3 scripts/release.py --bump patch
python3 scripts/release.py --bump minor
python3 scripts/release.py --bump major
python3 scripts/release.py --prerelease beta
```

Use the preview to review the version bump. Prepare the version files and
changelog in a release commit. The helper's `--apply` mode also creates a
local tag, so use the preview and commit manually when CI must pass before
tag creation. Preserve old version references in the changelog.

## Check before making a repository public

After staging the intended files and resolving other changes, run the local
publication audit with domains or terms appropriate to your own organization:

```sh
python3 scripts/audit_publication.py --forbid-email-domain example.org
```

The audit reports categories and counts without printing matched secrets. It
checks selected credential formats in the Git index and configured author and
committer emails reachable from HEAD. It does **not** scan historical file
contents, commit messages, other branches, tags or ignored files, and a pass
cannot prove there are no leaks. `INCOMPLETE` means the checked scope did not
cover all intended files; review the output and resolve those gaps first.
Review repository history and visibility separately before publishing.

## Publish a reviewed release

Run the full gate before pushing the reviewed commit to `main`.

```sh
scripts/pre_push_gate.sh
git push origin main
```

Wait for CI to pass for that exact commit on `main`. Then create an annotated
tag for the verified commit and push it. Use the actual version and commit in
the commands below.

```sh
git tag -a "$release_tag" "$verified_commit" -m "Brainwire $release_tag"
git push origin "refs/tags/$release_tag"
```

The release workflow must pass before treating the version as available. It
rechecks the source, builds a versioned container image, exercises Python/Bolt
writes and restart recovery against the image, then publishes the tested image
and attaches its source revision and digest to the release. A `-beta.N` or
`-rc.N` tag is a prerelease. No floating `latest` tag is created.

The Docker image uses the same version as the Git tag. Pulling a private image
requires a registry token; a public image can be pulled without logging in.
Repository visibility and package visibility are separate settings, so check
both before announcing a public release.

The documentation workflow publishes `docs-site/` to GitHub Pages when the
repository is public. In **Settings → Pages**, select **GitHub Actions** as the
publishing source once; each validated push to `main` then deploys the site.

## Test an image locally

Build and run the local quickstart without publishing to a registry:

```sh
docker build -t brainwire:local .
BRAINWIRE_IMAGE=brainwire:local docker compose -p brainwire-demo \
  -f deploy/compose.demo.yaml up --wait --wait-timeout 900
```

The helper updates only references marked `brainwire-release-version`; old
version references in historical examples remain as history.

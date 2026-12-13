#!/usr/bin/env bash
# Stamp the release version into Cargo.toml, in the CI runner only.
#
# ⚠ WHY THIS EXISTS (noetl/ai-meta#330, the release-pipeline fix).
#
# The release used to work like this: semantic-release bumped `version` in
# Cargo.toml and PUSHED that commit to `main`, so the tree at the tag already
# carried the right version. That push is what a required status check on
# `main` rejects — the commit is `[skip ci]`, so the check never runs on it and
# stays "expected" forever (GH006). A branch that is gated and a bot that
# pushes to it cannot both exist here, and the GitHub-native answer (a ruleset
# with the Actions app as a bypass actor) is a paid org feature.
#
# So the TAG is now authoritative and nothing is pushed to `main`. Cargo.toml's
# committed `version` is a floor, not the truth; the release workflow stamps the
# real version here before anything is built.
#
# THIS MATTERS BEYOND THE FILENAME. `CARGO_PKG_VERSION` is compiled into the
# binary and surfaces as `the crate version on crates.io{version="..."}`. Skip the
# stamp and the image still builds, still deploys, still passes health checks —
# and reports the PREVIOUS version forever. A wrong version that looks right is
# worse than a failed build, which is why the verification below is an
# assertion and not a log line.
#
# Portability: runs on macOS (bash 3.2, BSD awk/diff) and Linux CI (GNU). Plain
# POSIX awk only — no gawk extensions — and no `sed -i` (its flags differ).
set -euo pipefail

VERSION="${1:?usage: stamp-version.sh <version-without-v-prefix>}"

die() {
  echo "stamp-version: $*" >&2
  exit 1
}

# Strict SemVer 2.0.0 (without build metadata): numeric identifiers have no
# leading zeros, and no identifier is empty. Rejects 01.2.3, 6.4.2-01,
# 6.4.2-rc..1 and 6.4.2-rc. — all of which a looser pattern let through, and
# cargo then refuses mid-release. Patterns live in variables because bash 3.2
# and 4+ disagree on quoting inside `[[ =~ ]]`.
SEMVER_NUM='(0|[1-9][0-9]*)'
SEMVER_PRE_ID='(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)'
SEMVER_RE="^${SEMVER_NUM}\\.${SEMVER_NUM}\\.${SEMVER_NUM}(-${SEMVER_PRE_ID}(\\.${SEMVER_PRE_ID})*)?\$"
if [[ ! "${VERSION}" =~ ${SEMVER_RE} ]]; then
  die "refusing a version that is not strict semver: '${VERSION}'"
fi

TOML_TMP=""
LOCK_BEFORE=""
LOCK_TMP=""
cleanup() {
  rm -f "${TOML_TMP}" "${LOCK_BEFORE}" "${LOCK_TMP}"
}
trap cleanup EXIT

# --- Cargo.toml: the `version` key of the [package] table, and nothing else ---
# (A `version = ` line in [workspace.package], a dependency table or anywhere
# else must not be touched or read back.)
toml_package_key() {
  # $1 = key; prints the quoted string value of that key in [package].
  awk -v k="$1" '
    /^\[/ { inpkg = ($0 ~ /^\[package\][ \t]*(#.*)?$/); next }
    inpkg && $0 ~ ("^" k "[ \t]*=[ \t]*\"") {
      s = $0
      sub("^" k "[ \t]*=[ \t]*\"", "", s)
      sub(/".*$/, "", s)
      print s
      exit
    }
  ' Cargo.toml
}

BEFORE="$(toml_package_key version)"
[[ -n "${BEFORE}" ]] || die "could not read [package] version from Cargo.toml"

TOML_VERSION_LINES="$(awk '
  /^\[/ { inpkg = ($0 ~ /^\[package\][ \t]*(#.*)?$/); next }
  inpkg && /^version[ \t]*=[ \t]*"/ { hits++ }
  END { print hits + 0 }
' Cargo.toml)"
[[ "${TOML_VERSION_LINES}" == "1" ]] \
  || die "FAILED — expected exactly one version line in Cargo.toml [package], found ${TOML_VERSION_LINES}"
TOML_TMP="$(mktemp)"
awk -v v="${VERSION}" '
  /^\[/ { inpkg = ($0 ~ /^\[package\][ \t]*(#.*)?$/) }
  inpkg && /^version[ \t]*=[ \t]*"/ { print "version = \"" v "\""; next }
  { print }
' Cargo.toml >"${TOML_TMP}"
cat "${TOML_TMP}" >Cargo.toml

AFTER="$(toml_package_key version)"
[[ "${AFTER}" == "${VERSION}" ]] \
  || die "FAILED — Cargo.toml [package] still reads '${AFTER}', wanted '${VERSION}'"

# --- Cargo.lock: the ROOT package's version line, by text ---
# ⚠⚠ Stamp the ROOT package's entry in Cargo.lock by text, and nothing else
# (noetl/ai-meta#494). This used to be `cargo generate-lockfile`, which
# RE-RESOLVES THE WHOLE GRAPH against the registry at release time — so every
# later `cargo build --locked` / `cargo publish` honoured a lock regenerated
# minutes earlier, not the one CI tested. Locally it rewrote 295 lines for a
# one-line version change. Cargo only needs the root entry's version to match
# Cargo.toml for `--locked` to accept the lock; every dependency stays exactly
# as committed.
NAME="$(toml_package_key name)"
[[ -n "${NAME}" ]] || die "could not read [package] name from Cargo.toml"

# Prints: <root-candidates> <root-version-line-no> <root-version> <stale-refs>
# The root is the [[package]] block named NAME with NO `source =` line; a
# registry/git package of the same name carries a source and is not the root.
# A dependency entry "NAME <root-version>[ (source)]" points at the root by
# version, and would be left stale by a one-line stamp — counted so it aborts.
lock_root() {
  awk -v n="${NAME}" '
    function flush() {
      if (inpkg && name == n && !src) { cnt++; rline = vl; rver = vv }
      inpkg = 0; indeps = 0
    }
    /^\[\[package\]\][ \t]*$/ { flush(); inpkg = 1; name = ""; src = 0; vl = 0; vv = ""; next }
    /^\[/ { flush(); next }
    inpkg && /^name = "/ { s = $0; sub(/^name = "/, "", s); sub(/"[ \t]*$/, "", s); name = s; next }
    inpkg && /^version = "/ { s = $0; sub(/^version = "/, "", s); sub(/"[ \t]*$/, "", s); vv = s; vl = NR; next }
    inpkg && /^source = / { src = 1; next }
    inpkg && /^dependencies = \[/ { indeps = 1; next }
    indeps && /^\]/ { indeps = 0; next }
    indeps { s = $0; sub(/^[ \t]*"/, "", s); sub(/",?[ \t]*$/, "", s); deps[++nd] = s; next }
    END {
      flush()
      stale = 0
      if (cnt == 1) {
        for (i = 1; i <= nd; i++) {
          if (deps[i] == n " " rver || index(deps[i], n " " rver " (") == 1) stale++
        }
      }
      if (rver == "") rver = "-"
      printf "%d %d %s %d\n", cnt, rline, rver, stale
    }
  ' "$1"
}

read -r CANDIDATES ROOT_LINE ROOT_OLD STALE <<<"$(lock_root Cargo.lock)"
if [[ "${CANDIDATES}" -eq 0 ]]; then
  die "FAILED — Cargo.lock has no [[package]] entry for ${NAME} without a source (the workspace root); a text stamp cannot make it consistent"
fi
if [[ "${CANDIDATES}" -gt 1 ]]; then
  die "FAILED — Cargo.lock has ${CANDIDATES} source-less [[package]] entries named ${NAME}; the root is ambiguous"
fi
if [[ "${ROOT_LINE}" -eq 0 || "${ROOT_OLD}" == "-" ]]; then
  die "FAILED — Cargo.lock's ${NAME} root entry has no version line"
fi
if [[ "${STALE}" -gt 0 ]]; then
  die "FAILED — ${STALE} Cargo.lock dependency reference(s) name '${NAME} ${ROOT_OLD}'; stamping only the root entry would leave them stale"
fi

LOCK_BEFORE="$(mktemp)"
LOCK_TMP="$(mktemp)"
cp Cargo.lock "${LOCK_BEFORE}"
awk -v l="${ROOT_LINE}" -v v="${VERSION}" \
  'NR == l { print "version = \"" v "\""; next } { print }' Cargo.lock >"${LOCK_TMP}"
cat "${LOCK_TMP}" >Cargo.lock

# Verify the SAME block: still the unique root, same line, new version.
read -r V_CANDIDATES V_LINE V_VERSION V_STALE <<<"$(lock_root Cargo.lock)"
if [[ "${V_CANDIDATES}" -ne 1 || "${V_LINE}" -ne "${ROOT_LINE}" || "${V_VERSION}" != "${VERSION}" ]]; then
  die "FAILED — Cargo.lock's ${NAME} root entry reads '${V_VERSION}' (line ${V_LINE}), wanted '${VERSION}' (line ${ROOT_LINE})"
fi

# The lock may differ from the committed one in exactly ONE line: the root
# package's version line. Anything more means something re-resolved, which is
# the failure this exists to prevent — so it is fatal, not a warning. diff's
# status is kept: 0 = identical, 1 = differs, >1 = diff itself failed.
DIFF_RC=0
LOCK_DIFF="$(diff "${LOCK_BEFORE}" Cargo.lock)" || DIFF_RC=$?
if [[ "${DIFF_RC}" -gt 1 ]]; then
  die "FAILED — could not diff Cargo.lock (diff exit ${DIFF_RC})"
fi
if [[ "${DIFF_RC}" -eq 0 ]]; then
  [[ "${ROOT_OLD}" == "${VERSION}" ]] \
    || die "FAILED — Cargo.lock did not change, but its ${NAME} version was '${ROOT_OLD}'"
else
  EXPECTED_DIFF="${ROOT_LINE}c${ROOT_LINE}"$'\n'"< version = \"${ROOT_OLD}\""$'\n'"---"$'\n'"> version = \"${VERSION}\""
  if [[ "${LOCK_DIFF}" != "${EXPECTED_DIFF}" ]]; then
    echo "stamp-version: FAILED — Cargo.lock changed beyond the ${NAME} version line (line ${ROOT_LINE}):" >&2
    echo "${LOCK_DIFF}" >&2
    exit 1
  fi
fi

echo "stamp-version: Cargo.toml ${BEFORE} -> ${AFTER}, Cargo.lock ${NAME} ${ROOT_OLD} -> ${VERSION} (committed value is a floor; the tag is authoritative)"

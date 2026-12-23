#!/usr/bin/env sh
# Fail closed when staged or tracked paths fall outside the public allowlist.
# Canonical implementation: `axvora-eng confidentiality check` (tools/axvora-eng).
# This shell copy exists so product-repo pre-commit hooks need no Python/Cargo.
set -eu

REPO="."
STAGED=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --staged) STAGED=1 ;;
    -*)
      echo "usage: check_publication.sh [repo] [--staged]" >&2
      exit 2
      ;;
    *) REPO=$1 ;;
  esac
  shift
done

REPO=$(CDPATH= cd -- "$REPO" && pwd)
ALLOWFILE="$REPO/.publication-allowlist"
if [ ! -f "$ALLOWFILE" ]; then
  echo "publication check failed: allowlist missing"
  exit 2
fi

ALLOW=$(mktemp)
DENY=$(mktemp)
PATHS=$(mktemp)
RAW=$(mktemp)
trap 'rm -f "$ALLOW" "$DENY" "$PATHS" "$RAW"' EXIT

# Builtin deny patterns (keep in sync with axvora-eng confidentiality.rs).
cat >"$DENY" <<'EOF'
.codex/**
**/.codex/**
.claude/**
**/.claude/**
.cursor/**
**/.cursor/**
.harness/learning/**
**/.harness/learning/**
.harness/context/tasks/**
**/.harness/context/tasks/**
.harness/private/**
**/.harness/private/**
.harness/evidence/**
**/.harness/evidence/**
.harness/context/memory/**
**/.harness/context/memory/**
.harness/context/metrics/**
**/.harness/context/metrics/**
*.bak
**/*.bak
.env
.env.*
**/.env
**/.env.*
private-keys/**
**/private-keys/**
dumps/**
**/dumps/**
backups/**
**/backups/**
logs/**
**/logs/**
target/**
**/target/**
node_modules/**
**/node_modules/**
.next/**
**/.next/**
note.md
**/note.md
s.md
**/s.md
EOF

: >"$ALLOW"
while IFS= read -r raw || [ -n "$raw" ]; do
  line=$(printf '%s' "$raw" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')
  case "$line" in
    ''|\#*) continue ;;
    deny\ *) printf '%s\n' "${line#deny }" >>"$DENY" ;;
    *) printf '%s\n' "$line" >>"$ALLOW" ;;
  esac
done <"$ALLOWFILE"

if [ "$STAGED" -eq 1 ]; then
  git -C "$REPO" diff --cached --name-only -z --diff-filter=ACMR >"$RAW"
else
  git -C "$REPO" ls-files -z --cached >"$RAW"
fi
tr '\0' '\n' <"$RAW" | sed '/^$/d' >"$PATHS"

# Returns 0 if path matches pattern (Python/Rust-compatible rules).
matches() {
  _path=$1
  _pat=$2

  # Trailing /** → directory prefix (literal strip; do not glob-strip).
  _prefix=${_pat%"/**"}
  if [ "$_prefix" != "$_pat" ]; then
    _prefix=${_prefix%/}
    case "$_path" in
      "$_prefix"|"$_prefix"/*) return 0 ;;
    esac
  fi

  # Exact / single-segment glob. Quote-free pattern enables ? and *.
  # Avoid pathname expansion by ensuring pattern is used only in case.
  case "$_path" in
    $_pat) return 0 ;;
  esac

  # Leading **/ → match against any path suffix.
  case "$_pat" in
    \*\*/*)
      _rest=${_pat#**/}
      _suffix=$_path
      while :; do
        case "$_suffix" in
          $_rest) return 0 ;;
        esac
        case "$_suffix" in
          */*) _suffix=${_suffix#*/} ;;
          *) break ;;
        esac
      done
      ;;
  esac
  return 1
}

blocked=0
count=0
while IFS= read -r path || [ -n "$path" ]; do
  [ -z "$path" ] && continue
  count=$((count + 1))
  forbidden=0
  approved=0
  env_example=0
  case "$path" in
    .env.example|*/.env.example) env_example=1 ;;
  esac

  while IFS= read -r pat || [ -n "$pat" ]; do
    [ -z "$pat" ] && continue
    if [ "$env_example" -eq 1 ]; then
      case "$pat" in
        .env.*|\*\*/.env.*) continue ;;
      esac
    fi
    if matches "$path" "$pat"; then
      forbidden=1
      break
    fi
  done <"$DENY"

  while IFS= read -r pat || [ -n "$pat" ]; do
    [ -z "$pat" ] && continue
    if matches "$path" "$pat"; then
      approved=1
      break
    fi
  done <"$ALLOW"

  if [ "$forbidden" -eq 1 ] || [ "$approved" -eq 0 ]; then
    blocked=$((blocked + 1))
  fi
done <"$PATHS"

if [ "$blocked" -gt 0 ]; then
  echo "publication check failed: ${blocked} path(s) blocked or not allowlisted"
  exit 1
fi
echo "publication allowlist passed (${count} path(s))"
exit 0

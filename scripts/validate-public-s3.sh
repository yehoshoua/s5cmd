#!/usr/bin/env bash
# End-to-end validation against a real public AWS Open Data bucket (anonymous read).
# Requires network access to S3; no AWS credentials needed.
#
# Usage (from repo root):
#   ./scripts/validate-public-s3.sh
#   S5CMD_LOG=info ./scripts/validate-public-s3.sh
#
# Note: --log error hides normal command stdout (ls/cat); keep default log for this script.
#
# Optional env:
#   S5CMD_BIN    path to binary (default: ./s5cmd, built via make if missing)
#   S5CMD_IMAGE  also run the same checks against this image's s5cmd
#                (example: S5CMD_IMAGE=s3-toolbox)
#   AWS_REGION   S3 region for the bucket (default: us-east-1 for NOAA GHCN)

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

S5CMD_BIN="${S5CMD_BIN:-$ROOT/s5cmd}"
OUT_DIR="$ROOT/.public-s3-validate"
mkdir -p "$OUT_DIR"

if [[ -z "${S5CMD_IMAGE:-}" && ! -x "$S5CMD_BIN" ]]; then
	echo "building s5cmd..."
	make -C "$ROOT" build
	S5CMD_BIN="$ROOT/s5cmd"
fi

# NOAA Global Historical Climatology Network Daily — Registry of Open Data on AWS
# https://registry.opendata.aws/noaa-ghcn/
export AWS_REGION="${AWS_REGION:-us-east-1}"
BUCKET="s3://noaa-ghcn-pds"
OBJECT="$BUCKET/ghcnd-countries.txt"
LOCAL="$OUT_DIR/ghcnd-countries.txt"

GLOBAL=(--no-sign-request)
if [[ -n "${S5CMD_LOG:-}" ]]; then
	GLOBAL+=(--log "$S5CMD_LOG")
fi

# Map a host path under OUT_DIR to the container workdir when S5CMD_IMAGE is set.
to_dest() {
	local p="$1"
	if [[ -z "${S5CMD_IMAGE:-}" ]]; then
		printf '%s' "$p"
		return
	fi
	if [[ "$p" == "$OUT_DIR" || "$p" == "$OUT_DIR/" ]]; then
		printf '/data/'
	elif [[ "$p" == "$OUT_DIR/"* ]]; then
		printf '/data/%s' "${p#"$OUT_DIR/"}"
	else
		printf '%s' "$p"
	fi
}

run() {
	local args=() dest
	for arg in "$@"; do
		args+=("$(to_dest "$arg")")
	done
	if [[ -n "${S5CMD_IMAGE:-}" ]]; then
		echo "+ docker run ${S5CMD_IMAGE} s5cmd ${args[*]}" >&2
		docker run --rm \
			-e AWS_REGION \
			-v "$OUT_DIR:/data" \
			-w /data \
			"$S5CMD_IMAGE" \
			s5cmd "${GLOBAL[@]}" "${args[@]}"
	else
		echo "+ ${S5CMD_BIN} ${args[*]}" >&2
		"$S5CMD_BIN" "${GLOBAL[@]}" "${args[@]}"
	fi
}

fail() {
	echo "FAIL: $*" >&2
	exit 1
}

pass() {
	echo "PASS: $*"
}

echo "=== Public S3 validation (aws-sdk-go-v2 / anonymous) ==="
if [[ -n "${S5CMD_IMAGE:-}" ]]; then
	echo "target=docker image ${S5CMD_IMAGE}"
	docker image inspect "$S5CMD_IMAGE" >/dev/null
else
	echo "target=local binary ${S5CMD_BIN}"
fi
echo "bucket=$BUCKET region=$AWS_REGION"
echo

# 0) Binary answers
run version >/dev/null || fail "s5cmd version"
pass "s5cmd version"

# 1) List bucket root (prefix listing)
run ls "$BUCKET/" | grep -q 'ghcnd-countries.txt' \
	|| fail "ls root should list ghcnd-countries.txt"
pass "ls bucket root"

# 2) List subdirectory. head closes the pipe early; avoid pipefail SIGPIPE (141).
set +o pipefail
run ls "$BUCKET/csv/" 2>/dev/null | head -5 | grep -q 'DIR' \
	|| fail "ls csv/ prefix"
set -o pipefail
pass "ls prefix csv/"

# 3) Head object metadata (JSON on stdout)
HEAD_JSON="$(run head "$OBJECT" | tail -1)"
echo "$HEAD_JSON" | grep -q '"size":3659' || fail "head size metadata"
echo "$HEAD_JSON" | grep -q 'ghcnd-countries.txt' || fail "head key metadata"
pass "head object"

# 4) Cat (stream read). head closes the pipe early; avoid pipefail SIGPIPE (141).
set +o pipefail
FIRST_LINE="$(run cat "$OBJECT" 2>/dev/null | head -1)"
set -o pipefail
[[ "$FIRST_LINE" == AC\ Antigua* ]] || fail "cat content unexpected: $FIRST_LINE"
pass "cat object"

# 5) Du (size)
run du "$OBJECT" | grep -q '3659 bytes' || fail "du size"
pass "du object"

# 6) Download (cp)
rm -f "$LOCAL"
run cp "$OBJECT" "$OUT_DIR/" >/dev/null
[[ -f "$LOCAL" ]] || fail "cp did not create local file"
BYTES="$(wc -c <"$LOCAL" | tr -d ' ')"
[[ "$BYTES" == "3659" ]] || fail "cp size want 3659 got $BYTES"
grep -q 'United Arab Emirates' "$LOCAL" || fail "cp file content"
pass "cp object to $OUT_DIR"

# 7) Head bucket (exists)
run head "$BUCKET/" >/dev/null 2>&1 || fail "head bucket"
pass "head bucket"

# 8) Dry-run cp (no download)
run --dry-run cp "$OBJECT" "$OUT_DIR/dry-run-copy.txt" | grep -q 'cp ' || fail "dry-run cp"
pass "dry-run cp"

# 9) Presign with anonymous creds is expected to fail on SDK v2 (documented skip)
set +e
PRESIGN_ERR="$(run presign "$OBJECT" 2>&1)"
PRESIGN_EC=$?
set -e
if [[ $PRESIGN_EC -eq 0 ]]; then
	pass "presign (unexpected success — presigner may now support anonymous)"
else
	echo "NOTE: presign without credentials failed as expected on SDK v2:"
	echo "  $(printf '%s\n' "$PRESIGN_ERR" | grep -m1 '^ERROR' || true)"
	pass "presign skipped (anonymous unsupported)"
fi

echo
echo "=== All public S3 checks passed ==="
echo "Local artifact: $LOCAL"
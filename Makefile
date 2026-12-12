GO	= go
EXT	=

PLAKAR	= plakar
VERSION	= v1.2.0

FUZZTIME = 30s

KEYCHAIN_SERVICE = plakar-pcloud-test

# Keep in sync with .github/workflows/ci.yml.
STATICCHECK_VERSION	= v0.8.2
GOVULNCHECK_VERSION	= v1.11.0
GOSEC_VERSION		= v2.30.0
VALIDATOR_VERSION	= v1.1.13

all: build

build:
	${GO} build -v -o pcloud-importer${EXT} ./cmd/importer
	${GO} build -v -o pcloud-exporter${EXT} ./cmd/exporter
	${GO} build -v -o pcloud-storage${EXT} ./cmd/storage

package: build
	rm -f pcloud_${VERSION}_*.ptar
	${PLAKAR} pkg create ./manifest.yaml ${VERSION}

uninstall:
	-${PLAKAR} pkg rm pcloud

install: package
	${PLAKAR} pkg add -allow-unsigned ./pcloud_${VERSION}_*.ptar

reinstall: uninstall install

test:
	${GO} test -race -shuffle=on -count=1 ./...

test-short:
	${GO} test -short -count=1 ./...

# Requires PCLOUD_ACCESS_TOKEN and/or PCLOUD_USERNAME + PCLOUD_PASSWORD,
# and optionally PCLOUD_REGION=eu.
test-live:
	${GO} test -tags live -count=1 -run TestLive -v .

# Same as test-live, but reads the OAuth token from the macOS keychain so it
# never sits in a file or in the shell history. Store it once with:
#   security add-generic-password -U -s ${KEYCHAIN_SERVICE} -a pcloud -w
# then run: make test-live-keychain PCLOUD_REGION=eu   (or us)
test-live-keychain:
	@token="$$(security find-generic-password -s ${KEYCHAIN_SERVICE} -w 2>/dev/null)" || \
		{ echo "no '${KEYCHAIN_SERVICE}' item in the keychain, see the comment above this target"; exit 1; }; \
	PCLOUD_ACCESS_TOKEN="$$token" ${GO} test -tags live -count=1 -run TestLive -v .

cover:
	${GO} test -count=1 -coverprofile=coverage.out .
	${GO} tool cover -func=coverage.out | tail -1

fuzz:
	for f in $$(${GO} test -list '^Fuzz' . | grep ^Fuzz); do \
		${GO} test -run '^$$' -fuzz "^$$f$$" -fuzztime ${FUZZTIME} . || exit 1; \
	done

lint:
	${GO} mod verify
	${GO} mod tidy -diff
	test -z "$$(gofmt -l .)" || (gofmt -l . && false)
	${GO} vet ./...
	${GO} vet -tags live ./...
	${GO} run honnef.co/go/tools/cmd/staticcheck@${STATICCHECK_VERSION} ./...
	${GO} run honnef.co/go/tools/cmd/staticcheck@${STATICCHECK_VERSION} -tags live ./...

vuln:
	${GO} run golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION} ./...
	${GO} run golang.org/x/vuln/cmd/govulncheck@${GOVULNCHECK_VERSION} -tags live ./...

# Excluded rules are justified in .github/workflows/ci.yml.
sec:
	${GO} run github.com/securego/gosec/v2/cmd/gosec@${GOSEC_VERSION} -quiet -exclude=G104,G401,G404,G505 ./...

validate:
	${GO} run github.com/PlakarKorp/pkg/cmd/validator@${VALIDATOR_VERSION} repo .

check: lint test vuln sec validate

clean:
	rm -f pcloud-importer${EXT} pcloud-exporter${EXT} pcloud-storage${EXT} pcloud_*.ptar coverage.out

.PHONY: all build package uninstall install reinstall test test-short test-live test-live-keychain cover fuzz lint vuln sec validate check clean

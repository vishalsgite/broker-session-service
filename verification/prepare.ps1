param(
    [Parameter(Mandatory)] [string] $S1Jar,
    [Parameter(Mandatory)] [string] $LegacyJar
)

$ErrorActionPreference = 'Stop'
$upgraded = (Resolve-Path -LiteralPath $S1Jar).Path
$legacy = (Resolve-Path -LiteralPath $LegacyJar).Path
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    New-Item -ItemType Directory -Force -Path 'fixture-output/mbdc', 'fixture-output/legacy' | Out-Null
    Copy-Item -LiteralPath $upgraded -Destination 'fixture-output/mbdc/app.jar'
    Copy-Item -LiteralPath $legacy -Destination 'fixture-output/legacy/app.jar'

    docker build -t bss:fixture-1.0.0 .
    if ($LASTEXITCODE -ne 0) { throw 'BSS image build failed' }
    docker build -f verification/jar.Dockerfile -t mbdc:bss01-fixture fixture-output/mbdc
    if ($LASTEXITCODE -ne 0) { throw 'S1 fixture image build failed' }
    docker build -f verification/jar.Dockerfile -t mbdc:bss01-legacy fixture-output/legacy
    if ($LASTEXITCODE -ne 0) { throw 'Legacy S1 fixture image build failed' }

    $env:BSS_FIXTURE_ISSUER = 'false'
    docker compose --env-file verification/fixture.env -f verification/compose.yml up -d bss probe mbdc-db redis kafka
    if ($LASTEXITCODE -ne 0) { throw 'Disposable fixture startup failed' }
} finally {
    Pop-Location
}

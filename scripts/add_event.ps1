param(
    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Arguments
)

$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
Push-Location $root
try {
    docker info *> $null
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Docker is not running. Start Docker Desktop, then start the project stack."
        exit 1
    }

    foreach ($container in @("kafka", "gsr-kafka-init", "nifi", "spark")) {
        $running = docker inspect --format '{{.State.Running}}' $container 2>$null
        if ($LASTEXITCODE -ne 0) {
            Write-Error "The project stack is not up: container '$container' is missing."
            exit 1
        }
        $health = docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}missing{{end}}' $container 2>$null
        if ($running -ne "true" -or $health -ne "healthy") {
            Write-Error "The project stack is not ready: '$container' is running=$running, health=$health."
            exit 1
        }
    }

    docker compose --profile tools build tools
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Could not build the Docker event-entry tool."
        exit $LASTEXITCODE
    }

    & docker compose --profile tools run --rm tools python '/opt/scripts/hand_input.py' @Arguments
    exit $LASTEXITCODE
}
finally {
    Pop-Location
}

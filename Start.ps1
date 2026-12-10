param([string]$Csv = (Join-Path $PSScriptRoot 'it_vacancies_2024.csv'), [string]$ArchivePath = (Join-Path $PSScriptRoot 'iceberg_tables.zip'), [string]$ExpectedSha256)
$ErrorActionPreference = 'Stop'
function Invoke-Docker([string[]]$Arguments) {
    & docker @Arguments
    if ($LASTEXITCODE -ne 0) { throw "Docker failed: $LASTEXITCODE" }
}
Push-Location $PSScriptRoot
try {
    $before = @(Get-ChildItem .\runs -Directory -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Name)
    Invoke-Docker @('compose','build')
    if (Test-Path -LiteralPath (Join-Path $PSScriptRoot 'tests') -PathType Container) {
        Invoke-Docker @('compose','run','--rm','lab','python','-m','unittest','discover','-s','tests','-v')
    } else {
        Write-Warning 'Tests directory not found; automated tests skipped.'
    }
    if (Test-Path -LiteralPath $Csv -PathType Leaf) {
        $csvFile = (Resolve-Path -LiteralPath $Csv).Path
        Invoke-Docker @('compose','run','--rm','--volume',"${csvFile}:/input/vacancies.csv:ro",'lab','python','run.py','--csv','/input/vacancies.csv','--threads','1','--driver-memory','2g')
    } else {
        $archive = (Resolve-Path -LiteralPath $ArchivePath).Path
        $argsRestore = @('compose','run','--rm','--volume',"${archive}:/input/iceberg_tables.zip:ro",'lab','python','restore_archive.py','/input/iceberg_tables.zip')
        if ($ExpectedSha256) { $argsRestore += @('--sha256',$ExpectedSha256) }
        Invoke-Docker $argsRestore
        $hash = (Get-FileHash -LiteralPath $archive -Algorithm SHA256).Hash.ToLowerInvariant()
        $restored = @(Get-ChildItem .\runs -Directory | Where-Object {
            $provenance = Join-Path $_.FullName 'restored_archive.json'
            (Test-Path $provenance) -and ((Get-Content $provenance -Raw | ConvertFrom-Json).archive_sha256 -eq $hash)
        })
        if ($restored.Count -ne 1) { throw 'Cannot identify the restored run unambiguously.' }
        Invoke-Docker @('compose','run','--rm','lab','python','run.py','--bronze-run',"runs/$($restored[0].Name)",'--threads','1','--driver-memory','2g')
    }
    $newRuns = @(Get-ChildItem .\runs -Directory | Where-Object { ($before -notcontains $_.Name) -and (Test-Path (Join-Path $_.FullName 'results\status.json')) })
    if ($newRuns.Count -ne 1) { throw 'Cannot identify exactly one new run.' }
    $run = $newRuns[0]
    $status = Get-Content (Join-Path $run.FullName 'results\status.json') -Raw | ConvertFrom-Json
    if (-not ($status.complete -and $status.full_variant -and $status.ml_training_completed)) { throw 'Full run did not complete.' }
    Write-Host ('New results: ' + (Join-Path $run.FullName 'results'))
    Write-Host ('New Iceberg archive: ' + (Join-Path $run.FullName 'iceberg_tables.zip'))
    Write-Host 'Original submission results and previous runs were preserved.'
} finally { Pop-Location }

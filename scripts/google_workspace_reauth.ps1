[CmdletBinding()]
param(
    [string]$HermesHome,
    [string]$CronJobId,
    [switch]$PreflightOnly,
    [switch]$NoBrowser,
    [switch]$SkipLiveCheck
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Resolve-FirstExistingPath {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Candidates
    )

    foreach ($candidate in $Candidates) {
        if ($candidate -and (Test-Path -LiteralPath $candidate -PathType Leaf)) {
            return (Resolve-Path -LiteralPath $candidate).Path
        }
    }
    return $null
}

function Assert-LastExitCode {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Operation
    )

    if ($LASTEXITCODE -ne 0) {
        throw "$Operation a echoue (code $LASTEXITCODE)."
    }
}

$RepoRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot "..")).Path
$RepoParent = Split-Path -Parent $RepoRoot

if ([string]::IsNullOrWhiteSpace($HermesHome)) {
    if (-not [string]::IsNullOrWhiteSpace($env:HERMES_HOME)) {
        $HermesHome = $env:HERMES_HOME
    }
    elseif (Test-Path -LiteralPath (Join-Path $RepoParent "google_client_secret.json") -PathType Leaf) {
        $HermesHome = $RepoParent
    }
    else {
        $HermesHome = Join-Path $env:USERPROFILE ".hermes"
    }
}

$HermesHome = [System.IO.Path]::GetFullPath($HermesHome)
$env:HERMES_HOME = $HermesHome

$Python = Resolve-FirstExistingPath -Candidates @(
    (Join-Path $RepoRoot ".venv\Scripts\python.exe"),
    (Join-Path $RepoRoot "venv\Scripts\python.exe")
)
$Hermes = Resolve-FirstExistingPath -Candidates @(
    (Join-Path $RepoRoot ".venv\Scripts\hermes.exe"),
    (Join-Path $RepoRoot "venv\Scripts\hermes.exe")
)
$Setup = Resolve-FirstExistingPath -Candidates @(
    (Join-Path $RepoRoot "skills\productivity\google-workspace\scripts\setup.py"),
    (Join-Path $HermesHome "skills\productivity\google-workspace\scripts\setup.py")
)
$ClientSecret = Join-Path $HermesHome "google_client_secret.json"

if (-not $Python) {
    throw "Python Hermes introuvable dans .venv ou venv sous $RepoRoot."
}
if (-not $Setup) {
    throw "setup.py Google Workspace introuvable."
}
if (-not (Test-Path -LiteralPath $ClientSecret -PathType Leaf)) {
    throw "Client OAuth introuvable : $ClientSecret"
}
if ($CronJobId -and -not $Hermes) {
    throw "Hermes CLI introuvable dans .venv ou venv sous $RepoRoot."
}

Write-Host "HERMES_HOME : $HermesHome"
Write-Host "Python      : $Python"
Write-Host "Setup       : $Setup"
Write-Host "Client OAuth: present"
if ($Hermes) {
    Write-Host "Hermes CLI  : $Hermes"
}

Write-Host "`nEtat actuel du jeton :"
& $Python $Setup --check
$InitialCheckExit = $LASTEXITCODE
if ($InitialCheckExit -eq 0) {
    Write-Host "Le jeton est deja valide. Une reauthentification n'est normalement pas necessaire."
}
else {
    Write-Host "Le jeton doit etre renouvele. TOKEN_REVOKED, REFRESH_FAILED ou invalid_grant est attendu ici."
}

if ($PreflightOnly) {
    Write-Host "`nPrecontrole termine. Aucun appel d'autorisation ni traitement Gmail n'a ete lance."
    exit 0
}

Write-Host "`nGeneration du lien Google OAuth..."
$AuthOutput = @(& $Python $Setup --auth-url 2>&1)
$AuthExitCode = $LASTEXITCODE
$AuthOutput | ForEach-Object { Write-Host $_ }
if ($AuthExitCode -ne 0) {
    throw "La generation du lien OAuth a echoue (code $AuthExitCode)."
}

$AuthUrl = $AuthOutput |
    ForEach-Object { $_.ToString().Trim() } |
    Where-Object { $_ -match '^https://accounts\.google\.com/' } |
    Select-Object -Last 1
if (-not $AuthUrl) {
    throw "URL Google OAuth introuvable dans la sortie de setup.py."
}

if ($NoBrowser) {
    Write-Host "Ouvrez manuellement l'URL affichee ci-dessus."
}
else {
    Start-Process -FilePath $AuthUrl
    Write-Host "Le navigateur a ete ouvert."
}

Write-Host "Apres consentement, localhost:1 peut refuser la connexion : c'est normal."
Write-Host "Copiez l'URL complete depuis la barre d'adresse. Ne la publiez pas dans une discussion."
$RedirectUrl = (Read-Host "Collez ici l'URL complete http://localhost:1/?...").Trim()

try {
    $RedirectUri = [System.Uri]$RedirectUrl
}
catch {
    throw "L'URL de redirection n'est pas une URL valide."
}

if ($RedirectUri.Scheme -ne "http" -or
    $RedirectUri.Host -ne "localhost" -or
    $RedirectUri.Port -ne 1 -or
    $RedirectUri.Query -notmatch '(^|[?&])code=' -or
    $RedirectUri.Query -notmatch '(^|[?&])state=') {
    throw "URL inattendue : utilisez l'URL complete http://localhost:1 contenant code et state."
}

Write-Host "`nEchange du code OAuth..."
& $Python $Setup --auth-code $RedirectUrl
$ExchangeExitCode = $LASTEXITCODE
$RedirectUrl = $null
Remove-Variable RedirectUrl -ErrorAction SilentlyContinue
if ($ExchangeExitCode -ne 0) {
    throw "L'echange OAuth a echoue (code $ExchangeExitCode). Relancez le script pour obtenir un nouveau lien."
}

Write-Host "`nVerification locale :"
& $Python $Setup --check
Assert-LastExitCode -Operation "La verification locale"

if (-not $SkipLiveCheck) {
    Write-Host "`nVerification reelle de l'API Google (lecture Calendar) :"
    & $Python $Setup --check-live
    Assert-LastExitCode -Operation "La verification reelle de l'API Google"
}

Write-Host "`nReauthentification terminee. Ces etapes n'ont lu ni modifie aucun message Gmail."

if ($CronJobId) {
    Write-Warning "La relance du cron Gmail peut lire, classer ou modifier de vrais messages."
    $Confirmation = (Read-Host "Programmer maintenant le cron $CronJobId au prochain cycle ? [o/N]").Trim()
    if ($Confirmation -match '^(o|oui|y|yes)$') {
        & $Hermes cron run $CronJobId
        Assert-LastExitCode -Operation "La programmation du cron"
        Write-Host "Le job est programme pour le prochain cycle du planificateur."
        & $Hermes cron runs $CronJobId --limit 5
        Assert-LastExitCode -Operation "La lecture de l'historique cron"
    }
    else {
        Write-Host "Cron non relance."
    }
}

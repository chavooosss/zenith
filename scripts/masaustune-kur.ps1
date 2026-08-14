# Release derlemesini yapip masaustundeki Zenith klasorune kurar.
#
# Neden var: gelistirirken "cargo build --release" sonrasi exe'yi elle
# kopyalamak unutuluyor ve ESKI binary ile test edilip "calisiyor"
# sanilabiliyor. Bu betik derlemeyi ve kopyalamayi tek adima indirir,
# ayrica kopyaladigi surumu ekrana yazar.
#
# Kullanim:
#   .\scripts\masaustune-kur.ps1
#   .\scripts\masaustune-kur.ps1 -Hedef "D:\bir\yer"

param(
    [string]$Hedef = "",
    [switch]$Derleme  # -Derleme verilirse cargo build ATLANIR
)

$ErrorActionPreference = "Stop"

$repo = Split-Path -Parent $PSScriptRoot
$exeAdi = "Zenith.exe"

if (-not $Hedef) {
    # OneDrive yonlendirmesi olabilir; kayitli masaustu yolunu kullan.
    $masaustu = [Environment]::GetFolderPath("Desktop")
    $Hedef = Join-Path $masaustu "Zenith"
}

if (-not $Derleme) {
    Write-Host "Derleniyor (release)..." -ForegroundColor Cyan
    Push-Location $repo
    try {
        cargo build --release -p zenith-node
        if ($LASTEXITCODE -ne 0) { throw "cargo build basarisiz (cikis $LASTEXITCODE)" }
    } finally {
        Pop-Location
    }
}

$kaynak = Join-Path $repo "target\release\zenith-node.exe"
if (-not (Test-Path $kaynak)) {
    throw "Derlenmis dosya bulunamadi: $kaynak"
}

# Calisan bir kopya varsa dosya kilitli olur.
$calisan = Get-Process -Name "Zenith", "zenith-node" -ErrorAction SilentlyContinue
if ($calisan) {
    Write-Host "Calisan Zenith bulundu, durduruluyor..." -ForegroundColor Yellow
    $calisan | Stop-Process -Force
    Start-Sleep -Seconds 2
}

New-Item -ItemType Directory -Force $Hedef | Out-Null
$varis = Join-Path $Hedef $exeAdi

# Eski surumu bir kez yedekle (geri donmek gerekirse).
if (Test-Path $varis) {
    Copy-Item $varis "$varis.onceki" -Force
}

Copy-Item $kaynak $varis -Force

$bilgi = Get-Item $varis
Write-Host ""
Write-Host "Kuruldu: $varis" -ForegroundColor Green
Write-Host ("  boyut  : {0:N0} bayt" -f $bilgi.Length)
Write-Host ("  tarih  : {0}" -f $bilgi.LastWriteTime)

Push-Location $repo
try {
    $commit = (git rev-parse --short HEAD 2>$null)
    $dal = (git rev-parse --abbrev-ref HEAD 2>$null)
    if ($commit) { Write-Host ("  kaynak : {0} ({1})" -f $commit, $dal) }
    $kirli = (git status --porcelain 2>$null)
    if ($kirli) {
        Write-Host "  UYARI  : calisma dizininde kaydedilmemis degisiklik var" -ForegroundColor Yellow
    }
} finally {
    Pop-Location
}

Write-Host ""
Write-Host "Calistirmak icin: masaustundeki Zenith klasorunde Zenith.exe" -ForegroundColor Cyan

<#
.SYNOPSIS
    "Cihaz olur, dosya yasar" - Windows uzerinde calisan kanit gosterisi.

.DESCRIPTION
    NOT: Bu dosya bilerek tamamen ASCII yazilmistir. PowerShell 5.1 BOM'suz
    UTF-8'i sistem kod sayfasiyla okur; Turkce karakterler betigi bozar.

    scripts/killer-demo.sh dosyasinin PowerShell karsiligi. Bash surumu
    Linux araclari (ss, nohup, sha256sum, pgrep) gerektirdiginden Windows'ta
    calismiyordu - projenin en guclu kaniti yalnizca CI loglarinda kaliyordu.

    Gosteri sirasi:

      1. Ayni makinede 3 node'luk bir grid kurulur
      2. Bir dosya yuklenir  -> RS(6,3) ile 9 parcaya bolunur, node'lara dagilir
      3. BIR NODE OLDURULUR  -> o node'un tuttugu parcalar yok olur
      4. Dosya kalan node'lardan indirilir -> 6 parcadan geri birlestirilir
      5. SHA-256 karsilastirilir -> birebir ayni olmali

    Reed-Solomon RS(6,3): 6 veri + 3 parity parcasi. Herhangi 6 parca
    orijinali kurtarmaya yeter, yani 3 parca kaybi tolere edilir.

.PARAMETER SizeMB
    Yuklenecek test dosyasinin boyutu (varsayilan 2 MB).

.PARAMETER Keep
    Bittiginde calisma dizinini ve loglari silme (hata ayiklama icin).

.EXAMPLE
    .\scripts\killer-demo.ps1

.EXAMPLE
    .\scripts\killer-demo.ps1 -SizeMB 5 -Keep
#>

[CmdletBinding()]
param(
    [int]$SizeMB    = 2,
    [int]$ApiBase   = 9500,
    [int]$CommBase  = 7500,
    [int]$DiscBase  = 5500,
    [string]$Binary = "",
    [switch]$Keep
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$Secret   = "zenith-killer-demo-secret-key-minimum-32-chars"
$Procs    = @()
$Work     = $null

function Write-Step($n, $text) {
    Write-Host ""
    Write-Host ("  [$n] $text") -ForegroundColor Cyan
}
function Write-Ok($t)   { Write-Host "      $t" -ForegroundColor Green }
function Write-Note($t) { Write-Host "      $t" -ForegroundColor Gray }

function Stop-AllNodes {
    foreach ($p in $Procs) {
        if ($p -and -not $p.HasExited) {
            try { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } catch { }
        }
    }
}

function Fail($msg) {
    Write-Host ""
    Write-Host "  BASARISIZ: $msg" -ForegroundColor Red
    if ($Work) { Write-Host "  loglar: $Work" -ForegroundColor Yellow }
    Stop-AllNodes
    exit 1
}

# ---------------------------------------------------------------------------
# Binary
# ---------------------------------------------------------------------------
function Resolve-Binary {
    if ($Binary -ne "") {
        if (-not (Test-Path $Binary)) { Fail "binary bulunamadi: $Binary" }
        return (Resolve-Path $Binary).Path
    }
    $rel = Join-Path $RepoRoot "target\release\zenith-node.exe"
    $dbg = Join-Path $RepoRoot "target\debug\zenith-node.exe"
    $bin = ""
    if (Test-Path $rel) { $bin = $rel }
    elseif (Test-Path $dbg) { $bin = $dbg }
    else { Fail "zenith-node bulunamadi. Once derleyin: cargo build --release -p zenith-node" }

    Assert-BinaryFresh $bin
    return $bin
}

# Binary kaynak koddan eskiyse gosteri yaniltici olur: degisiklik test
# edilmemis oldugu halde YESIL yanar. Bu betik derleme YAPMAZ (yavas ve
# beklenmedik olur) ama bayat binary'yle sessizce devam da ETMEZ.
function Assert-BinaryFresh($bin) {
    $binTime = (Get-Item $bin).LastWriteTime

    # Sadece binary'ye giren kaynaklar: crates/*/src altindaki .rs ve
    # Cargo.toml. tests/ ve benches/ HARIC - onlari degistirmek node
    # binary'sini degistirmez, sayarsak yanlis alarm verir ve uyari
    # ciddiye alinmaz hale gelir.
    $newest = $null
    $cratesDir = Join-Path $RepoRoot "crates"
    if (Test-Path $cratesDir) {
        foreach ($crate in Get-ChildItem -Path $cratesDir -Directory) {
            $candidates = @()
            $srcDir = Join-Path $crate.FullName "src"
            if (Test-Path $srcDir) {
                $candidates += Get-ChildItem -Path $srcDir -Recurse -File -Filter "*.rs" -ErrorAction SilentlyContinue
            }
            $manifest = Join-Path $crate.FullName "Cargo.toml"
            if (Test-Path $manifest) { $candidates += Get-Item $manifest }

            foreach ($f in $candidates) {
                if ($null -eq $newest -or $f.LastWriteTime -gt $newest.LastWriteTime) { $newest = $f }
            }
        }
    }
    $rootManifest = Join-Path $RepoRoot "Cargo.toml"
    if (Test-Path $rootManifest) {
        $f = Get-Item $rootManifest
        if ($null -eq $newest -or $f.LastWriteTime -gt $newest.LastWriteTime) { $newest = $f }
    }

    if ($null -ne $newest -and $newest.LastWriteTime -gt $binTime) {
        Write-Host ""
        Write-Host "  BASARISIZ: binary kaynak koddan eski - gosteri yaniltici olurdu." -ForegroundColor Red
        Write-Host "    binary : $($binTime.ToString('yyyy-MM-dd HH:mm:ss'))  $bin" -ForegroundColor Yellow
        Write-Host "    kaynak : $($newest.LastWriteTime.ToString('yyyy-MM-dd HH:mm:ss'))  $($newest.FullName)" -ForegroundColor Yellow
        Write-Host ""
        Write-Host "  Once derleyin:" -ForegroundColor Yellow
        Write-Host "    cargo build --release -p zenith-node" -ForegroundColor Yellow
        Write-Host ""
        exit 1
    }
}

Write-Host ""
Write-Host "===============================================================" -ForegroundColor Cyan
Write-Host "  Zenith - Cihaz olur, dosya yasar" -ForegroundColor Cyan
Write-Host "  Reed-Solomon RS(6,3): 9 parca, herhangi 6'si yeter" -ForegroundColor Cyan
Write-Host "===============================================================" -ForegroundColor Cyan

$bin = Resolve-Binary
Write-Note "binary: $bin"

# --- Port on-kontrolu: kirli ortamda baslamak yaniltici sonuc uretir ---
foreach ($p in @($ApiBase, ($ApiBase+1), ($ApiBase+2), $CommBase, ($CommBase+1), ($CommBase+2))) {
    $inUse = Get-NetTCPConnection -State Listen -LocalPort $p -ErrorAction SilentlyContinue
    if ($inUse) {
        Fail "port $p dolu - eski bir zenith-node kalmis olabilir. Temizlemek icin: Stop-Process -Name zenith-node -Force"
    }
}

try {
    # -----------------------------------------------------------------------
    Write-Step "1/5" "3 node'luk grid kuruluyor"
    # -----------------------------------------------------------------------
    $Work = Join-Path $env:TEMP ("zenith-demo-" + (Get-Date -Format "HHmmss"))
    New-Item -ItemType Directory -Path $Work -Force | Out-Null

    for ($i = 1; $i -le 3; $i++) {
        $dir = Join-Path $Work "node$i"
        New-Item -ItemType Directory -Path $dir -Force | Out-Null

        $seeds = @()
        for ($j = 1; $j -le 3; $j++) {
            if ($j -eq $i) { continue }
            $seeds += ('"127.0.0.1:{0}"' -f ($CommBase + $j - 1))
        }

        $cfg = @"
jwt_secret = "$Secret"
node_name = "demo-node-$i"
api_port = $($ApiBase + $i - 1)
comm_port = $($CommBase + $i - 1)
discovery_port = $($DiscBase + $i - 1)
bind_addr = "127.0.0.1"
advertise_addr = "127.0.0.1"
drain_timeout_ms = 500
seed_peers = [$($seeds -join ", ")]

[tls]
mode = "disabled"
"@
        Set-Content -Path (Join-Path $dir "node.toml") -Value $cfg -Encoding utf8

        $proc = Start-Process -FilePath $bin `
                              -ArgumentList "--config", "node.toml", "start" `
                              -WorkingDirectory $dir `
                              -RedirectStandardOutput (Join-Path $dir "node.log") `
                              -RedirectStandardError  (Join-Path $dir "node.err") `
                              -PassThru -WindowStyle Hidden
        $Procs += $proc
        Write-Ok "node$i basladi (api: $($ApiBase + $i - 1))"
    }

    # -----------------------------------------------------------------------
    Write-Step "2/5" "Lider secimi bekleniyor (bootstrap ~10 sn)"
    # -----------------------------------------------------------------------
    $deadline = (Get-Date).AddSeconds(60)
    $elected = $false
    while ((Get-Date) -lt $deadline) {
        Start-Sleep -Milliseconds 500
        $hit = Select-String -Path (Join-Path $Work "node*\node.log") `
                             -Pattern "became leader" -SimpleMatch -ErrorAction SilentlyContinue
        if ($hit) { $elected = $true; break }
    }
    if (-not $elected) { Fail "60 sn icinde lider secilemedi" }

    $leaders = (Select-String -Path (Join-Path $Work "node*\node.log") `
                              -Pattern "became leader" -SimpleMatch `
                              -ErrorAction SilentlyContinue | Measure-Object).Count
    if ($leaders -ne 1) { Fail "birden fazla lider ($leaders) - split-brain!" }
    Write-Ok "tek lider secildi (quorum ile)"
    Start-Sleep -Seconds 3

    # Token: node acilista veri dizinine yazar.
    $tokenPath = Join-Path $Work "node1\data\zenith_token"
    $token = ""
    if (Test-Path $tokenPath) { $token = (Get-Content $tokenPath -Raw).Trim() }
    if ($token -eq "") {
        $m = Select-String -Path (Join-Path $Work "node1\node.log") -Pattern "token=(eyJ\S+)" |
             Select-Object -First 1
        if ($m) { $token = $m.Matches[0].Groups[1].Value }
    }
    if ($token -eq "") { Fail "token ne dosyadan ne logdan alinabildi" }
    $headers = @{ Authorization = "Bearer $token" }

    # -----------------------------------------------------------------------
    Write-Step "3/5" "$SizeMB MB dosya yukleniyor (node2 uzerinden)"
    # -----------------------------------------------------------------------
    $srcFile = Join-Path $Work "anilar.bin"
    $bytes = New-Object byte[] ($SizeMB * 1MB)
    (New-Object System.Random).NextBytes($bytes)
    [System.IO.File]::WriteAllBytes($srcFile, $bytes)

    $origHash = (Get-FileHash -Path $srcFile -Algorithm SHA256).Hash.ToLower()
    Write-Note "orijinal SHA-256: $($origHash.Substring(0,16))..."

    $uploadUrl = "http://127.0.0.1:$($ApiBase + 1)/v1/files/anilar.bin"
    try {
        $resp = Invoke-RestMethod -Uri $uploadUrl -Method Put -Headers $headers `
                                  -InFile $srcFile -ContentType "application/octet-stream" `
                                  -TimeoutSec 120
    } catch {
        Fail "yukleme basarisiz: $($_.Exception.Message)"
    }
    if ("$($resp.checksum)".ToLower() -ne $origHash) {
        Fail "sunucunun bildirdigi checksum uyusmuyor: $($resp.checksum)"
    }
    Write-Ok "yuklendi - RS(6,3) ile 9 parcaya bolundu (6 veri + 3 parity)"
    Start-Sleep -Seconds 4

    # Parcalari say.
    $shards = @{}
    for ($i = 1; $i -le 3; $i++) {
        $n = (Get-ChildItem -Path (Join-Path $Work "node$i") -Recurse -Filter "chunk.data" `
                            -ErrorAction SilentlyContinue | Measure-Object).Count
        $shards[$i] = $n
        Write-Note "node$i diskinde $n parca"
    }

    # -----------------------------------------------------------------------
    Write-Step "4/5" "Bir node OLDURULUYOR"
    # -----------------------------------------------------------------------
    # RS(6,3) tam 3 parca kaybina dayanir. Oldurulecek node en fazla 3 parca
    # tutmali; origin (node2, dosyayi yukleyen) uygunsa en carpici senaryo odur.
    if ($shards[2] -le 3) {
        $kill = 2
        $killDesc = "dosyayi yukleyen node2"
    } else {
        $kill = 1
        if ($shards[3] -lt $shards[$kill]) { $kill = 3 }
        $killDesc = "node$kill"
    }

    $lost = $shards[$kill]
    Stop-Process -Id $Procs[$kill - 1].Id -Force
    Start-Sleep -Seconds 2

    $surv = @()
    $alive = 0
    for ($i = 1; $i -le 3; $i++) {
        if ($i -ne $kill) { $surv += $i; $alive += $shards[$i] }
    }

    Write-Host "      $killDesc OLDU" -ForegroundColor Red
    Write-Host "      $lost parca yok oldu - kumede $alive/9 parca yasiyor" -ForegroundColor Yellow
    if ($alive -lt 6) { Fail "6'dan az parca kaldi - kurtarilamaz (beklenmedik dagilim)" }

    # -----------------------------------------------------------------------
    Write-Step "5/5" "Dosya kalan node'lardan indiriliyor (6 parca ile RS decode)"
    # -----------------------------------------------------------------------
    $failed = $false
    foreach ($i in $surv) {
        $out = Join-Path $Work "indirilen-node$i.bin"
        $url = "http://127.0.0.1:$($ApiBase + $i - 1)/v1/files/anilar.bin/download"
        try {
            Invoke-WebRequest -Uri $url -Headers $headers -OutFile $out -TimeoutSec 120 | Out-Null
        } catch {
            Write-Host "      node${i}: indirme basarisiz - $($_.Exception.Message)" -ForegroundColor Red
            $failed = $true
            continue
        }
        $h = (Get-FileHash -Path $out -Algorithm SHA256).Hash.ToLower()
        if ($h -eq $origHash) {
            Write-Ok "node${i}: dosya bit-perfect indirildi (SHA-256 birebir)"
        } else {
            # Buraya dusuluyorsa indirme BASARILI oldu ama veri bozuk - bu iki
            # ayri ariza; mesaj hangisi oldugunu net soylemeli.
            $size = (Get-Item $out).Length
            Write-Host "      node${i}: VERI BOZUK - indirme basarili ama hash farkli" -ForegroundColor Red
            Write-Host "         beklenen: $origHash" -ForegroundColor Red
            Write-Host "         gelen   : $h" -ForegroundColor Red
            Write-Host "         boyut   : $size bayt" -ForegroundColor Red
            $failed = $true
        }
    }
    if ($failed) { Fail "demo basarisiz" }

    Write-Host ""
    Write-Host "===============================================================" -ForegroundColor Green
    Write-Host "  BASARILI - cihaz oldu, dosya yasadi." -ForegroundColor Green
    Write-Host "  $lost parca kayboldu, kalan $alive parcadan $SizeMB MB dosya" -ForegroundColor Green
    Write-Host "  bit-perfect geri getirildi." -ForegroundColor Green
    Write-Host "===============================================================" -ForegroundColor Green
    Write-Host ""
}
finally {
    Stop-AllNodes
    Start-Sleep -Seconds 1
    if ($Work) {
        if ($Keep) {
            Write-Note "loglar birakildi: $Work"
        } else {
            try { Remove-Item -Recurse -Force $Work -ErrorAction SilentlyContinue } catch { }
        }
    }
}

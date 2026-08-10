<#
.SYNOPSIS
    Zenith olcek testi: N node calistir, olc, tabloyu uret.

.DESCRIPTION
    NOT: Bu dosya bilerek tamamen ASCII yazilmistir (bkz. windows-lab.ps1).

    Arastirma sorusu: cihaz sayisi arttikca sistem nerede zorlanmaya baslar?

    Betik ayni olcumu farkli node sayilariyla tekrarlar ve karsilastirmali bir
    tablo uretir. Olculen buyuklukler:

      1. Lider secim suresi (sn)   - node'lar acildiktan sonra ilk liderin
                                     secilmesine kadar gecen sure
      2. Lider kararliligi         - gozlem penceresinde kac secim turu ve kac
                                     lider degisimi oldu (ideal: 1 lider, 0 ek tur)
      3. Kume yakinsamasi          - kac node birbirini gordu (N olmali)
      4. Yazma gecikmesi (ms)      - KV yazma isteginin onaylanma suresi
                                     (p50 / p95 / max)
      5. Kaynak kullanimi          - node basina ortalama CPU ve RAM

    Kontrollu karsilastirma icin -AllVoters anahtari vardir: varsayilan olarak
    yalnizca birkac node oy kullanir (learner modeli); -AllVoters ile tum
    node'lar oy kullanir (eski davranis). Ayni N icin iki kosuyu karsilastirmak
    voter sinirinin ise yarayip yaramadigini gosterir.

    Tum node'lar TEK makinede farkli portlarda calisir. Bu, consensus ve CPU
    boyutunu olcer; gercek ag gecikmesini olcmez. Laboratuvarda ayni betik
    makine basina bir node ile de kullanilabilir (-Distributed notlarina bakin).

.PARAMETER Nodes
    Denenecek node sayilari. Ornek: -Nodes 3,5,10,20

.PARAMETER Voters
    Raft'ta oy kullanacak node sayisi (varsayilan 5). N bundan kucukse hepsi
    oy kullanir.

.PARAMETER AllVoters
    Kontrol grubu: TUM node'lar oy kullanir. Voter sinirinin etkisini olcmek
    icin ayni N ile bir de bu anahtarla kosun.

.PARAMETER Duration
    Lider secildikten sonra gozlem penceresi (saniye). Kararliligi olcer.

.PARAMETER Writes
    Yazma gecikmesi icin gonderilecek KV yazma sayisi.

.EXAMPLE
    # Hizli deneme
    .\scripts\scale-test.ps1 -Nodes 3

.EXAMPLE
    # Asil olcum
    .\scripts\scale-test.ps1 -Nodes 3,5,10,20

.EXAMPLE
    # Kontrollu karsilastirma (ayni N, iki farkli ayar)
    .\scripts\scale-test.ps1 -Nodes 10
    .\scripts\scale-test.ps1 -Nodes 10 -AllVoters
#>

[CmdletBinding()]
param(
    [int[]]$Nodes    = @(3, 5),
    [int]$Voters     = 5,
    [switch]$AllVoters,
    [int]$Repeat     = 1,
    [int]$Duration   = 30,
    [int]$Writes     = 50,
    [int]$LatencyMs  = 0,
    [int]$ApiBase    = 9300,
    [int]$CommBase   = 7300,
    [int]$DiscBase   = 5300,
    [string]$Binary  = "",
    [switch]$Keep
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$Secret   = "zenith-scale-test-secret-key-minimum-32-chars"

function Write-Head($t) { Write-Host ""; Write-Host "=== $t ===" -ForegroundColor Cyan }
function Write-Ok($t)   { Write-Host "  [OK]   $t" -ForegroundColor Green }
function Write-Bad($t)  { Write-Host "  [HATA] $t" -ForegroundColor Red }
function Write-Info($t) { Write-Host "  $t" -ForegroundColor Gray }

# ---------------------------------------------------------------------------
# Binary bul
# ---------------------------------------------------------------------------
function Test-BinaryFresh {
    param([string]$Path)
    # Binary kaynaktan eskiyse olcum sessizce yanlis olur: eski binary bilmedigi
    # config alanlarini (ornegin raft_voter) fark ettirmeden yok sayar, sonuc
    # da "ayar calismiyor" gibi gorunur. Bu tuzagi erken yakala.
    $bin = Get-Item $Path
    $newest = Get-ChildItem -Path (Join-Path $RepoRoot "crates") -Filter *.rs -Recurse -ErrorAction SilentlyContinue |
              Sort-Object LastWriteTime -Descending | Select-Object -First 1
    if ($newest -and $newest.LastWriteTime -gt $bin.LastWriteTime) {
        Write-Host ""
        Write-Host "  DIKKAT: binary kaynaktan ESKI." -ForegroundColor Yellow
        Write-Host ("          binary : {0}" -f $bin.LastWriteTime) -ForegroundColor Yellow
        Write-Host ("          kaynak : {0}  ({1})" -f $newest.LastWriteTime, $newest.Name) -ForegroundColor Yellow
        Write-Host "          Eski binary yeni config alanlarini sessizce yok sayar." -ForegroundColor Yellow
        Write-Host "          Once derleyin: cargo build --release -p zenith-node" -ForegroundColor Yellow
        Write-Host ""
    }
}

function Resolve-Binary {
    if ($Binary -ne "") {
        if (-not (Test-Path $Binary)) { throw "Binary bulunamadi: $Binary" }
        $p = (Resolve-Path $Binary).Path
        Test-BinaryFresh -Path $p
        return $p
    }
    $rel = Join-Path $RepoRoot "target\release\zenith-node.exe"
    $dbg = Join-Path $RepoRoot "target\debug\zenith-node.exe"
    if (Test-Path $rel) {
        Test-BinaryFresh -Path $rel
        return $rel
    }
    if (Test-Path $dbg) {
        Write-Host "  DIKKAT: debug binary kullaniliyor - olcumler release'e gore yavas." -ForegroundColor Yellow
        Write-Host "          Gercek olcum icin: cargo build --release -p zenith-node" -ForegroundColor Yellow
        Test-BinaryFresh -Path $dbg
        return $dbg
    }
    throw "zenith-node bulunamadi. Once derleyin: cargo build --release -p zenith-node"
}

# ---------------------------------------------------------------------------
# Tek bir kosu
# ---------------------------------------------------------------------------
function Invoke-ScaleRun {
    param([int]$N, [string]$Bin, [int]$RunIndex = 1)

    $voterCount = $Voters
    if ($AllVoters) { $voterCount = $N }
    if ($voterCount -gt $N) { $voterCount = $N }

    Write-Head "$N node kosuluyor (oy kullanan: $voterCount) - kosu $RunIndex/$Repeat"

    $work = Join-Path $env:TEMP ("zenith-scale-{0}-{1}" -f $N, (Get-Date -Format "HHmmss"))
    New-Item -ItemType Directory -Path $work -Force | Out-Null

    # --- Konfigurasyonlari yaz ---
    for ($i = 1; $i -le $N; $i++) {
        $dir = Join-Path $work "node$i"
        New-Item -ItemType Directory -Path $dir -Force | Out-Null

        $seeds = @()
        for ($j = 1; $j -le $N; $j++) {
            if ($j -eq $i) { continue }
            $seeds += ('"127.0.0.1:{0}"' -f ($CommBase + $j - 1))
        }
        $seedList = $seeds -join ", "
        $isVoter = "false"
        if ($i -le $voterCount) { $isVoter = "true" }

        $cfg = @"
jwt_secret = "$Secret"
node_name = "scale-node-$i"
api_port = $($ApiBase + $i - 1)
comm_port = $($CommBase + $i - 1)
discovery_port = $($DiscBase + $i - 1)
bind_addr = "127.0.0.1"
advertise_addr = "127.0.0.1"
drain_timeout_ms = 200
raft_voter = $isVoter
simulated_latency_ms = $LatencyMs
seed_peers = [$seedList]

[tls]
mode = "disabled"
"@
        Set-Content -Path (Join-Path $dir "node.toml") -Value $cfg -Encoding utf8
    }

    # --- Node'lari baslat ---
    $procs = @()
    $startTime = Get-Date
    for ($i = 1; $i -le $N; $i++) {
        $dir = Join-Path $work "node$i"
        $p = Start-Process -FilePath $Bin `
                           -ArgumentList "--config", "node.toml", "start" `
                           -WorkingDirectory $dir `
                           -RedirectStandardOutput (Join-Path $dir "node.log") `
                           -RedirectStandardError  (Join-Path $dir "node.err") `
                           -PassThru -WindowStyle Hidden
        $procs += $p
    }
    Write-Info "$N surec baslatildi"

    $result = [ordered]@{
        Run            = $RunIndex
        Nodes          = $N
        Voters         = $voterCount
        LatencyMs      = $LatencyMs
        ElectionSecs   = $null
        Elections      = 0
        LeaderChanges  = 0
        PeersSeen      = 0
        WriteP50ms     = $null
        WriteP95ms     = $null
        WriteMaxms     = $null
        WriteFails     = 0
        MsgPerSecTotal = $null
        MsgPerSecNode  = $null
        RamMbAvg       = $null
        Note           = ""
    }

    try {
        # --- 1. Lider secim suresi ---
        # Bootstrap grace 10 sn: node'lar peer beklerken secim ertelenir.
        $deadline = (Get-Date).AddSeconds(90)
        $leaderAt = $null
        while ((Get-Date) -lt $deadline) {
            Start-Sleep -Milliseconds 500
            $hit = Select-String -Path (Join-Path $work "node*\node.log") `
                                 -Pattern "became leader" -SimpleMatch -ErrorAction SilentlyContinue |
                   Select-Object -First 1
            if ($hit) { $leaderAt = Get-Date; break }
        }

        if ($leaderAt) {
            $result.ElectionSecs = [math]::Round(($leaderAt - $startTime).TotalSeconds, 1)
            Write-Ok ("lider secildi: {0} sn" -f $result.ElectionSecs)
        } else {
            Write-Bad "90 sn icinde lider secilemedi"
            $result.Note = "lider secilemedi"
            return [pscustomobject]$result
        }

        # --- 2. Gozlem penceresi: kararlilik ---
        Write-Info "$Duration sn gozlem penceresi..."
        Start-Sleep -Seconds $Duration

        $elections = (Select-String -Path (Join-Path $work "node*\node.log") `
                                    -Pattern "starting election" -SimpleMatch `
                                    -ErrorAction SilentlyContinue | Measure-Object).Count
        $leaders   = (Select-String -Path (Join-Path $work "node*\node.log") `
                                    -Pattern "became leader" -SimpleMatch `
                                    -ErrorAction SilentlyContinue | Measure-Object).Count
        $result.Elections     = $elections
        $result.LeaderChanges = $leaders
        if ($leaders -eq 1) {
            Write-Ok "tek lider, kararli ($elections secim turu)"
        } else {
            Write-Bad "$leaders kez lider secildi - kararsiz ($elections secim turu)"
        }

        # --- 3. Kume yakinsamasi ---
        $tokenPath = Join-Path $work "node1\data\zenith_token"
        $token = ""
        if (Test-Path $tokenPath) {
            $token = (Get-Content $tokenPath -Raw).Trim()
        } else {
            $m = Select-String -Path (Join-Path $work "node1\node.log") -Pattern "token=(eyJ\S+)" |
                 Select-Object -First 1
            if ($m) { $token = $m.Matches[0].Groups[1].Value }
        }
        if ($token -eq "") {
            Write-Bad "token alinamadi - yazma olcumu atlaniyor"
            $result.Note = "token yok"
            return [pscustomobject]$result
        }

        $headers = @{ Authorization = "Bearer $token" }
        $api = "http://127.0.0.1:$ApiBase"
        try {
            $cluster = Invoke-RestMethod -Uri "$api/v1/cluster" -Headers $headers -TimeoutSec 10
            $result.PeersSeen = [int]$cluster.alive_nodes
            if ($result.PeersSeen -eq $N) {
                Write-Ok ("kume yakinsadi: {0}/{1} node" -f $result.PeersSeen, $N)
            } else {
                Write-Bad ("kume eksik: {0}/{1} node goruyor" -f $result.PeersSeen, $N)
            }
        } catch {
            Write-Bad "cluster sorgusu basarisiz: $($_.Exception.Message)"
        }

        # --- 4. Yazma gecikmesi ---
        Write-Info "$Writes KV yazma olculuyor..."
        $lat = New-Object System.Collections.Generic.List[double]
        for ($k = 1; $k -le $Writes; $k++) {
            $key = "scale-$N-$k"
            $sw = [System.Diagnostics.Stopwatch]::StartNew()
            try {
                Invoke-RestMethod -Uri "$api/v1/kv/$key" -Method Put `
                                  -Headers $headers -Body "deger-$k" `
                                  -TimeoutSec 15 | Out-Null
                $sw.Stop()
                $lat.Add($sw.Elapsed.TotalMilliseconds)
            } catch {
                $sw.Stop()
                $result.WriteFails++
            }
        }
        if ($lat.Count -gt 0) {
            $sorted = $lat | Sort-Object
            $result.WriteP50ms = [math]::Round($sorted[[int]($sorted.Count * 0.50)], 1)
            $p95i = [int]($sorted.Count * 0.95)
            if ($p95i -ge $sorted.Count) { $p95i = $sorted.Count - 1 }
            $result.WriteP95ms = [math]::Round($sorted[$p95i], 1)
            $result.WriteMaxms = [math]::Round(($sorted | Select-Object -Last 1), 1)
            Write-Ok ("yazma p50={0}ms p95={1}ms (basarisiz: {2})" -f `
                      $result.WriteP50ms, $result.WriteP95ms, $result.WriteFails)
        } else {
            Write-Bad "hicbir yazma basarili olmadi"
        }

        # --- 5. Mesaj trafigi ---
        # Her node'un /metrics ucundan wire frame sayaci okunur (auth gerekmez).
        # Toplam frame / gecen sure = kume genelinde mesaj/sn.
        $elapsed = ((Get-Date) - $startTime).TotalSeconds
        $framesTotal = 0
        $sampled = 0
        for ($i = 1; $i -le $N; $i++) {
            $mUrl = "http://127.0.0.1:$($ApiBase + $i - 1)/metrics"
            try {
                $text = (Invoke-WebRequest -Uri $mUrl -TimeoutSec 5 -UseBasicParsing).Content
                $m = [regex]::Match($text, 'zenith_wire_frames_sent\{[^}]*\}\s+(\d+)')
                if ($m.Success) {
                    $framesTotal += [double]$m.Groups[1].Value
                    $sampled++
                }
            } catch { }
        }
        if ($sampled -gt 0 -and $elapsed -gt 0) {
            $result.MsgPerSecTotal = [math]::Round($framesTotal / $elapsed, 1)
            $result.MsgPerSecNode  = [math]::Round($framesTotal / $elapsed / $sampled, 1)
            Write-Ok ("mesaj trafigi: {0}/sn kume, {1}/sn node basina ({2}/{3} node okundu)" -f `
                      $result.MsgPerSecTotal, $result.MsgPerSecNode, $sampled, $N)
        } else {
            Write-Bad "mesaj sayaci okunamadi (binary eski olabilir)"
        }

        # --- 6. Kaynak kullanimi ---
        $alive = $procs | Where-Object { -not $_.HasExited }
        if ($alive) {
            $ramTotal = 0
            foreach ($p in $alive) {
                try {
                    $p.Refresh()
                    $ramTotal += $p.WorkingSet64
                } catch { }
            }
            $result.RamMbAvg = [math]::Round($ramTotal / $alive.Count / 1MB, 1)
            Write-Info ("node basina ortalama RAM: {0} MB" -f $result.RamMbAvg)
        }
        $died = ($procs | Where-Object { $_.HasExited } | Measure-Object).Count
        if ($died -gt 0) {
            Write-Bad "$died surec kendiliginden oldu"
            $result.Note = "$died surec oldu"
        }
    }
    finally {
        # --- Temizlik ---
        foreach ($p in $procs) {
            if (-not $p.HasExited) {
                try { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } catch { }
            }
        }
        Start-Sleep -Seconds 2
        if ($Keep) {
            Write-Info "loglar birakildi: $work"
        } else {
            try { Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue } catch { }
        }
    }

    return [pscustomobject]$result
}

# ---------------------------------------------------------------------------
# Ana akis
# ---------------------------------------------------------------------------
$bin = Resolve-Binary

Write-Head "Zenith olcek testi"
Write-Info "binary   : $bin"
Write-Info ("node sayilari: {0}" -f ($Nodes -join ", "))
if ($AllVoters) {
    Write-Info "mod      : TUM node'lar oy kullaniyor (kontrol grubu)"
} else {
    Write-Info "mod      : en fazla $Voters node oy kullaniyor (learner modeli)"
}
Write-Info "gozlem   : $Duration sn / kosu"
Write-Info "tekrar   : her ayar icin $Repeat kosu"

$results = @()
foreach ($n in $Nodes) {
    for ($r = 1; $r -le $Repeat; $r++) {
        $results += Invoke-ScaleRun -N $n -Bin $bin -RunIndex $r
    }
}

Write-Head "SONUCLAR"
$results | Format-Table -AutoSize `
    Run, Nodes, Voters, LatencyMs, ElectionSecs, Elections, LeaderChanges, PeersSeen,
    WriteP50ms, WriteP95ms, WriteFails, MsgPerSecTotal, MsgPerSecNode, RamMbAvg, Note

$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$mode = "learner"
if ($AllVoters) { $mode = "allvoters" }
$csv = Join-Path $RepoRoot ("scale-results-{0}-{1}.csv" -f $mode, $stamp)
$results | Export-Csv -Path $csv -NoTypeInformation -Encoding utf8
Write-Host ""
Write-Host "  CSV: $csv" -ForegroundColor Green
Write-Host ""
Write-Host "  Yorumlama:" -ForegroundColor Cyan
Write-Host "    ElectionSecs artiyorsa  -> lider secimi zorlaniyor"
Write-Host "    LeaderChanges > 1       -> kume kararsiz, lider oturmuyor"
Write-Host "    PeersSeen < Nodes       -> node'lar birbirini bulamiyor"
Write-Host "    WriteP95ms firliyorsa   -> quorum onayi gecikiyor"
Write-Host ""

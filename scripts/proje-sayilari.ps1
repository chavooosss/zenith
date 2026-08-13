# Projedeki sayilari OLCER - tamamen ASCII.
#
# Neden var: satir sayisi, crate sayisi ve test sayisi README'de, teknik
# raporda ve yarisma raporunda elle yaziliydi. Kod degistikce sayilar kaydi
# ve bir sure fazla gosterildi (sahte enterprise ayrimi silinince ~3000
# satir azaldi ama sayi guncellenmedi). Yarisma raporunda sisirilmis bir
# sayi, projenin geri kalanina duyulan guveni de goturur.
#
# Basvuru oncesi bir kez calistirin, ciktiyi belgelerdekiyle karsilastirin.

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

Write-Host ""
Write-Host "=== Zenith proje sayilari (olculen) ===" -ForegroundColor Cyan
Write-Host ""

# --- Rust satir sayisi (target ve .git haric) ---
$rs = Get-ChildItem -Path $root -Recurse -File -Filter *.rs -ErrorAction SilentlyContinue |
      Where-Object { $_.FullName -notlike "*\target\*" -and $_.FullName -notlike "*\.git\*" }
$lines = ($rs | Get-Content | Measure-Object -Line).Lines
Write-Host ("  Rust satiri   : {0}" -f $lines)
Write-Host ("  Rust dosyasi  : {0}" -f $rs.Count)

# --- Crate sayisi: cargo'nun kendi gorusu (crates/ dizin sayisi degil,
#     cunku bir crate baska dizinde olabilir) ---
Push-Location $root
try {
    $meta = cargo metadata --no-deps --format-version 1 2>$null | ConvertFrom-Json
    Write-Host ("  Crate sayisi  : {0}" -f $meta.packages.Count)
} finally {
    Pop-Location
}

# --- Test sayisi: gercekten kosturup gecen testleri say ---
Write-Host ""
Write-Host "  Testler kosturuluyor (birkac dakika surebilir)..." -ForegroundColor DarkGray
Push-Location $root
# PS 5.1'de native komutun stderr'i ErrorRecord'a sarilir ve
# ErrorActionPreference=Stop betigi dusurur. cargo derleme uyarilarini
# stderr'e yazdigi icin bu cagri sirasinda tercihi gevsetiyoruz; test
# sonuclari zaten stdout'ta.
$prevEap = $ErrorActionPreference
$ErrorActionPreference = "Continue"
try {
    $out = (cargo test --workspace | Out-String)
} finally {
    $ErrorActionPreference = $prevEap
    Pop-Location
}

$passed = 0
$failed = 0
foreach ($m in [regex]::Matches($out, "test result: \w+\. (\d+) passed; (\d+) failed")) {
    $passed += [int]$m.Groups[1].Value
    $failed += [int]$m.Groups[2].Value
}
Write-Host ("  Gecen test    : {0}" -f $passed)
if ($failed -gt 0) {
    Write-Host ("  KALAN TEST    : {0}  <-- once bunu duzeltin" -f $failed) -ForegroundColor Red
}

Write-Host ""
Write-Host "  Bu sayilarin gectigi yerler:" -ForegroundColor DarkGray
Write-Host "    README.md, README.tr.md" -ForegroundColor DarkGray
Write-Host "    docs/teknik-rapor.md" -ForegroundColor DarkGray
Write-Host "    docs/tubitak-2204a-proje-raporu.md" -ForegroundColor DarkGray
Write-Host ""

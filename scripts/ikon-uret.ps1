# Zenith uygulama ikonunu uretir - tamamen ASCII.
#
# Isaret panelin logosuyla ayni: bir cember uzerinde 9 nokta; 8'i dolu,
# tepedeki bos. RS(6,3) metaforu - 9 parca, biri kayip, dosya yine de yasar.
#
# Cikti: crates/zenith-node/assets/zenith.ico (16/32/48/64/128/256)
# build.rs bunu Windows exe'sine gomer.

$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Drawing

$root = Split-Path -Parent $PSScriptRoot
$outDir = Join-Path $root "crates\zenith-node\assets"
New-Item -ItemType Directory -Path $outDir -Force | Out-Null
$outIco = Join-Path $outDir "zenith.ico"

# Panelin vurgu rengi (koyu tema): oklch(76% 0.095 210) karsiligi.
$accent = [System.Drawing.Color]::FromArgb(255, 86, 200, 224)

# Panel logosundaki konumlar (viewBox 0 0 40 40).
$dots = @(
  @{x=28.36; y=10.04}, @{x=32.80; y=17.74}, @{x=31.26; y=26.50},
  @{x=24.45; y=32.22}, @{x=15.55; y=32.22}, @{x=8.74;  y=26.50},
  @{x=7.20;  y=17.74}, @{x=11.64; y=10.04}
)
$hollow = @{x=20.0; y=7.0}

function New-Mark([int]$size) {
  $bmp = New-Object System.Drawing.Bitmap($size, $size, [System.Drawing.Imaging.PixelFormat]::Format32bppArgb)
  $g = [System.Drawing.Graphics]::FromImage($bmp)
  $g.SmoothingMode = [System.Drawing.Drawing2D.SmoothingMode]::AntiAlias
  $g.Clear([System.Drawing.Color]::Transparent)

  $s = $size / 40.0          # viewBox -> piksel olcegi
  $r = 3.2 * $s              # dolu nokta yaricapi
  $brush = New-Object System.Drawing.SolidBrush($accent)

  foreach ($d in $dots) {
    $cx = $d.x * $s; $cy = $d.y * $s
    $g.FillEllipse($brush, [float]($cx - $r), [float]($cy - $r), [float]($r * 2), [float]($r * 2))
  }

  # Tepedeki bos halka - "kayip parca".
  $rh = 3.1 * $s
  $penW = [Math]::Max(1.0, 1.7 * $s)
  $pen = New-Object System.Drawing.Pen($accent, [float]$penW)
  # Kucuk boyutlarda halka lekeye donusuyor; orada da dolu ciziyoruz ki
  # 16x16'da isaret okunakli kalsin.
  if ($size -ge 32) {
    $g.DrawEllipse($pen, [float]($hollow.x * $s - $rh), [float]($hollow.y * $s - $rh), [float]($rh * 2), [float]($rh * 2))
  } else {
    $faint = New-Object System.Drawing.SolidBrush([System.Drawing.Color]::FromArgb(150, $accent.R, $accent.G, $accent.B))
    $g.FillEllipse($faint, [float]($hollow.x * $s - $rh), [float]($hollow.y * $s - $rh), [float]($rh * 2), [float]($rh * 2))
    $faint.Dispose()
  }

  $pen.Dispose(); $brush.Dispose(); $g.Dispose()
  return $bmp
}

# --- PNG'leri uret ---
$sizes = @(16, 32, 48, 64, 128, 256)
$pngs = @()
foreach ($sz in $sizes) {
  $bmp = New-Mark $sz
  $ms = New-Object System.IO.MemoryStream
  $bmp.Save($ms, [System.Drawing.Imaging.ImageFormat]::Png)
  $pngs += ,@{ size = $sz; bytes = $ms.ToArray() }
  $ms.Dispose(); $bmp.Dispose()
}

# --- ICO kabini yaz ---
# ICONDIR(6) + ICONDIRENTRY(16 * N) + PNG verileri.
$fs = [System.IO.File]::Create($outIco)
$bw = New-Object System.IO.BinaryWriter($fs)
try {
  $bw.Write([UInt16]0)                 # reserved
  $bw.Write([UInt16]1)                 # tip: ikon
  $bw.Write([UInt16]$pngs.Count)

  $offset = 6 + (16 * $pngs.Count)
  foreach ($p in $pngs) {
    # 256 piksel 0 olarak yazilir (tek bayt sinirlamasi).
    $dim = if ($p.size -ge 256) { 0 } else { $p.size }
    $bw.Write([Byte]$dim)              # genislik
    $bw.Write([Byte]$dim)              # yukseklik
    $bw.Write([Byte]0)                 # palet yok
    $bw.Write([Byte]0)                 # reserved
    $bw.Write([UInt16]1)               # duzlem
    $bw.Write([UInt16]32)              # bit/piksel
    $bw.Write([UInt32]$p.bytes.Length)
    $bw.Write([UInt32]$offset)
    $offset += $p.bytes.Length
  }
  foreach ($p in $pngs) { $bw.Write($p.bytes) }
} finally {
  $bw.Dispose(); $fs.Dispose()
}

$kb = [math]::Round((Get-Item $outIco).Length / 1KB, 1)
Write-Host "ikon uretildi: $outIco ($kb KB, $($sizes -join '/') px)"

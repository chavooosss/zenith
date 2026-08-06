<#
.SYNOPSIS
    Zenith laboratuvar testi icin Windows hazirlik ve tanilama betigi.

.DESCRIPTION
    NOT: Bu dosya bilerek tamamen ASCII yazilmistir. PowerShell 5.1, BOM'suz
    UTF-8 dosyalari sistem kod sayfasiyla okur; Turkce karakterler ve uzun
    tire gibi isaretler o durumda tirnak isaretine donusup betigi bozar.
    Laboratuvar makinelerinin PowerShell surumu bilinmediginden ASCII sart.

    Universite/kurum laboratuvarlarinda Zenith'i cok makineli test ederken en
    sik karsilasilan engel Windows Guvenlik Duvari'dir: gelen baglantilar
    varsayilan olarak engellendiginden node'lar birbirini hic bulamaz ve
    hicbir hata mesaji gorunmez - sadece "peer yok" durumu surer.

    Bu betik uc kipte calisir:

      -Check            Hicbir seyi DEGISTIRMEZ. Yalnizca teshis koyar:
                        portlar dinleniyor mu, guvenlik duvari kurallari
                        var mi, karsi makineye erisilebiliyor mu.

      -AllowFirewall    Gerekli gelen baglanti kurallarini ekler.
                        YONETICI yetkisi gerekir.

      -RemoveFirewall   Eklenen kurallari siler (test sonrasi temizlik).
                        YONETICI yetkisi gerekir.

    Test gununden ONCE iki makinede -Check ile deneyin. Sorun varsa test
    gunu degil, o gun cozersiniz.

.PARAMETER Peer
    -Check kipinde erisim denenecek karsi makinenin IP adresi.

.EXAMPLE
    # 1) Teshis (yonetici gerekmez)
    .\scripts\windows-lab.ps1 -Check -Peer 192.168.1.42

.EXAMPLE
    # 2) Kurallari ekle (yonetici PowerShell'de)
    .\scripts\windows-lab.ps1 -AllowFirewall

.EXAMPLE
    # 3) Test bitti, temizle (yonetici PowerShell'de)
    .\scripts\windows-lab.ps1 -RemoveFirewall
#>

[CmdletBinding()]
param(
    [switch]$Check,
    [switch]$AllowFirewall,
    [switch]$RemoveFirewall,
    [string]$Peer,
    [int]$CommPort      = 7000,
    [int]$ApiPort       = 8080,
    [int]$DiscoveryPort = 5005
)

$RulePrefix = "Zenith Lab Test"

function Write-Head($text) {
    Write-Host ""
    Write-Host "=== $text ===" -ForegroundColor Cyan
}

function Write-Ok($text)    { Write-Host "  [OK]     $text" -ForegroundColor Green }
function Write-Bad($text)   { Write-Host "  [HATA]   $text" -ForegroundColor Red }
function Write-Note($text)  { Write-Host "  [DIKKAT] $text" -ForegroundColor Yellow }

function Test-Admin {
    $id = [Security.Principal.WindowsIdentity]::GetCurrent()
    $principal = New-Object Security.Principal.WindowsPrincipal($id)
    return $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
}

# ---------------------------------------------------------------------------
# TESHIS
# ---------------------------------------------------------------------------
function Invoke-Check {
    Write-Head "Zenith laboratuvar teshisi"
    Write-Host "  Makine: $env:COMPUTERNAME"

    # --- Yerel IP adresleri ---
    Write-Head "1. Bu makinenin ag adresleri"
    $addrs = Get-NetIPAddress -AddressFamily IPv4 |
        Where-Object { $_.IPAddress -notlike "127.*" -and $_.IPAddress -notlike "169.254.*" }
    if ($addrs) {
        foreach ($a in $addrs) {
            Write-Host ("    {0}  ({1})" -f $a.IPAddress, $a.InterfaceAlias)
        }
        Write-Note "Diger makinelere bu adreslerden birini verin (seed_peers / advertise_addr)."
    } else {
        Write-Bad "Kullanilabilir IPv4 adresi bulunamadi."
    }

    # --- Guvenlik duvari profilleri ---
    Write-Head "2. Guvenlik duvari durumu"
    foreach ($p in Get-NetFirewallProfile) {
        if ($p.Enabled) {
            Write-Host ("    {0,-8} acik   (gelen varsayilan: {1})" -f $p.Name, $p.DefaultInboundAction)
        } else {
            Write-Host ("    {0,-8} kapali" -f $p.Name)
        }
    }
    $prof = Get-NetConnectionProfile | Select-Object -First 1
    if ($prof) {
        Write-Host ("    Aktif ag kategorisi: {0}" -f $prof.NetworkCategory)
        if ($prof.NetworkCategory -eq "Public") {
            Write-Note "Ag 'Public' olarak isaretli - bu profilde kurallar en katidir."
        }
    }

    # --- Zenith kurallari var mi ---
    Write-Head "3. Zenith guvenlik duvari kurallari"
    $rules = Get-NetFirewallRule -DisplayName "$RulePrefix*" -ErrorAction SilentlyContinue
    if ($rules) {
        foreach ($r in $rules) {
            Write-Ok ("{0}  (etkin: {1})" -f $r.DisplayName, $r.Enabled)
        }
    } else {
        Write-Bad "Kural yok. Node'lar birbirini BULAMAZ."
        Write-Host "           Cozum: yonetici PowerShell'de -AllowFirewall calistirin."
    }

    # --- Portlar dinleniyor mu ---
    Write-Head "4. Portlar dinleniyor mu (Zenith calisiyorsa)"
    foreach ($port in @($CommPort, $ApiPort)) {
        $l = Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue
        if ($l) {
            Write-Ok "TCP $port dinleniyor"
        } else {
            Write-Host "  [ -  ]   TCP $port dinlenmiyor (node kapali olabilir)"
        }
    }
    $udp = Get-NetUDPEndpoint -LocalPort $DiscoveryPort -ErrorAction SilentlyContinue
    if ($udp) {
        Write-Ok "UDP $DiscoveryPort dinleniyor"
    } else {
        Write-Host "  [ -  ]   UDP $DiscoveryPort dinlenmiyor (node kapali olabilir)"
    }

    # --- Karsi makineye erisim ---
    Write-Head "5. Karsi makineye erisim"
    if ($Peer) {
        Write-Host "  Hedef: $Peer"
        $ping = Test-Connection -ComputerName $Peer -Count 2 -Quiet -ErrorAction SilentlyContinue
        if ($ping) {
            Write-Ok "ping yanit veriyor"
        } else {
            Write-Note "ping yanit vermiyor (ICMP kapali olabilir, tek basina sorun degil)"
        }

        foreach ($port in @($CommPort, $ApiPort)) {
            $r = Test-NetConnection -ComputerName $Peer -Port $port -WarningAction SilentlyContinue
            if ($r.TcpTestSucceeded) {
                Write-Ok ("TCP {0}:{1} ACIK" -f $Peer, $port)
            } else {
                Write-Bad ("TCP {0}:{1} kapali/engelli" -f $Peer, $port)
                Write-Host "           Karsi makinede Zenith calisiyor mu, -AllowFirewall yapildi mi?"
            }
        }
    } else {
        Write-Host "    Atlandi. Denemek icin: -Check -Peer KARSI_MAKINE_IP"
    }

    Write-Head "Ozet"
    Write-Host "  Iki makinede de 3. adim [OK] ve 5. adim [OK] ise test icin hazirsiniz."
    Write-Host ""
}

# ---------------------------------------------------------------------------
# KURAL EKLEME
# ---------------------------------------------------------------------------
function Invoke-AllowFirewall {
    if (-not (Test-Admin)) {
        Write-Bad "Bu kip YONETICI yetkisi gerektirir."
        Write-Host "  PowerShell'i 'Yonetici olarak calistir' ile acip tekrar deneyin."
        Write-Host ""
        Write-Host "  Yonetici yetkiniz yoksa laboratuvar sorumlusundan bu betigi"
        Write-Host "  calistirmasini isteyin. Yaptigi tek sey su portlari gelen"
        Write-Host "  baglantilara acmak:"
        Write-Host "    TCP $CommPort, UDP $CommPort, TCP $ApiPort, UDP $DiscoveryPort"
        Write-Host "  Tamami -RemoveFirewall ile geri alinabilir."
        exit 1
    }

    Write-Head "Guvenlik duvari kurallari ekleniyor"
    Write-Note "Bu kurallar YALNIZCA gelen baglantilari acar."
    Write-Note "Tamami -RemoveFirewall ile geri alinabilir."

    $specs = @(
        @{ Name = "$RulePrefix - Comm (TCP)";      Proto = "TCP"; Port = $CommPort },
        @{ Name = "$RulePrefix - Comm (UDP/QUIC)"; Proto = "UDP"; Port = $CommPort },
        @{ Name = "$RulePrefix - API (TCP)";       Proto = "TCP"; Port = $ApiPort },
        @{ Name = "$RulePrefix - Discovery (UDP)"; Proto = "UDP"; Port = $DiscoveryPort }
    )

    foreach ($s in $specs) {
        $existing = Get-NetFirewallRule -DisplayName $s.Name -ErrorAction SilentlyContinue
        if ($existing) {
            Write-Ok "$($s.Name) zaten var"
            continue
        }
        try {
            New-NetFirewallRule -DisplayName $s.Name `
                                -Direction Inbound `
                                -Action Allow `
                                -Protocol $s.Proto `
                                -LocalPort $s.Port `
                                -Profile Any `
                                -ErrorAction Stop | Out-Null
            Write-Ok ("{0} eklendi ({1}/{2})" -f $s.Name, $s.Proto, $s.Port)
        } catch {
            Write-Bad ("{0} eklenemedi: {1}" -f $s.Name, $_.Exception.Message)
        }
    }

    Write-Host ""
    Write-Host "  Test bittiginde temizlemek icin:"
    Write-Host "    .\scripts\windows-lab.ps1 -RemoveFirewall"
    Write-Host ""
}

# ---------------------------------------------------------------------------
# KURAL SILME
# ---------------------------------------------------------------------------
function Invoke-RemoveFirewall {
    if (-not (Test-Admin)) {
        Write-Bad "Bu kip YONETICI yetkisi gerektirir."
        exit 1
    }

    Write-Head "Zenith guvenlik duvari kurallari siliniyor"
    $rules = Get-NetFirewallRule -DisplayName "$RulePrefix*" -ErrorAction SilentlyContinue
    if (-not $rules) {
        Write-Host "  Silinecek kural yok."
        Write-Host ""
        return
    }
    foreach ($r in $rules) {
        try {
            Remove-NetFirewallRule -DisplayName $r.DisplayName -ErrorAction Stop
            Write-Ok "$($r.DisplayName) silindi"
        } catch {
            Write-Bad ("{0} silinemedi: {1}" -f $r.DisplayName, $_.Exception.Message)
        }
    }
    Write-Host ""
    Write-Host "  Makine test oncesi haline dondu." -ForegroundColor Green
    Write-Host ""
}

# ---------------------------------------------------------------------------
if ($AllowFirewall) {
    Invoke-AllowFirewall
} elseif ($RemoveFirewall) {
    Invoke-RemoveFirewall
} elseif ($Check) {
    Invoke-Check
} else {
    Write-Host ""
    Write-Host "Kullanim:" -ForegroundColor Cyan
    Write-Host "  .\scripts\windows-lab.ps1 -Check -Peer IP    Teshis (degisiklik yapmaz)"
    Write-Host "  .\scripts\windows-lab.ps1 -AllowFirewall     Portlari ac (yonetici)"
    Write-Host "  .\scripts\windows-lab.ps1 -RemoveFirewall    Temizle (yonetici)"
    Write-Host ""
    Write-Host "Test gununden ONCE iki makinede -Check calistirin." -ForegroundColor Yellow
    Write-Host ""
}

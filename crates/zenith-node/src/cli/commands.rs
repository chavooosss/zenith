//! CLI command implementations.

use std::path::Path;
use std::sync::Arc;

use anyhow::Context as _;
use tracing::info;
use zenith_infra::bootstrap;

use crate::context::NodeContext;
use crate::orchestrator::{decide_api_transport, NodeOrchestrator};

use super::repl;

/// Node ID'yi diske kaydeder / diskten okur.
/// İlk boot'ta yeni ID oluşturulur ve kaydedilir.
/// Sonraki boot'larda aynı ID kullanılır.
fn persist_node_id(config: &mut zenith_infra::NodeConfig) {
    let id_path = config.raft_dir().join("node-id");

    // Dizin yoksa oluştur.
    if let Some(parent) = id_path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }

    // Önce diskten oku.
    if let Ok(contents) = std::fs::read_to_string(&id_path) {
        if let Ok(id) = contents.trim().parse::<zenith_core::NodeId>() {
            info!(%id, "persistent node-id diskten okundu");
            config.node_id = id;
            return;
        }
    }

    // Yoksa mevcut ID'yi kaydet.
    let id = config.node_id;
    if let Err(e) = std::fs::write(&id_path, id.to_string()) {
        tracing::warn!(error = %e, "node-id diske yazılamadı");
    } else {
        info!(%id, "yeni node-id diske kaydedildi");
    }
}

/// Yapılandırma yoksa güvenli varsayılanlarla oluşturur.
///
/// Amaç: exe'ye çift tıklayan biri hiçbir dosya hazırlamadan çalışan bir
/// node elde etsin. Dosya diske yazılır ki kullanıcı sonradan düzenleyebilsin
/// (ve node kimliği ile secret kalıcı olsun).
///
/// `bind_addr` bilerek 127.0.0.1: ilk çalıştırma yönetim API'sini yerel ağa
/// AÇMAMALI. Kümeyi büyütmek isteyen dosyadaki açıklamayı okuyup değiştirir.
fn ensure_config(path: &Path) -> anyhow::Result<bool> {
    if path.exists() {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("config dizini oluşturulamadı: {}", parent.display()))?;
    }

    // Makine adı varsa onu kullan — kümede node'ları ayırt etmeyi kolaylaştırır.
    let host = std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .unwrap_or_default();
    let host = host.trim().to_lowercase();
    let name = if host.is_empty() {
        format!("zenith-{}", &zenith_core::NodeId::new().to_string()[..8])
    } else {
        host.chars()
            .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
            .collect()
    };

    // Auth varsayılan olarak AÇIK — secret üretiliyor.
    let secret = format!(
        "{}{}",
        zenith_core::NodeId::new(),
        zenith_core::NodeId::new()
    )
    .replace('-', "");

    let body = format!(
        r#"# Zenith node yapilandirmasi - ilk calistirmada otomatik olusturuldu.
#
# Bu dosyayi duzenleyip node'u yeniden baslatabilirsiniz.

node_name = "{name}"

# Yonetim API'si (panel bu portta): http://127.0.0.1:8080/dashboard
api_port = 8080
# Node'lar arasi trafik.
comm_port = 7000
# Ayni agdaki node'lari otomatik bulma.
discovery_port = 5005

# YEREL: yalnizca bu makineden erisilir.
# Baska makinelerin katilmasini istiyorsaniz "0.0.0.0" yapin. O zaman
# yonetim API'si otomatik olarak HTTPS'e gecer (panel adresi de
# https:// olur) ve sertifikasini asagidaki jwt_secret'tan uretir:
# secret'i bilmeyen ne baglanabilir ne de sunucuyu dogrulayabilir.
# Tarayici sertifikayi taniyan bir otorite bulamayacagi icin bir kez
# guvenlik uyarisi gosterir — beklenen durumdur.
bind_addr = "127.0.0.1"

# Kalici veri (parcalar, raft durumu, KV, dosya metadata).
data_dir = "data"

# API kimlik dogrulama anahtari. Ayni kumedeki TUM node'larda AYNI olmali.
jwt_secret = "{secret}"

# Baska node'lara baglanmak icin: seed_peers = ["192.168.1.50:7000"]
seed_peers = []

[tls]
# Tek makinede gerek yok. Gercek aga acarken "dev" ya da "strict" yapin.
mode = "disabled"
"#
    );

    std::fs::write(path, body).with_context(|| format!("config yazilamadi: {}", path.display()))?;
    Ok(true)
}

/// Panelin bu makineden açılabileceği adres.
///
/// İki incelik var:
///
/// - `bind_addr` `0.0.0.0` olabilir. Node her arayüzü dinler ama o adrese
///   tarayıcıdan *bağlanılamaz*; yerel erişim için loopback göstermek gerekir.
///   (Eskiden konsola olduğu gibi `http://0.0.0.0:9081` yazılıyordu.)
/// - Node dış arayüze açıkken API TLS ile dinler, şema `https` olur.
fn dashboard_url(config: &zenith_infra::NodeConfig) -> String {
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

    let scheme = decide_api_transport(config.bind_addr, config.jwt_secret.is_some()).scheme();
    let host = if config.bind_addr.is_unspecified() {
        match config.bind_addr {
            IpAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
            IpAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
        }
    } else {
        config.bind_addr
    };
    // SocketAddr biçimlendirmesi IPv6'yı köşeli parantez içine alır.
    let addr = SocketAddr::new(host, config.api_port);
    format!("{scheme}://{addr}/dashboard")
}

/// Panelin adresini varsayılan tarayıcıda açar.
///
/// API'nin dinlemeye başlamasını bekler (port açılana kadar), sonra açar.
/// Beklemezsek tarayıcı "bağlanılamadı" sayfasına düşer.
fn spawn_dashboard_opener(api_addr: std::net::SocketAddr, url: String) {
    tokio::spawn(async move {
        // En fazla ~20 sn bekle; node acilisi (bootstrap grace) surebilir.
        for _ in 0..100 {
            if tokio::net::TcpStream::connect(api_addr).await.is_ok() {
                open_url(&url);
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        tracing::warn!(%url, "panel acilamadi — API zamaninda dinlemeye baslamadi");
    });
}

fn open_url(url: &str) {
    #[cfg(target_os = "windows")]
    let r = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .spawn();
    #[cfg(target_os = "macos")]
    let r = std::process::Command::new("open").arg(url).spawn();
    #[cfg(all(unix, not(target_os = "macos")))]
    let r = std::process::Command::new("xdg-open").arg(url).spawn();

    match r {
        Ok(_) => info!(%url, "panel tarayicida acildi"),
        // Tarayici acilamamasi calismayi engellemez; adres yine de yazili.
        Err(e) => tracing::warn!(error = %e, %url, "tarayici acilamadi — adresi elle acin"),
    }
}

pub async fn run_start(config_path: &Path, repl: bool, open: bool) -> anyhow::Result<()> {
    let created = ensure_config(config_path)?;

    let mut config = bootstrap(config_path).await?;
    persist_node_id(&mut config);

    let api_addr = config.api_addr();
    let url = dashboard_url(&config);
    let secure = url.starts_with("https://");
    println!();
    if created {
        println!("  Yapilandirma olusturuldu: {}", config_path.display());
    }
    println!("  Zenith calisiyor.");
    println!("  Panel:  {url}");
    if secure {
        // Sertifika grid secret'indan uretiliyor, dolayisiyla hicbir
        // resmi otorite imzalamiyor. Tarayici bunu "guvenli degil" diye
        // gosterir; kullanici beklemiyorsa saldiri sanip vazgecebilir.
        // ASCII: Windows konsolu UTF-8 degil, tire/kesme gibi karakterler
        // bozuk goruntuleniyor.
        println!("          (Tarayici sertifika uyarisi gosterecek. Beklenen durum:");
        println!("           sertifika sizin jwt_secret'inizdan uretildi.)");
    }
    println!("  Durdurmak icin: Ctrl+C");
    println!();

    if open {
        spawn_dashboard_opener(api_addr, url);
    }
    let ctx = NodeContext::new(config);
    let orchestrator = NodeOrchestrator::new(Arc::clone(&ctx));

    if repl {
        let node = orchestrator.context();
        let orch = orchestrator.run();
        tokio::select! {
            res = orch => res.context("orchestrator exited with error"),
            res = repl::run(node) => res.context("repl exited with error"),
        }
    } else {
        orchestrator
            .run()
            .await
            .context("orchestrator exited with error")
    }
}

pub async fn run_status(config_path: &Path) -> anyhow::Result<()> {
    let config = bootstrap(config_path).await?;
    let ctx = NodeContext::new(config);
    print_status(&ctx);
    Ok(())
}

fn print_status(ctx: &NodeContext) {
    let info = ctx.node_info();
    let health = ctx.health();
    info!(
        node_id = %info.id,
        name = %info.name,
        listen = %info.listen_addr,
        api_port = info.api_port,
        discovery = %ctx.config().discovery_addr(),
        state = ?health.state,
        ready = health.ready,
        uptime_secs = health.uptime_secs,
        "node status"
    );
    println!("node_id:       {}", info.id);
    println!("name:          {}", info.name);
    println!("listen:        {}", info.listen_addr);
    println!("api:           {}", ctx.config().api_addr());
    println!("discovery:     {}", ctx.config().discovery_addr());
    println!("state:         {:?}", health.state);
    println!("ready:         {}", health.ready);
}

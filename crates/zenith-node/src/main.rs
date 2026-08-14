use anyhow::Context as _;
use clap::Parser;
use zenith_node::cli::Cli;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Masaüstünden çift tıklandıysa arkadaki konsol penceresini gizle.
    // Terminalden çalıştırıldıysa dokunulmaz (çıktı görünmeye devam eder).
    if zenith_node::console::hide_if_launched_from_explorer() {
        // Pencere gizlendi: log ekrana yazılsa da kimse göremez. Sorun
        // çıktığında elde iz kalsın diye dosyaya da yazıyoruz. Bu değeri
        // logging kurulumundan ÖNCE ayarlamak gerekiyor.
        if std::env::var_os("ZENITH_LOG_FILE").is_none() {
            std::env::set_var("ZENITH_LOG_FILE", "zenith.log");
        }
    }

    Cli::parse().run().await.context("zenith-node failed")
}

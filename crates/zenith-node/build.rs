//! Windows'ta exe'ye uygulama ikonunu ve sürüm bilgisini gömer.
//!
//! İkon `assets/zenith.ico` — `scripts/ikon-uret.ps1` ile üretiliyor ve
//! paneldeki işaretin aynısı (çember üzerinde 9 nokta, tepedeki boş).
//!
//! Windows dışında hiçbir şey yapmaz.

fn main() {
    println!("cargo:rerun-if-changed=assets/zenith.ico");

    #[cfg(windows)]
    {
        let mut res = winresource::WindowsResource::new();
        res.set_icon("assets/zenith.ico");
        res.set("ProductName", "Zenith");
        res.set(
            "FileDescription",
            "Zenith - dagitik hesaplama ve depolama havuzu",
        );
        res.set("CompanyName", "Zenith");

        // Kaynak derleyicisi (rc.exe / llvm-rc) yoksa DERLEMEYİ DÜŞÜRME.
        // İkon kozmetik; onun yüzünden projenin derlenememesi kabul edilemez.
        if let Err(e) = res.compile() {
            println!("cargo:warning=ikon gomulemedi ({e}) - exe ikonsuz derlendi");
        }
    }
}

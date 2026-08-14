//! Zenith Grid OS — command-line client.
//!
//! ```
//! zenith submit "sha256 hello world" --priority high
//! zenith status <task-id>
//! zenith tasks
//! zenith cluster
//! zenith functions
//! zenith metrics
//! ```

use clap::{Parser, Subcommand};
use std::io::Read;
use std::process;
use std::sync::OnceLock;

/// Zenith Grid OS — distributed computing CLI
#[derive(Parser)]
#[command(name = "zenith", version, about = "Zenith Grid OS command-line client")]
struct Cli {
    /// Node API address
    #[arg(short, long, default_value = "http://localhost:9081", global = true)]
    node: String,

    /// JWT auth token (Bearer)
    #[arg(long, global = true, env = "ZENITH_TOKEN")]
    token: Option<String>,

    /// Grid secret (node config'indeki jwt_secret) — https sunucusunu doğrulamak için
    #[arg(long, global = true, env = "ZENITH_GRID_SECRET")]
    grid_secret: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Submit a task to the cluster
    Submit {
        /// Task command (e.g. "sha256 hello world")
        command: String,
        /// Priority: low, normal, high, critical
        #[arg(short, long, default_value = "normal")]
        priority: String,
        /// Timeout in milliseconds (0 = default 30s)
        #[arg(short, long, default_value = "0")]
        timeout: u64,
        /// Wait for completion and show result
        #[arg(short, long)]
        wait: bool,
    },
    /// Check status of a task
    Status {
        /// Task ID
        task_id: String,
    },
    /// List all local tasks
    Tasks,
    /// Show cluster-wide task state (CRDT view)
    Grid,
    /// Show cluster node status
    Cluster,
    /// List available compute functions
    Functions,
    /// Show Prometheus metrics
    Metrics,
    /// Check node health
    Health,
    /// Run a multi-step pipeline (output chains to next input)
    Pipeline {
        /// Steps: "sha256 hello" "base64" "len"
        steps: Vec<String>,
    },
    /// Upload a file to the grid (erasure-coded + replicated)
    Upload {
        /// File path to upload
        file: String,
    },
    /// Download a file from the grid by chunk key
    Download {
        /// Chunk key (content hash)
        key: String,
        /// Output file path (default: stdout)
        output: Option<String>,
    },
}

fn main() {
    let cli = Cli::parse();
    let node = cli.node.trim_end_matches('/');
    let token = cli.token.as_deref();

    match build_agent(cli.grid_secret.as_deref()) {
        Ok(agent) => {
            let _ = AGENT.set(agent);
        }
        Err(e) => {
            eprintln!("error: {e}");
            process::exit(1);
        }
    }

    // Grid sertifikasını hiçbir resmi otorite imzalamaz; secret olmadan
    // doğrulama "UnknownIssuer" ile düşer ve bu mesaj nedenini söylemez.
    if node.starts_with("https://") && cli.grid_secret.is_none() {
        eprintln!(
            "not: sunucu sertifikasi grid secret'inizdan uretilir. Dogrulama icin \
             --grid-secret verin (ya da ZENITH_GRID_SECRET)."
        );
    }

    let result = match cli.command {
        Commands::Submit {
            command,
            priority,
            timeout,
            wait,
        } => cmd_submit(node, &command, &priority, timeout, wait, token),
        Commands::Status { task_id } => cmd_status(node, &task_id, token),
        Commands::Tasks => cmd_tasks(node, token),
        Commands::Grid => cmd_grid(node, token),
        Commands::Cluster => cmd_cluster(node, token),
        Commands::Functions => cmd_functions(node, token),
        Commands::Metrics => cmd_metrics(node),
        Commands::Health => cmd_health(node),
        Commands::Pipeline { steps } => cmd_pipeline(node, &steps, token),
        Commands::Upload { file } => cmd_upload(node, &file, token),
        Commands::Download { key, output } => cmd_download(node, &key, output.as_deref(), token),
    };

    if let Err(e) = result {
        eprintln!("error: {e}");
        process::exit(1);
    }
}

// ---------------------------------------------------------------------------
// HTTP istemcisi
// ---------------------------------------------------------------------------

/// Tüm isteklerin geçtiği istemci.
///
/// Global tutuluyor çünkü her komut fonksiyonuna ayrıca geçirmek imzaların
/// tamamını değiştirmeyi gerektirirdi; CLI tek işlem, tek yapılandırma.
static AGENT: OnceLock<ureq::Agent> = OnceLock::new();

fn agent() -> &'static ureq::Agent {
    AGENT.get().expect("agent main icinde kurulur")
}

/// Grid secret verilirse sunucuyu grid CA'sına karşı doğrulayan istemci kurar.
///
/// Node dış arayüze bağlıyken API'si https konuşur ve sertifikasını
/// `jwt_secret`'tan türetir. Aynı secret'ı bilen istemci o sertifikayı
/// doğrulayabilir; secret yoksa ureq'in kendi kök listesi kalır (düz http
/// için zaten fark etmez).
fn build_agent(grid_secret: Option<&str>) -> Result<ureq::Agent, String> {
    let builder = ureq::AgentBuilder::new();
    let builder = match grid_secret {
        Some(secret) => {
            let config = zenith_security::build_api_client_config(secret)
                .map_err(|e| format!("grid sertifika koku turetilemedi: {e}"))?;
            builder.tls_config(config)
        }
        None => builder,
    };
    Ok(builder.build())
}

// ---------------------------------------------------------------------------
// Submit
// ---------------------------------------------------------------------------

fn cmd_submit(
    node: &str,
    command: &str,
    priority: &str,
    timeout: u64,
    wait: bool,
    token: Option<&str>,
) -> Result<(), String> {
    let mut body = serde_json::json!({
        "command": command,
        "priority": priority,
    });
    if timeout > 0 {
        body["timeout_ms"] = serde_json::json!(timeout);
    }

    let resp: serde_json::Value = post_json(&format!("{node}/v1/tasks"), &body, token)?;

    let task_id = resp["task_id"].as_str().unwrap_or("unknown");
    println!("  submitted  {task_id}");

    if !wait {
        return Ok(());
    }

    // Poll until done.
    println!("  waiting...");
    for _ in 0..60 {
        std::thread::sleep(std::time::Duration::from_millis(500));
        let status: serde_json::Value = fetch_json(&format!("{node}/v1/tasks/{task_id}"), token)?;
        let phase = extract_status(&status["status"]);
        if phase == "completed" || phase == "failed" || phase == "timed_out" {
            print_task_detail(&status);
            return Ok(());
        }
    }
    Err("timeout waiting for task completion".into())
}

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

fn cmd_status(node: &str, task_id: &str, token: Option<&str>) -> Result<(), String> {
    let task = fetch_json(&format!("{node}/v1/tasks/{task_id}"), token)?;
    print_task_detail(&task);
    Ok(())
}

fn print_task_detail(task: &serde_json::Value) {
    let id = task["id"]
        .as_str()
        .or(task["task_id"].as_str())
        .unwrap_or("?");
    let phase = extract_status(&task["status"]);
    let output = task["output_text"].as_str().unwrap_or("");
    let desc = task["description"].as_str().unwrap_or("");

    let icon = match phase.as_str() {
        "completed" => "\x1b[32m●\x1b[0m",
        "failed" | "timed_out" => "\x1b[31m●\x1b[0m",
        "assigned" | "running" => "\x1b[33m●\x1b[0m",
        _ => "\x1b[90m●\x1b[0m",
    };

    println!("  {icon} {id}");
    println!("    status:  {phase}");
    if !desc.is_empty() {
        println!("    desc:    {desc}");
    }
    if !output.is_empty() {
        println!("    output:  {output}");
    }
    if let Some(dur) = task.get("result").and_then(|r| r["duration_ms"].as_u64()) {
        println!("    time:    {dur}ms");
    }
    if let Some(err) = task.get("result").and_then(|r| r["error"].as_str()) {
        println!("    error:   {err}");
    }
}

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

fn cmd_tasks(node: &str, token: Option<&str>) -> Result<(), String> {
    let tasks: Vec<serde_json::Value> = fetch_json(&format!("{node}/v1/tasks"), token)?;
    if tasks.is_empty() {
        println!("  no tasks");
        return Ok(());
    }

    println!("  {:>8}  {:>10}  OUTPUT", "ID", "STATUS");
    println!("  {}", "-".repeat(60));
    for t in &tasks {
        let id = t["id"].as_str().unwrap_or("?");
        let phase = extract_status(&t["status"]);
        let output = t["output_text"].as_str().unwrap_or("—");
        let short_id = &id[..8.min(id.len())];
        let short_out = if output.len() > 40 {
            &output[..40]
        } else {
            output
        };

        let color = match phase.as_str() {
            "completed" => "\x1b[32m",
            "failed" | "timed_out" => "\x1b[31m",
            "assigned" | "running" => "\x1b[33m",
            _ => "\x1b[90m",
        };
        println!("  {short_id}  {color}{phase:>10}\x1b[0m  {short_out}");
    }
    println!("\n  total: {}", tasks.len());
    Ok(())
}

// ---------------------------------------------------------------------------
// Grid (cluster-wide CRDT tasks)
// ---------------------------------------------------------------------------

fn cmd_grid(node: &str, token: Option<&str>) -> Result<(), String> {
    let data: serde_json::Value = fetch_json(&format!("{node}/v1/cluster/tasks"), token)?;
    let total = data["total"].as_u64().unwrap_or(0);
    let completed = data["completed"].as_u64().unwrap_or(0);
    let active = data["active"].as_u64().unwrap_or(0);

    println!("  cluster tasks: {total} total, \x1b[32m{completed} completed\x1b[0m, \x1b[33m{active} active\x1b[0m\n");

    if let Some(tasks) = data["tasks"].as_array() {
        if tasks.is_empty() {
            println!("  no tasks");
            return Ok(());
        }
        println!(
            "  {:>8}  {:>10}  {:>8}  {:>3}  {:>8}",
            "ID", "STATUS", "NODE", "GEN", "ORIGIN"
        );
        println!("  {}", "-".repeat(52));
        for t in tasks {
            let id = t["task_id"].as_str().unwrap_or("?");
            let phase = extract_status(&t["status"]);
            let assigned = t["assigned_to"]
                .as_str()
                .map(|s| &s[..8.min(s.len())])
                .unwrap_or("—");
            let gen = t["generation"].as_u64().unwrap_or(0);
            let origin = t["updated_by"]
                .as_str()
                .map(|s| &s[..8.min(s.len())])
                .unwrap_or("—");

            let color = match phase.as_str() {
                "completed" => "\x1b[32m",
                "failed" => "\x1b[31m",
                _ => "\x1b[33m",
            };
            println!(
                "  {}  {color}{:>10}\x1b[0m  {assigned}  {gen:>3}  {origin}",
                &id[..8.min(id.len())],
                phase
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Cluster
// ---------------------------------------------------------------------------

fn cmd_cluster(node: &str, token: Option<&str>) -> Result<(), String> {
    let data: serde_json::Value = fetch_json(&format!("{node}/v1/cluster"), token)?;
    let alive = data["alive_nodes"].as_u64().unwrap_or(0);
    let total = data["total_nodes"].as_u64().unwrap_or(0);
    let local = data["local_node"].as_str().unwrap_or("?");

    let color = if alive == total {
        "\x1b[32m"
    } else {
        "\x1b[33m"
    };
    println!(
        "  cluster: {color}{alive}/{total}\x1b[0m nodes alive  (local: {})\n",
        &local[..8.min(local.len())]
    );

    if let Some(nodes) = data["nodes"].as_array() {
        println!(
            "  {:>8}  {:>5}  {:>6}  {:>10}  {:>6}",
            "NODE", "ALIVE", "CPU%", "RAM", "CORES"
        );
        println!("  {}", "-".repeat(46));
        for n in nodes {
            let nid = n["node_id"].as_str().unwrap_or("?");
            let alive = n["alive"].as_bool().unwrap_or(false);
            let cpu = n["load"]["cpu_percent"].as_f64().unwrap_or(0.0);
            let ram = n["load"]["ram_used_mb"].as_u64().unwrap_or(0);
            let ram_total = n["capability"]["ram_mb"].as_u64().unwrap_or(0);
            let cores = n["capability"]["cpu_cores"].as_u64().unwrap_or(0);

            let dot = if alive {
                "\x1b[32m●\x1b[0m"
            } else {
                "\x1b[31m●\x1b[0m"
            };
            let is_local = nid == local;
            let suffix = if is_local { " *" } else { "" };
            println!(
                "  {} {}  {:>5.1}  {:>4}/{:<4}  {:>4}{suffix}",
                dot,
                &nid[..8.min(nid.len())],
                cpu,
                ram,
                ram_total,
                cores
            );
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Functions
// ---------------------------------------------------------------------------

fn cmd_functions(node: &str, token: Option<&str>) -> Result<(), String> {
    let data: serde_json::Value = fetch_json(&format!("{node}/v1/functions"), token)?;
    let count = data["count"].as_u64().unwrap_or(0);

    println!("  {count} registered functions:\n");
    if let Some(fns) = data["functions"].as_array() {
        for f in fns {
            let name = f.as_str().unwrap_or("?");
            println!("    {name}()");
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

fn cmd_metrics(node: &str) -> Result<(), String> {
    let body = agent()
        .get(&format!("{node}/metrics"))
        .call()
        .map_err(|e| format!("request failed: {e}"))?
        .into_string()
        .map_err(|e| format!("read error: {e}"))?;

    // Parse Prometheus format and display nicely.
    let mut current_help = String::new();
    for line in body.lines() {
        if line.starts_with("# HELP") {
            current_help = line.strip_prefix("# HELP ").unwrap_or("").to_string();
            // Remove metric name prefix from help.
            if let Some(pos) = current_help.find(' ') {
                current_help = current_help[pos + 1..].to_string();
            }
        } else if line.starts_with('#') {
            continue;
        } else if !line.is_empty() {
            // Extract metric name and value.
            let metric_line = line.split('{').next().unwrap_or(line);
            let value = line.split(' ').next_back().unwrap_or("?");
            println!("  {metric_line:<40} {value:>8}  \x1b[90m{current_help}\x1b[0m");
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

fn cmd_health(node: &str) -> Result<(), String> {
    let data: serde_json::Value = fetch_json(&format!("{node}/health"), None)?;
    let h = &data["health"];
    let ready = h["ready"].as_bool().unwrap_or(false);
    let state = h["state"].as_str().unwrap_or("unknown");
    let uptime = h["uptime_secs"].as_u64().unwrap_or(0);
    let node_id = h["node_id"].as_str().unwrap_or("?");

    let icon = if ready {
        "\x1b[32m●\x1b[0m"
    } else {
        "\x1b[33m●\x1b[0m"
    };
    let short_id = &node_id[..8.min(node_id.len())];
    println!("  {icon} {state}  node={short_id}  uptime={uptime}s  ready={ready}");
    Ok(())
}

// ---------------------------------------------------------------------------
// Upload
// ---------------------------------------------------------------------------

fn cmd_upload(node: &str, file_path: &str, token: Option<&str>) -> Result<(), String> {
    let data = std::fs::read(file_path).map_err(|e| format!("dosya okunamadı: {e}"))?;

    let size = data.len();
    let file_name = std::path::Path::new(file_path)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("unknown");

    let mut req = agent()
        .post(&format!("{node}/v1/chunks"))
        .set("Content-Type", "application/octet-stream");
    if let Some(t) = token {
        req = req.set("Authorization", &format!("Bearer {t}"));
    }
    let resp = req
        .send_bytes(&data)
        .map_err(|e| format!("upload failed: {e}"))?;

    let meta: serde_json::Value = resp.into_json().map_err(|e| format!("parse error: {e}"))?;

    let key = meta["key"].as_str().unwrap_or("?");
    let shards = meta["shard_count"].as_u64().unwrap_or(0);

    println!("  \x1b[32m●\x1b[0m uploaded \x1b[1m{file_name}\x1b[0m ({size} bytes)");
    println!("    key:     {key}");
    println!("    shards:  {shards}");
    println!("\n  download: zenith download {key} {file_name}");

    Ok(())
}

// ---------------------------------------------------------------------------
// Download
// ---------------------------------------------------------------------------

fn cmd_download(
    node: &str,
    key: &str,
    output: Option<&str>,
    token: Option<&str>,
) -> Result<(), String> {
    let mut req = agent().get(&format!("{node}/v1/chunks/{key}/data"));
    if let Some(t) = token {
        req = req.set("Authorization", &format!("Bearer {t}"));
    }
    let resp = req.call().map_err(|e| format!("download failed: {e}"))?;

    let mut data: Vec<u8> = Vec::new();
    resp.into_reader()
        .read_to_end(&mut data)
        .map_err(|e| format!("read error: {e}"))?;

    match output {
        Some(path) => {
            std::fs::write(path, &data).map_err(|e| format!("dosya yazılamadı: {e}"))?;
            println!("  \x1b[32m●\x1b[0m downloaded {key}");
            println!("    saved:  {path} ({} bytes)", data.len());
        }
        None => {
            // stdout'a yaz.
            let text = String::from_utf8_lossy(&data);
            print!("{text}");
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Pipeline
// ---------------------------------------------------------------------------

fn cmd_pipeline(node: &str, steps: &[String], token: Option<&str>) -> Result<(), String> {
    if steps.is_empty() {
        return Err("en az 1 adım gerekli".into());
    }

    let body = serde_json::json!({ "steps": steps });

    let resp: serde_json::Value = post_json(&format!("{node}/v1/pipelines"), &body, token)?;

    let status = resp["status"].as_str().unwrap_or("unknown");
    let duration = resp["duration_ms"].as_u64().unwrap_or(0);

    let icon = if status == "completed" {
        "\x1b[32m●\x1b[0m"
    } else {
        "\x1b[31m●\x1b[0m"
    };
    println!("  {icon} pipeline {status}  ({duration}ms)\n");

    if let Some(steps_arr) = resp["steps"].as_array() {
        for step in steps_arr {
            let i = step["step"].as_u64().unwrap_or(0);
            let func = step["function"].as_str().unwrap_or("?");
            let step_status = step["status"].as_str().unwrap_or("?");

            if step_status == "ok" {
                let output = step["output"].as_str().unwrap_or("");
                let short = if output.len() > 60 {
                    &output[..60]
                } else {
                    output
                };
                println!("  step {i}: \x1b[32m{func}()\x1b[0m → {short}");
            } else {
                let err = step["error"].as_str().unwrap_or("?");
                println!("  step {i}: \x1b[31m{func}()\x1b[0m → ERROR: {err}");
            }
        }
    }

    if let Some(final_out) = resp["final_output"].as_str() {
        println!("\n  \x1b[1mfinal:\x1b[0m {final_out}");
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn fetch_json<T: serde::de::DeserializeOwned>(url: &str, token: Option<&str>) -> Result<T, String> {
    let mut req = agent().get(url);
    if let Some(t) = token {
        req = req.set("Authorization", &format!("Bearer {t}"));
    }
    req.call()
        .map_err(|e| format!("request failed: {e}"))?
        .into_json::<T>()
        .map_err(|e| format!("parse error: {e}"))
}

fn post_json(
    url: &str,
    body: &serde_json::Value,
    token: Option<&str>,
) -> Result<serde_json::Value, String> {
    let mut req = agent().post(url).set("Content-Type", "application/json");
    if let Some(t) = token {
        req = req.set("Authorization", &format!("Bearer {t}"));
    }
    req.send_json(body)
        .map_err(|e| format!("request failed: {e}"))?
        .into_json()
        .map_err(|e| format!("parse error: {e}"))
}

fn extract_status(status: &serde_json::Value) -> String {
    if let Some(obj) = status.as_object() {
        obj.keys()
            .next()
            .cloned()
            .unwrap_or_else(|| "unknown".into())
    } else if let Some(s) = status.as_str() {
        s.to_string()
    } else {
        "unknown".into()
    }
}

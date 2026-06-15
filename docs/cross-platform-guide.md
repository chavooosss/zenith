# Zenith Grid OS — Cross-Platform Build Guide

## Supported Platforms

| Platform | Status | Architecture | Notes |
|----------|--------|-------------|-------|
| Linux x86_64 | ✅ Full | amd64 | Primary platform |
| Linux ARM64 | ✅ Full | aarch64 | Raspberry Pi, AWS Graviton |
| Windows x86_64 | ✅ Full | amd64 | Native Windows build |
| macOS x86_64 | ⚠️ Partial | amd64 | Builds, metrics limited |
| macOS ARM64 | ⚠️ Partial | aarch64 | Apple Silicon |
| Android ARM64 | 🔧 Experimental | aarch64 | Via NDK cross-compile |

## Linux (Native)

```bash
cargo build --release -p zenith-node -p zenith-cli
```

## Windows (Native)

```powershell
# Install Rust: https://rustup.rs
cargo build --release -p zenith-node -p zenith-cli

# Binary at: target\release\zenith-node.exe
```

## ARM64 Cross-Compile (from Linux)

```bash
# Install cross-compiler
sudo apt install gcc-aarch64-linux-gnu

# Add target
rustup target add aarch64-unknown-linux-gnu

# Build
CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER=aarch64-linux-gnu-gcc \
  cargo build --release --target aarch64-unknown-linux-gnu -p zenith-node
```

## Android (NDK Cross-Compile)

### Prerequisites

```bash
# Install Android NDK
# Option 1: Android Studio → SDK Manager → NDK
# Option 2: Command line
sdkmanager "ndk;27.0.12077973"

# Set NDK path
export ANDROID_NDK_HOME=$HOME/Android/Sdk/ndk/27.0.12077973

# Add Rust targets
rustup target add aarch64-linux-android    # ARM64 phones
rustup target add armv7-linux-androideabi  # Older ARM phones
rustup target add x86_64-linux-android     # Emulator
```

### Build with cargo-ndk

```bash
# Install cargo-ndk
cargo install cargo-ndk

# Build for ARM64 Android (most modern phones)
cargo ndk -t arm64-v8a build --release -p zenith-node

# Build for all Android architectures
cargo ndk -t arm64-v8a -t armeabi-v7a -t x86_64 build --release -p zenith-node
```

### Manual NDK Build

```bash
# Set up toolchain
export CC=$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin/aarch64-linux-android33-clang
export AR=$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin/llvm-ar

# Configure cargo
mkdir -p .cargo
cat > .cargo/config.toml << EOF
[target.aarch64-linux-android]
linker = "$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/linux-x86_64/bin/aarch64-linux-android33-clang"
EOF

# Build
cargo build --release --target aarch64-linux-android -p zenith-node
```

### Running on Android

```bash
# Push binary to device
adb push target/aarch64-linux-android/release/zenith-node /data/local/tmp/

# Create config
adb shell "mkdir -p /data/local/tmp/zenith"
adb push config/android-node.toml /data/local/tmp/zenith/node.toml

# Run
adb shell "/data/local/tmp/zenith-node --config /data/local/tmp/zenith/node.toml start"
```

## macOS

```bash
# Native build (works on both Intel and Apple Silicon)
cargo build --release -p zenith-node -p zenith-cli
```

## Platform-Specific Notes

### Metrics

| Metric | Linux | Windows | macOS | Android |
|--------|-------|---------|-------|---------|
| CPU cores | ✅ | ✅ | ✅ | ✅ |
| Total RAM | ✅ /proc | ✅ Win32 API | ⚠️ fallback | ✅ /proc |
| Disk space | ✅ statvfs | ✅ Win32 API | ⚠️ fallback | ✅ statvfs |
| CPU usage | ✅ /proc/stat | ✅ GetSystemTimes | ⚠️ fallback | ✅ /proc/stat |
| RAM usage | ✅ /proc/meminfo | ✅ Win32 API | ⚠️ fallback | ✅ /proc/meminfo |

### Networking

- **Linux/macOS/Windows**: Full TCP/UDP, mTLS, NAT traversal
- **Android**: Full networking (requires `INTERNET` permission in app)
- **Windows**: Firewall may block — add exception for zenith-node.exe

### Storage

- **Linux**: `/data/chunks`, `/data/raft-state`
- **Windows**: `%APPDATA%\zenith\chunks`, `%APPDATA%\zenith\raft-state`
- **Android**: `/data/local/tmp/zenith/` (development) or app-specific storage
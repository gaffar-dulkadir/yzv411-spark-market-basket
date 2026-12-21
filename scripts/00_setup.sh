#!/usr/bin/env bash
# One-time environment setup without root (review finding Ö7):
#   * Python venv in .venv via uv (pinned by uv.lock)
#   * portable Temurin JDK 17 in .jdk (Spark 3.5 runs on Java 8/11/17)
# Linux and macOS. On Windows use WSL2.
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$PROJECT_DIR"

# --- uv + Python dependencies ---------------------------------------
if ! command -v uv >/dev/null 2>&1; then
    echo "uv not found. Install it first: https://docs.astral.sh/uv/getting-started/installation/"
    exit 1
fi
uv sync
echo "Python environment ready in .venv"

# --- portable JDK 17 --------------------------------------------------
if find .jdk -maxdepth 1 -mindepth 1 -type d 2>/dev/null | grep -q .; then
    echo "JDK already present in .jdk"
else
    case "$(uname -s)" in
        Linux)  os=linux ;;
        Darwin) os=mac ;;
        *) echo "Unsupported OS $(uname -s); use WSL2 on Windows."; exit 1 ;;
    esac
    case "$(uname -m)" in
        x86_64|amd64)  arch=x64 ;;
        arm64|aarch64) arch=aarch64 ;;
        *) echo "Unsupported CPU $(uname -m)"; exit 1 ;;
    esac
    url="https://api.adoptium.net/v3/binary/latest/17/ga/${os}/${arch}/jdk/hotspot/normal/eclipse"
    echo "Downloading Temurin JDK 17 (${os}/${arch})..."
    mkdir -p .jdk
    curl -fL "$url" -o .jdk/jdk17.tar.gz
    tar -xzf .jdk/jdk17.tar.gz -C .jdk
    rm .jdk/jdk17.tar.gz
    # macOS archives nest the JDK under Contents/Home
    if [ "$os" = mac ]; then
        jdk_dir="$(find .jdk -maxdepth 1 -mindepth 1 -type d | head -n 1)"
        mv "$jdk_dir" .jdk/_bundle && mv .jdk/_bundle/Contents/Home "$jdk_dir" && rm -rf .jdk/_bundle
    fi
fi
"$(find .jdk -maxdepth 1 -mindepth 1 -type d | head -n 1)/bin/java" -version
chmod +x scripts/*.sh
echo "Setup complete. Next: scripts/00_download_data.sh"

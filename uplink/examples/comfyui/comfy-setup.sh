#!/usr/bin/env bash
# ======================================================================
# comfy-setup.sh — Idempotent uv-based ComfyUI installer for DGX Spark
#                  (Blackwell GB10 / sm_121) and CUDA Linux hosts.
#
# What it does:
#   1. Installs `uv` if missing and clones/fast-forwards ComfyUI.
#   2. Creates a Python 3.13 `.venv` with CUDA 13.0 PyTorch and pins
#      torch/torchvision/torchaudio so later installs never swap CUDA wheels.
#   3. Optionally symlinks models/, input/, output/ to external/shared storage
#      (safely — never wipes non-empty local directories).
#   4. Installs ComfyUI requirements, ComfyUI-Manager, and writes
#      `user/__manager/config.ini` with uv + personal_cloud defaults.
#   5. Builds SageAttention 2++ (and optional SageAttention 3 Blackwell FP4)
#      from a temporary directory when `nvcc` is available.
#   6. Idempotently clones/updates curated custom nodes with torch pinned.
#   7. Installs `~/.local/bin/comfy` (if beside this script) and writes
#      `~/.config/comfy/env` so `comfy start` works from any shell.
# ======================================================================

set -euo pipefail

# ---- defaults (overridable via env or CLI flags) ----
COMFY_DIR="${COMFY_DIR:-$HOME/ComfyUI}"
STORAGE_DIR="${COMFY_STORAGE_DIR:-}"
COMFY_PORT="${COMFY_PORT:-7676}"
COMFY_LISTEN="${COMFY_LISTEN:-0.0.0.0}"
PYTHON_VERSION="${COMFY_PYTHON:-3.13}"
PYTORCH_INDEX_URL="${PYTORCH_INDEX_URL:-https://download.pytorch.org/whl/cu130}"
CUDA_ARCH="${CUDA_ARCH:-}"              # empty = auto-detect from PyTorch (12.1 on GB10)
SKIP_SAGE=false
REBUILD_SAGE=false
SKIP_CUSTOM_NODES=false
KEEP_MANAGER_CONFIG=false
INSTALL_COMFY_CLI=true

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

die() { echo "❌ $*" >&2; exit 1; }

usage() {
    cat <<EOF
Usage: $(basename "$0") [options]

Options:
  --dir PATH              ComfyUI checkout directory (default: \$HOME/ComfyUI)
  --storage-dir PATH      External/shared directory containing models/, input/, output/
                          to symlink into ComfyUI (default: none — keep local folders)
  --port PORT             Default listen port saved to ~/.config/comfy/env (default: 7676)
  --listen ADDR           Default listen host saved to ~/.config/comfy/env (default: 0.0.0.0)
  --cuda-arch ARCH        Override CUDA compute capability (e.g. 12.1, 12.0; default: auto)
  --pytorch-index URL     PyTorch wheel index URL (default: cu130)
  --skip-sage             Skip SageAttention 2++/3 source builds
  --rebuild-sage          Force rebuilding SageAttention 2++/3 even if already installed
  --skip-custom-nodes     Skip third-party custom nodes
  --keep-manager-config   Do not overwrite an existing user/__manager/config.ini
  --no-comfy-cli          Do not install ~/.local/bin/comfy or ~/.config/comfy/env
  -h, --help              Show this help
EOF
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --dir)                 COMFY_DIR="${2:?missing path for --dir}"; shift 2 ;;
        --storage-dir)         STORAGE_DIR="${2:?missing path for --storage-dir}"; shift 2 ;;
        --port)                COMFY_PORT="${2:?missing port for --port}"; shift 2 ;;
        --listen)              COMFY_LISTEN="${2:?missing addr for --listen}"; shift 2 ;;
        --cuda-arch)           CUDA_ARCH="${2:?missing arch for --cuda-arch}"; shift 2 ;;
        --pytorch-index)       PYTORCH_INDEX_URL="${2:?missing url for --pytorch-index}"; shift 2 ;;
        --skip-sage)           SKIP_SAGE=true; shift ;;
        --rebuild-sage)        REBUILD_SAGE=true; shift ;;
        --skip-custom-nodes)   SKIP_CUSTOM_NODES=true; shift ;;
        --keep-manager-config) KEEP_MANAGER_CONFIG=true; shift ;;
        --no-comfy-cli)        INSTALL_COMFY_CLI=false; shift ;;
        -h|--help)             usage; exit 0 ;;
        *)                     die "Unknown option: $1 (run with --help)" ;;
    esac
done

TMP_DIRS=()
cleanup() {
    if (( ${#TMP_DIRS[@]} > 0 )); then
        for d in "${TMP_DIRS[@]}"; do
            if [[ -n "$d" && -d "$d" ]]; then
                rm -rf "$d"
            fi
        done
    fi
}
trap cleanup EXIT

command -v git >/dev/null 2>&1 || die "git is required."
command -v curl >/dev/null 2>&1 || die "curl is required."

echo "🚀 Starting ComfyUI setup (uv)..."
echo "   Target dir:   $COMFY_DIR"
[[ -n "$STORAGE_DIR" ]] && echo "   Storage dir:  $STORAGE_DIR"
echo "   Port/Listen:  $COMFY_LISTEN:$COMFY_PORT"

# ---- Step 1: Ensure uv is installed ---------------------------------
export PATH="$HOME/.local/bin:$PATH"
if ! command -v uv >/dev/null 2>&1; then
    echo "📦 Installing uv..."
    curl -LsSf https://astral.sh/uv/install.sh | sh
    export PATH="$HOME/.local/bin:$PATH"
fi
command -v uv >/dev/null 2>&1 || die "uv install succeeded but uv is not on PATH."
echo "✅ Using $(uv --version)"

# ---- Step 2: Clone or fast-forward ComfyUI --------------------------
if [[ ! -d "$COMFY_DIR/.git" ]]; then
    if [[ -e "$COMFY_DIR" && -n "$(ls -A "$COMFY_DIR" 2>/dev/null)" ]]; then
        die "$COMFY_DIR exists and is not a git checkout; choose an empty path or existing ComfyUI checkout."
    fi
    mkdir -p "$(dirname "$COMFY_DIR")"
    echo "📦 Cloning ComfyUI..."
    git clone https://github.com/comfy-org/ComfyUI.git --depth=1 "$COMFY_DIR"
else
    echo "🔄 Updating existing ComfyUI checkout..."
    git -C "$COMFY_DIR" fetch --quiet
    if ! git -C "$COMFY_DIR" merge --ff-only --quiet '@{u}' 2>/dev/null; then
        echo "⚠️  Skipping git fast-forward (local edits or detached HEAD in $COMFY_DIR)."
    fi
fi
COMFY_DIR="$(cd "$COMFY_DIR" && pwd)"

# ---- Step 3: Optional external storage symlinks (safe) --------------
if [[ -n "$STORAGE_DIR" ]]; then
    if [[ -d "$STORAGE_DIR" ]]; then
        STORAGE_DIR="$(cd "$STORAGE_DIR" && pwd)"
    fi
    echo "🔗 Linking external storage from $STORAGE_DIR..."
    for sub in input models output; do
        target="$STORAGE_DIR/$sub"
        link="$COMFY_DIR/$sub"
        if [[ ! -d "$target" ]]; then
            echo "   ⚠️  $target does not exist — leaving local $link as-is."
            mkdir -p "$link"
            continue
        fi
        if [[ -L "$link" ]]; then
            rm -f "$link"
        elif [[ -d "$link" ]]; then
            # Only replace an empty directory (e.g. fresh clone placeholders).
            # Non-empty local directories are backed up so user files are never lost.
            if [[ -n "$(find "$link" -mindepth 1 -maxdepth 1 ! -name 'put_*_here*' ! -name '.gitkeep' 2>/dev/null)" ]]; then
                backup="${link}.local-backup.$(date +%Y%m%d%H%M%S)"
                echo "   ⚠️  $link contains local files — moving to $backup before symlinking."
                mv "$link" "$backup"
            else
                rm -rf "$link"
            fi
        fi
        ln -s "$target" "$link"
        echo "   ✅ $link → $target"
    done
fi

# ---- Step 4: Virtual environment + CUDA PyTorch + torch pin ---------
VENV_DIR="$COMFY_DIR/.venv"
VENV_PY="$VENV_DIR/bin/python"
CONSTRAINTS_FILE="$VENV_DIR/torch-constraints.txt"

if [[ ! -x "$VENV_PY" ]]; then
    echo "📦 Creating Python $PYTHON_VERSION venv at $VENV_DIR..."
    uv venv --python "$PYTHON_VERSION" "$VENV_DIR"
else
    echo "✅ Using existing venv at $VENV_DIR"
fi

echo "⬇️  Installing PyTorch ($PYTORCH_INDEX_URL)..."
uv pip install --python "$VENV_PY" torch torchvision torchaudio --index-url "$PYTORCH_INDEX_URL"

# Pin installed torch wheels so no ComfyUI or custom-node requirement ever
# downgrades or swaps CUDA PyTorch for a CPU wheel.
"$VENV_PY" - >"$CONSTRAINTS_FILE" <<'PY'
from importlib.metadata import PackageNotFoundError, version

for pkg in ("torch", "torchvision", "torchaudio"):
    try:
        print(f"{pkg}=={version(pkg)}")
    except PackageNotFoundError:
        pass
PY
echo "📌 Pinning $(tr '\n' ' ' <"$CONSTRAINTS_FILE")"

# ---- Step 5: Core ComfyUI & ComfyUI-Manager requirements ------------
for req in requirements.txt manager_requirements.txt; do
    if [[ -f "$COMFY_DIR/$req" ]]; then
        echo "📦 Installing $req..."
        uv pip install --python "$VENV_PY" -r "$COMFY_DIR/$req" -c "$CONSTRAINTS_FILE"
    fi
done

# Ensure comfyui-manager is installed (newer ComfyUI uses manager_requirements.txt).
if ! uv pip show --python "$VENV_PY" comfyui-manager >/dev/null 2>&1; then
    echo "📦 Installing comfyui-manager..."
    uv pip install --python "$VENV_PY" comfyui-manager -c "$CONSTRAINTS_FILE"
fi
if [[ -d "$COMFY_DIR/custom_nodes/ComfyUI-Manager" ]]; then
    echo "⚠️  Note: legacy custom_nodes/ComfyUI-Manager exists alongside pip comfyui-manager;"
    echo "    remove custom_nodes/ComfyUI-Manager if --enable-manager reports duplicate modules."
fi

# ---- Step 6: Configure ComfyUI-Manager config.ini -------------------
MANAGER_DIR="$COMFY_DIR/user/__manager"
MANAGER_CFG="$MANAGER_DIR/config.ini"
mkdir -p "$MANAGER_DIR"
if [[ -f "$MANAGER_CFG" && "$KEEP_MANAGER_CONFIG" = true ]]; then
    echo "ℹ️  Keeping existing $MANAGER_CFG (--keep-manager-config)."
else
    if [[ -f "$MANAGER_CFG" ]]; then
        cp -f "$MANAGER_CFG" "${MANAGER_CFG}.bak"
        echo "ℹ️  Backed up previous manager config to ${MANAGER_CFG}.bak"
    fi
    cat >"$MANAGER_CFG" <<'EOF'
[default]
git_exe =
use_uv = True
use_unified_resolver = False
channel_url = https://raw.githubusercontent.com/ltdrdata/ComfyUI-Manager/main
share_option = all
bypass_ssl = False
file_logging = True
update_policy = stable-comfyui
windows_selector_event_loop_policy = False
model_download_by_agent = False
downgrade_blacklist =
security_level = weak
always_lazy_install = False
network_mode = personal_cloud
db_mode = cache
verbose = False
allow_git_url_install = true
allow_pip_install = true
allow_flagged_nodepack_install = true
EOF
    echo "✅ Wrote $MANAGER_CFG"
fi

# ---- Step 7: Detect CUDA arch & build SageAttention 2++ / 3 ---------
if [[ -z "$CUDA_ARCH" ]]; then
    CUDA_ARCH="$("$VENV_PY" - <<'PY' 2>/dev/null || true
import torch
if torch.cuda.is_available():
    maj, min_ = torch.cuda.get_device_capability()
    print(f"{maj}.{min_}")
PY
)"
    CUDA_ARCH="${CUDA_ARCH:-12.1}"
fi
CUDA_ARCH_FLAT="${CUDA_ARCH//./}"
echo "🎯 CUDA compute capability: sm_${CUDA_ARCH_FLAT} (TORCH_CUDA_ARCH_LIST=${CUDA_ARCH}+PTX)"

SAGE2_OK=false
SAGE3_OK=false
NEED_SAGE2=true
NEED_SAGE3=true

if [[ "${CUDA_ARCH%%.*}" -lt 12 ]]; then
    NEED_SAGE3=false
fi

if [[ "$SKIP_SAGE" = true ]]; then
    echo "⏭️  Skipping SageAttention build (--skip-sage)."
    # Preserve existing install state for ~/.config/comfy/env if already installed.
    if "$VENV_PY" -c "import sageattention" >/dev/null 2>&1; then
        SAGE2_OK=true
    fi
    if "$VENV_PY" -c "import sageattn3" >/dev/null 2>&1; then
        SAGE3_OK=true
    fi
else
    if [[ "$REBUILD_SAGE" = false ]]; then
        if "$VENV_PY" -c "import sageattention" >/dev/null 2>&1; then
            SAGE2_OK=true
            NEED_SAGE2=false
            echo "✅ SageAttention 2++ already installed in .venv — skipping source build (pass --rebuild-sage to force)."
        fi
        if [[ "$NEED_SAGE3" = true ]] && "$VENV_PY" -c "import sageattn3" >/dev/null 2>&1; then
            SAGE3_OK=true
            NEED_SAGE3=false
            echo "✅ SageAttention 3 already installed in .venv — skipping source build (pass --rebuild-sage to force)."
        fi
    fi

    if [[ "$NEED_SAGE2" = true || "$NEED_SAGE3" = true ]]; then
        if ! command -v nvcc >/dev/null 2>&1 && [[ -x /usr/local/cuda/bin/nvcc ]]; then
            export PATH="/usr/local/cuda/bin:$PATH"
        fi
        if ! command -v nvcc >/dev/null 2>&1; then
            echo "⚠️  nvcc not found — skipping SageAttention source build (install CUDA toolkit to enable)."
        else
            echo "🛠️  Preparing CUDA build tools (setuptools, wheel, packaging, ninja)..."
            uv pip install --python "$VENV_PY" setuptools wheel packaging ninja -c "$CONSTRAINTS_FILE"

            SAGE_SRC="$(mktemp -d "${TMPDIR:-/tmp}/chaldea-sage.XXXXXX")"
            TMP_DIRS+=("$SAGE_SRC")
            echo "🛠️  Cloning SageAttention into $SAGE_SRC..."
            git clone --depth=1 https://github.com/thu-ml/SageAttention.git "$SAGE_SRC"

            # PyTorch CUDA 13 headers require C++20; upstream setup.py files may still pass c++17.
            find "$SAGE_SRC" -name setup.py -exec sed -i 's/-std=c++17/-std=c++20/g' {} +
            BUILD_JOBS="${MAX_JOBS:-4}"

            if [[ "$NEED_SAGE2" = true ]]; then
                echo "🛠️  Building SageAttention 2++ for sm_${CUDA_ARCH_FLAT}..."
                if (
                    cd "$SAGE_SRC"
                    export EXT_PARALLEL=4
                    export NVCC_APPEND_FLAGS="--threads 4"
                    export MAX_JOBS="$BUILD_JOBS"
                    export TORCH_CUDA_ARCH_LIST="$CUDA_ARCH"
                    uv pip install --python "$VENV_PY" --no-build-isolation --no-deps .
                ); then
                    SAGE2_OK=true
                    echo "✅ SageAttention 2++ installed."
                else
                    echo "⚠️  SageAttention 2++ build failed — continuing without it (set SAGE=false in ~/.config/comfy/env)."
                fi
            fi

            # Optional Blackwell FP4 SageAttention 3 (sm_120 / sm_121 only).
            if [[ "$NEED_SAGE3" = true ]] && [[ -f "$SAGE_SRC/sageattention3_blackwell/setup.py" ]]; then
                if [[ "$CUDA_ARCH_FLAT" != "120" ]]; then
                    sed -i "s/compute_120a,code=sm_120a/compute_${CUDA_ARCH_FLAT}a,code=sm_${CUDA_ARCH_FLAT}a/g" \
                        "$SAGE_SRC/sageattention3_blackwell/setup.py"
                fi
                echo "🛠️  Building SageAttention 3 (Blackwell FP4, best-effort)..."
                if (
                    cd "$SAGE_SRC/sageattention3_blackwell"
                    export EXT_PARALLEL=4
                    export NVCC_APPEND_FLAGS="--threads 4"
                    export MAX_JOBS="$BUILD_JOBS"
                    export TORCH_CUDA_ARCH_LIST="$CUDA_ARCH"
                    uv pip install --python "$VENV_PY" --no-build-isolation --no-deps .
                ); then
                    SAGE3_OK=true
                    echo "✅ SageAttention 3 installed."
                else
                    echo "⚠️  SageAttention 3 build failed — skipping (optional)."
                fi
            fi
        fi
    fi
fi

# ---- Step 8: Idempotent custom node installer -----------------------
CUSTOM_NODES_DIR="$COMFY_DIR/custom_nodes"
mkdir -p "$CUSTOM_NODES_DIR"

install_node() {
    local url="$1"
    local name="$2"
    local recursive="${3:-false}"
    local dest="$CUSTOM_NODES_DIR/$name"

    echo "🧩 Custom node: $name"
    if [[ -d "$dest/.git" ]]; then
        git -C "$dest" fetch --quiet || true
        if ! git -C "$dest" merge --ff-only --quiet '@{u}' 2>/dev/null; then
            echo "   ℹ️  Keeping existing checkout at $dest"
        fi
        if [[ "$recursive" = true ]]; then
            git -C "$dest" submodule update --init --recursive --quiet || true
        fi
    elif [[ -d "$dest" ]]; then
        echo "   ℹ️  $dest already exists (not a git repo) — skipping clone."
    else
        if [[ "$recursive" = true ]]; then
            git clone --depth=1 --recursive "$url" "$dest"
        else
            git clone --depth=1 "$url" "$dest"
        fi
    fi

    if [[ -f "$dest/requirements.txt" ]]; then
        echo "   📦 Installing $name/requirements.txt (torch pinned)..."
        uv pip install --python "$VENV_PY" -r "$dest/requirements.txt" -c "$CONSTRAINTS_FILE" \
            || echo "   ⚠️  Some optional requirements failed for $name; continuing."
    fi
}

if [[ "$SKIP_CUSTOM_NODES" = true ]]; then
    echo "⏭️  Skipping custom nodes (--skip-custom-nodes)."
else
    install_node "https://github.com/rgthree/rgthree-comfy.git" "rgthree-comfy" false
    install_node "https://github.com/receyuki/comfyui-prompt-reader-node.git" "comfyui-prompt-reader-node" true
    install_node "https://github.com/pythongosssss/ComfyUI-Custom-Scripts.git" "ComfyUI-Custom-Scripts" false
    install_node "https://github.com/crystian/comfyui-crystools.git" "comfyui-crystools" false
    install_node "https://github.com/Goshe-nite/comfyui-gps-supplements.git" "comfyui-gps-supplements" false
    if [[ "$SAGE3_OK" = true ]]; then
        install_node "https://github.com/wallen0322/ComfyUI-SageAttention3.git" "ComfyUI-SageAttention3" false
    fi
fi

# ---- Step 9: Install `comfy` CLI & save ~/.config/comfy/env ---------
if [[ "$INSTALL_COMFY_CLI" = true ]]; then
    mkdir -p "$HOME/.local/bin" "$HOME/.config/comfy"
    if [[ -f "$SCRIPT_DIR/comfy" ]]; then
        install -m 0755 "$SCRIPT_DIR/comfy" "$HOME/.local/bin/comfy"
        echo "✅ Installed $HOME/.local/bin/comfy"
    fi
    {
        echo "# Managed by comfy-setup.sh — override per-run with env vars (e.g. SAGE=false comfy start)"
        printf 'COMFY_DIR=%q\n' "$COMFY_DIR"
        printf 'COMFY_PORT=%q\n' "$COMFY_PORT"
        printf 'COMFY_LISTEN=%q\n' "$COMFY_LISTEN"
        printf 'SAGE=%q\n' "$SAGE2_OK"
        printf 'TORCH_CUDA_ARCH_LIST=%q\n' "${CUDA_ARCH}+PTX"
    } >"$HOME/.config/comfy/env"
    echo "✅ Wrote $HOME/.config/comfy/env"
fi

# ---- Summary --------------------------------------------------------
echo ""
echo "🎉 ComfyUI setup complete!"
echo "   Checkout:       $COMFY_DIR"
echo "   Manager config: $MANAGER_CFG"
echo "   SageAttention:  v2++=$SAGE2_OK  v3=$SAGE3_OK"
echo "   Next steps:"
echo "     comfy start"
echo "     comfy status"
echo "     comfy attach"

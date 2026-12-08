#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"

abs_path() {
    local target="$1"
    if [[ "$target" = /* ]]; then
        printf '%s\n' "$target"
    else
        printf '%s/%s\n' "$(pwd -P)" "$target"
    fi
}

DATA_DIR=""
INPUT_PATH=""
OUTPUT_PATH=""

while [[ $# -gt 0 ]]; do
    case "$1" in
        --data-dir)
            [[ $# -ge 2 ]] || { echo "Erro: informe um caminho após --data-dir." >&2; exit 1; }
            DATA_DIR="$2"
            shift 2
            ;;
        --data-dir=*)
            DATA_DIR="${1#*=}"
            shift
            ;;
        --input)
            [[ $# -ge 2 ]] || { echo "Erro: informe um caminho após --input." >&2; exit 1; }
            INPUT_PATH="$2"
            shift 2
            ;;
        --input=*)
            INPUT_PATH="${1#*=}"
            shift
            ;;
        --output)
            [[ $# -ge 2 ]] || { echo "Erro: informe um caminho após --output." >&2; exit 1; }
            OUTPUT_PATH="$2"
            shift 2
            ;;
        --output=*)
            OUTPUT_PATH="${1#*=}"
            shift
            ;;
        *)
            echo "Erro: argumento desconhecido: $1" >&2
            exit 1
            ;;
    esac
done

if [[ -z "$DATA_DIR" || -z "$INPUT_PATH" || -z "$OUTPUT_PATH" ]]; then
    echo "Uso: ./run.sh --data-dir CAMINHO --input CAMINHO --output CAMINHO" >&2
    exit 1
fi

ABS_DATA_DIR="$(abs_path "$DATA_DIR")"
ABS_INPUT="$(abs_path "$INPUT_PATH")"
ABS_OUTPUT="$(abs_path "$OUTPUT_PATH")"

if [[ ! -f "$ABS_INPUT" ]]; then
    echo "Erro: arquivo de entrada não encontrado: $INPUT_PATH" >&2
    exit 1
fi

mkdir -p "$ABS_DATA_DIR"
mkdir -p "$(dirname "$ABS_OUTPUT")"

CSPROJ="$(find "$SCRIPT_DIR/src" -maxdepth 2 -name '*.csproj' | head -n 1)"
if [[ -z "$CSPROJ" ]]; then
    echo "Erro: nenhum arquivo .csproj encontrado em '$SCRIPT_DIR/src'." >&2
    exit 1
fi

BUILD_DIR="$SCRIPT_DIR/.build"
RUNTIME_CONFIG="$(find "$BUILD_DIR" -maxdepth 1 -name '*.runtimeconfig.json' 2>/dev/null | head -n 1 || true)"

if [[ -z "$RUNTIME_CONFIG" ]]; then
    dotnet build "$CSPROJ" -c Release -o "$BUILD_DIR" --nologo -v quiet >&2
    RUNTIME_CONFIG="$(find "$BUILD_DIR" -maxdepth 1 -name '*.runtimeconfig.json' | head -n 1)"
fi

if [[ -z "$RUNTIME_CONFIG" ]]; then
    echo "Erro: não foi possível localizar o binário compilado em '$BUILD_DIR'." >&2
    exit 1
fi

APP_DLL="${RUNTIME_CONFIG%.runtimeconfig.json}.dll"

# Compatibilidade caso você teste localmente no Git Bash do Windows
if command -v cygpath >/dev/null 2>&1; then
    APP_DLL="$(cygpath -m "$APP_DLL")"
    ABS_INPUT="$(cygpath -m "$ABS_INPUT")"
    ABS_OUTPUT="$(cygpath -m "$ABS_OUTPUT")"
fi

cd "$ABS_DATA_DIR"
exec dotnet "$APP_DLL" "$ABS_INPUT" -o "$ABS_OUTPUT" --stream-put
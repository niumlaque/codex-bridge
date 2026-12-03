#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

version_output=$(codex --version)
version_pattern='[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?'
cli_pattern="^codex-cli ($version_pattern)$"
if [[ ! $version_output =~ $cli_pattern ]]; then
    echo "Codex CLI のバージョン番号を取得できませんでした。" >&2
    exit 1
fi
version=${BASH_REMATCH[1]}

readme=schema/README.md
version_label='- Codex CLI version: '
readme_pattern="^${version_label}\`$version_pattern\`$"
if ! version_line=$(awk -v label="${version_label% }" '
    index($0, label) == 1 { line = $0; candidates++ }
    END {
        if (candidates != 1) exit 1
        print line
    }
' "$readme") || [[ ! $version_line =~ $readme_pattern ]]; then
    echo "schema/README.md に有効なバージョン表記が一意に存在しません。" >&2
    exit 1
fi

temp_dir=$(mktemp -d)
trap 'rm -rf -- "$temp_dir"' EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

generated="$temp_dir/generated"
mkdir -- "$generated"
codex app-server generate-json-schema --out "$generated" >&2

shopt -s globstar nullglob dotglob
generated_schemas=("$generated"/**/*.json)
if (( ${#generated_schemas[@]} == 0 )); then
    echo "JSON Schema が生成されませんでした。" >&2
    exit 1
fi
sed -E "s/${readme_pattern}/${version_label}\`$version\`/" "$readme" > "$temp_dir/README.md"

# 廃止された Schema を含めて差し替え、空になったディレクトリを取り除く。
find schema -type f -name '*.json' -delete
find schema -mindepth 1 -type d -empty -delete
for source in "${generated_schemas[@]}"; do
    relative=${source#"$generated"/}
    destination="schema/$relative"
    mkdir -p -- "${destination%/*}"
    cp -- "$source" "$destination"
done
cp -- "$temp_dir/README.md" "$readme"

rm -rf -- "$temp_dir"
trap - EXIT

cat <<'INSTRUCTIONS'
JSON Schema を更新しました。

Git の差分から Schema の変更内容を確認し、既存機能の互換性維持に必要なソースコードおよびテストの修正を行ってください。

新規プロトコル機能への対応、不要なリファクタリング、Schema の手動修正は行わないでください。

cargo fmt、cargo clippy、cargo test を実行し、対応内容と検証結果を報告してください。
INSTRUCTIONS

#!/bin/bash
# Keeps a copy of the latest extension release on this Mac, checked every 15 minutes.
# The extension reloads itself when the files change. Run again to reinstall.
# Remove with: launchctl bootout "gui/$(id -u)/net.wastu.mcp-web-extension"
set -euo pipefail

label=net.wastu.mcp-web-extension
base="$HOME/.local/share/mcp-web"
plist="$HOME/Library/LaunchAgents/$label.plist"
mkdir -p "$base/extension" "$(dirname "$plist")"

cat > "$base/update.sh" <<'UPDATE'
#!/bin/bash
set -euo pipefail
base="$HOME/.local/share/mcp-web"
# Only releases of this repository are ever installed.
url="https://github.com/bgwastu/mcp-web/releases/latest/download/mcp-web-extension.zip"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL --proto '=https' --max-time 60 -o "$tmp/extension.zip" "$url"
unzip -q "$tmp/extension.zip" -d "$tmp/new"
test -f "$tmp/new/manifest.json"
cmp -s "$tmp/new/manifest.json" "$base/extension/manifest.json" && exit 0
# The manifest goes last: its new version is what makes the extension reload.
rsync -a --delete --exclude /manifest.json "$tmp/new/" "$base/extension/"
cp "$tmp/new/manifest.json" "$base/extension/manifest.json"
echo "$(date '+%F %T') updated"
UPDATE
chmod +x "$base/update.sh"

cat > "$plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
  <key>Label</key><string>$label</string>
  <key>ProgramArguments</key><array><string>/bin/bash</string><string>$base/update.sh</string></array>
  <key>RunAtLoad</key><true/>
  <key>StartInterval</key><integer>900</integer>
  <key>StandardOutPath</key><string>$base/update.log</string>
  <key>StandardErrorPath</key><string>$base/update.log</string>
</dict></plist>
PLIST

"$base/update.sh"
launchctl bootout "gui/$(id -u)/$label" 2>/dev/null || true
launchctl bootstrap "gui/$(id -u)" "$plist"

echo
echo "Installed. In Chrome or Brave open chrome://extensions, turn on Developer mode,"
echo "choose Load unpacked and pick: $base/extension"

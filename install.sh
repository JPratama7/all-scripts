#!/bin/sh
set -eu

# Install the scripts in this repository into ~/.local/bin.
# Override the target directory with BIN_DIR=/some/path ./install.sh
BIN_DIR=${BIN_DIR:-"$HOME/.local/bin"}
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
INSTALLERS=""

mkdir -p "$BIN_DIR"

install_script() {
    install_src=$1
    install_name=${install_src##*/}
    install_dst=$BIN_DIR/$install_name

    cp "$install_src" "$install_dst"
    chmod 755 "$install_dst"
    printf 'installed %s\n' "$install_dst"
}

# Each immediate subfolder can provide installer.sh. That file must define a
# function and append its name to INSTALLERS, for example:
#
#   install_my_tool() {
#       install_script "$ROOT/my-tool/my_tool"
#   }
#   INSTALLERS="$INSTALLERS install_my_tool"
for installer_file in "$ROOT"/*/installer.sh; do
    [ -f "$installer_file" ] || continue
    . "$installer_file"
done

if [ -z "$INSTALLERS" ]; then
    echo "no installers found" >&2
    exit 1
fi

for installer in $INSTALLERS; do
    "$installer"
done

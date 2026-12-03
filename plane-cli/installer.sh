# Sourced by ../install.sh; do not run this file directly.

install_plane_cli() {
    install_script "$ROOT/plane-cli/plane_cli.py"
    install_script "$ROOT/plane-cli/plane_cli.mjs"
}

INSTALLERS="$INSTALLERS install_plane_cli"

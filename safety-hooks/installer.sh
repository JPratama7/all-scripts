# Sourced by ../install.sh; do not run this file directly.

install_safety_hooks() {
    install_script "$ROOT/safety-hooks/safety-hooks"
}

INSTALLERS="$INSTALLERS install_safety_hooks"

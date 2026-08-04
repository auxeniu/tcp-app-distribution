#!/usr/bin/env sh
# Ordered checklist for a local demo.
# Prints steps only — run each command manually in separate terminals.

echo "=== Demo sequence ==="
echo ""
echo "1. [Operator] Generate demo apps (optional clean slate):"
echo "     python generate_demo_apps.py"
echo "2. [Operator] Start server (pick one):"
echo "     python -m server.src.server_main"
echo "     docker compose up --build"
echo "   Expect: Server listening on 0.0.0.0:9000"
echo ""
echo "3. [Client A] Terminal 1:"
echo "     python -m client.src.main_client --client-id client_a --client-instance client_a"
echo "4. [Client B] Terminal 2:"
echo "     python -m client.src.main_client --client-id client_b --client-instance client_b"
echo ""
echo "5. [Operator] Publish — overwrite server/apps/<app>.exe, then: publish <app_name>"
echo "6. [Operator] Offline client — exit one client; publish; reconnect."
echo "7. [Validation] python tests/validate_reconnect.py"
echo ""

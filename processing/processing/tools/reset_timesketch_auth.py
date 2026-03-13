#!/usr/bin/env python3
"""
Reset Timesketch CLI/API authentication for the current user.

- Rewrites ~/.timesketchrc with a minimal, sane config
- Removes stale cred_key (if any)
- Deletes ~/.timesketch.token
- Calls timesketch_api_client.config.get_client() to:
    * Prompt for TS password
    * Create a new cred_key + token file
    * Verify by listing sketches

Usage:
source ~/tscli/bin/activate

# Interactive (prompts for password via timesketch_api_client)
python3 processing/tools/reset_timesketch_auth.py \
--host-uri https://timesketch.fcilabs.com \
--username timesketch \
--verify

# Non-interactive (password supplied via env var)
TS_PASSWORD='supersecret' python3 processing/tools/reset_timesketch_auth.py \
--host-uri https://timesketch.fcilabs.com \
--username timesketch \
--verify \
--password-env-var TS_PASSWORD
deactivate
"""

import argparse
import configparser
import os
import sys
from pathlib import Path

try:  # pragma: no cover - tooling host may not have dependency
    from timesketch_api_client import config as ts_config  # type: ignore[import-not-found]
except ImportError as exc:  # pragma: no cover
    raise RuntimeError(
        "timesketch_api_client is required to reset Timesketch authentication. "
        "Install it via processing/install_prereqs.sh."
    ) from exc


def ensure_rc(host_uri: str, username: str, verify: bool) -> Path:
    home = Path.home()
    rc_path = home / ".timesketchrc"

    cfg = configparser.ConfigParser()
    if rc_path.exists():
        cfg.read(rc_path)

    if "timesketch" not in cfg:
        cfg["timesketch"] = {}

    ts = cfg["timesketch"]
    ts["host_uri"] = host_uri
    ts["username"] = username
    ts["auth_mode"] = "userpass"
    ts["verify"] = "False" if not verify else "True"

    # Remove any stale cred_key – it will be regenerated
    if "cred_key" in ts:
        del ts["cred_key"]

    if "cli" not in cfg:
        cfg["cli"] = {}
    cli = cfg["cli"]
    cli.setdefault("output_format", "text")

    with rc_path.open("w") as f:
        cfg.write(f)

    print(f"[+] Wrote config to {rc_path}")
    return rc_path


def delete_token():
    token_path = Path.home() / ".timesketch.token"
    if token_path.exists():
        token_path.unlink()
        print(f"[+] Deleted old token file {token_path}")
    else:
        print("[i] No existing ~/.timesketch.token to delete")


def _write_credentials(rc_path: Path, username: str, password: str) -> None:
    cfg = configparser.ConfigParser()
    cfg.read(rc_path)
    if "credentials" not in cfg:
        cfg["credentials"] = {}
    creds = cfg["credentials"]
    creds["username"] = username
    creds["password"] = password
    with rc_path.open("w") as f:
        cfg.write(f)
    print(f"[+] Wrote credentials for {username} into {rc_path} [credentials] section")


def main():
    parser = argparse.ArgumentParser(
        description="Reset Timesketch CLI/API auth for the current user."
    )
    parser.add_argument(
        "--host-uri",
        required=True,
        help="Timesketch host URI, e.g. https://timesketch.example.com",
    )
    parser.add_argument(
        "--username",
        required=True,
        help="Timesketch username, e.g. timesketch",
    )
    parser.add_argument(
        "--verify",
        action="store_true",
        default=False,
        help="Enable TLS verification (default: disabled, good for self-signed Traefik certs).",
    )
    parser.add_argument(
        "--password-env-var",
        default=None,
        help="Read the Timesketch password from this env var (non-interactive).",
    )

    args = parser.parse_args()

    rc_path = ensure_rc(args.host_uri, args.username, args.verify)
    delete_token()

    password_env = args.password_env_var
    if password_env:
        password = os.environ.get(password_env)
        if not password:
            print(
                f"[!] --password-env-var was set to {password_env}, but that env var is empty or undefined.",
                file=sys.stderr,
            )
            sys.exit(1)
        _write_credentials(rc_path, args.username, password)

    print("[+] About to create a new Timesketch token using your credentials.")
    if password_env:
        print(f"    Using password from ${password_env}; no interactive prompt will occur.")
    else:
        print("    You will be prompted for the Timesketch password now.")
    # Let the library do its normal thing: generate cred_key + token file
    try:
        # This will:
        #  - read ~/.timesketchrc
        #  - prompt for password
        #  - write cred_key to rc
        #  - create ~/.timesketch.token
        client = ts_config.get_client()
    except Exception as e:
        print(f"[!] Failed to obtain Timesketch client: {e}", file=sys.stderr)
        sys.exit(1)

    try:
        sketches = list(client.list_sketches())
        print(f"[+] Success. Connected as user '{args.username}'.")
        print(f"[+] Sketches visible: {len(sketches)}")
    except Exception as e:
        print("[!] Got a client but failed to list sketches. "
              "Auth or API might still be misconfigured.", file=sys.stderr)
        print(f"    Error: {e}", file=sys.stderr)
        sys.exit(1)

    print("[✓] Timesketch CLI/API auth reset complete.")
    print(f"    Config: {rc_path}")
    print("    Token : ~/.timesketch.token")


if __name__ == "__main__":
    main()

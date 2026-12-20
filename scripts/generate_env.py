#!/usr/bin/env python3
"""Generate a local .env file from .env.example with strong random passwords.

Never prints secret values to stdout. Refuses to overwrite an existing .env
unless --force is passed.
"""

from __future__ import annotations

import argparse
import base64
import pathlib
import secrets
import string


def rand_password(length: int = 24) -> str:
    """URL/shell-safe alphanumeric password so it never breaks connection strings."""
    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))


def rand_fernet_key() -> str:
    """Generate a valid Airflow Fernet key (32 random bytes, urlsafe base64)."""
    return base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate .env with random secrets")
    parser.add_argument("--force", action="store_true", help="Overwrite existing .env")
    args = parser.parse_args()

    repo_root = pathlib.Path(__file__).resolve().parent.parent
    example_path = repo_root / ".env.example"
    env_path = repo_root / ".env"

    if not example_path.exists():
        raise SystemExit(f"Missing template: {example_path}")
    if env_path.exists() and not args.force:
        print(f"{env_path.name} already exists. Use --force to regenerate.")
        return 0

    replacements = {
        "BASEROW_ADMIN_PASSWORD": rand_password(24),
        "BASEROW_SECRET_KEY": rand_password(48),
        "CLICKHOUSE_PASSWORD": rand_password(24),
        "POSTGRES_PASSWORD": rand_password(24),
        "AIRFLOW_ADMIN_PASSWORD": rand_password(24),
        "AIRFLOW__CORE__FERNET_KEY": rand_fernet_key(),
        "AIRFLOW__WEBSERVER__SECRET_KEY": rand_password(48),
    }

    out_lines: list[str] = []
    for raw_line in example_path.read_text(encoding="utf-8").splitlines():
        if "=" in raw_line and not raw_line.lstrip().startswith("#"):
            key, val = raw_line.split("=", 1)
            key_s = key.strip()
            if val.strip() == "change_me" and key_s in replacements:
                out_lines.append(f"{key_s}={replacements[key_s]}")
                continue
        out_lines.append(raw_line)

    env_path.write_text("\n".join(out_lines) + "\n", encoding="utf-8")
    print(f"Generated {env_path.name} with random passwords for {len(replacements)} keys.")
    print("Note: .env is gitignored. Secret values were not printed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

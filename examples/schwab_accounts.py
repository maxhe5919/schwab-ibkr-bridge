"""
Print the account hash for each Schwab account linked to your app.

Run it once after `python -m trade_engine.brokers.schwab_login`. Copy the
values into .env:

    SCHWAB_ACCOUNT_NUMBER  the plain account number (the order stream needs it)
    SCHWAB_ACCOUNT_HASH    the encrypted hash (every order URL needs it)

    python examples/schwab_accounts.py
"""

from __future__ import annotations

import requests

import _repo_path  # noqa: F401

from trade_engine.brokers.schwab import SCHWAB_BASE_URL
from trade_engine.config import EngineConfig


def main() -> None:
    cfg = EngineConfig.from_env()
    token = cfg.build_schwab_token_manager().get_access_token_sync()
    response = requests.get(
        f"{SCHWAB_BASE_URL}/accounts/accountNumbers",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        timeout=15,
    )
    response.raise_for_status()
    for row in response.json():
        print(f"SCHWAB_ACCOUNT_NUMBER={row['accountNumber']}")
        print(f"SCHWAB_ACCOUNT_HASH={row['hashValue']}")
        print()


if __name__ == "__main__":
    main()

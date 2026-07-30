"""
scripts/etrade_auth.py — interactive OAuth 1.0a handshake for E*TRADE.

Usage
-----
    python scripts/etrade_auth.py                # production host
    python scripts/etrade_auth.py --sandbox      # sandbox host

Loads ETRADE_CONSUMER_KEY and ETRADE_CONSUMER_SECRET from the environment
(or a .env file at the repo root). Walks the operator through E*TRADE's
three-legged OAuth 1.0a handshake; on success, prints the access token
and secret to STDOUT in .env format. Files are NEVER written
automatically — the operator copies the printed values into the real
.env, away from terminal history if necessary.

Single source of truth
----------------------
This script delegates ALL E*TRADE-specific signing, host selection, and
endpoint URL handling to app.services.etrade_client.EtradeClient. The
four spec'd handshake steps map onto:

    Step 1: EtradeClient.request_oauth_token()
            → returns (request_token, request_token_secret, authorize_url)
    Step 2: operator opens authorize_url in a browser, logs in, copies PIN
    Step 3: input("Enter the verification code: ")
    Step 4: EtradeClient.complete_oauth(...)
            → returns (access_token, access_token_secret)

Validation hits EtradeClient.list_accounts() with the freshly-minted
access token. If E*TRADE ever changes endpoints or signature methods,
EtradeClient is updated and this script gets the fix for free.

E*TRADE-specific notes
----------------------
* Separate consumer keys are issued for sandbox and production; populate
  .env with whichever pair matches the mode you're running. The
  --sandbox flag only changes the API host.
* Access tokens expire at midnight Eastern. Re-run before market open.
* The authorization URL host is always us.etrade.com (regardless of
  sandbox vs. production). EtradeClient builds it.
"""
from __future__ import annotations

import sys
from pathlib import Path

# Ensure the project root is on sys.path before importing from app/.
# Lets the script run as either `python scripts/etrade_auth.py` from
# the repo root, OR `python -m scripts.etrade_auth`.
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

import argparse  # noqa: E402
import asyncio  # noqa: E402
import logging  # noqa: E402
import os  # noqa: E402

from dotenv import load_dotenv  # noqa: E402
from pydantic import SecretStr  # noqa: E402

from app.core.config import Settings  # noqa: E402
from app.services.etrade_client import (  # noqa: E402
    PRODUCTION_BASE,
    SANDBOX_BASE,
    EtradeAuthError,
    EtradeClient,
    EtradeClientError,
)


# Distinct exit codes so shell scripts / CI can branch on failure mode.
_EXIT_OK = 0
_EXIT_USER_ABORT = 1
_EXIT_MISSING_CREDS = 2
_EXIT_REQUEST_TOKEN_FAILED = 3
_EXIT_EMPTY_VERIFIER = 4
_EXIT_ACCESS_TOKEN_FAILED = 5
_EXIT_VALIDATION_FAILED = 6


def _print_401_diagnostic(stage: str) -> None:
    """Hand-curated 401 message — the raw library error is useless to
    an operator. Goes to STDERR so the .env-formatted block on STDOUT
    (printed only on success) stays parseable."""
    print(f"ERROR: 401 Unauthorized at {stage}.", file=sys.stderr)
    print("Likely causes (in decreasing order of frequency):", file=sys.stderr)
    print("  1. The verification PIN was mistyped.", file=sys.stderr)
    print(
        "  2. The PIN expired (E*TRADE PINs are short-lived — usually "
        "< 5 minutes).", file=sys.stderr,
    )
    print(
        "  3. The consumer key/secret are invalid or revoked for this "
        "mode.", file=sys.stderr,
    )
    print(
        "     Sandbox and production keys are issued separately — using",
        file=sys.stderr,
    )
    print(
        "     sandbox keys without --sandbox, or vice versa, fails here.",
        file=sys.stderr,
    )
    print(
        "  4. System clock skew — OAuth 1.0a HMAC signatures are "
        "timestamp-bound.", file=sys.stderr,
    )
    print(
        "     If your clock is off by > 5 min, re-sync NTP and retry.",
        file=sys.stderr,
    )
    print("Re-run the script to start a fresh handshake.", file=sys.stderr)


def _is_401(exc: Exception) -> bool:
    """Best-effort detection: did this exception come from a 401?
    EtradeAuthError wraps 401s; the message includes the status."""
    msg = str(exc).lower()
    return "401" in msg or "unauthorized" in msg


def _build_bootstrap_settings(
    *, consumer_key: str, consumer_secret: str, sandbox: bool
) -> Settings:
    """Build a Settings instance via model_construct — bypassing
    pydantic-settings' env-loading + validation pass.

    Why bypass: a previously-completed handshake will have left
    ETRADE_ACCESS_TOKEN / ETRADE_ACCESS_SECRET in .env, which Settings()
    rejects (extra='forbid'). Bootstrap scripts must run successfully
    EVEN WHEN the env contains extra runtime variables they don't care
    about. model_construct populates the three fields EtradeClient
    actually reads; everything else takes its declared default.

    This is the documented Pydantic v2 escape hatch for trusted-input
    construction. It's safe here because the inputs are produced inside
    this same script from explicit argparse + os.environ reads.
    """
    return Settings.model_construct(
        ETRADE_CONSUMER_KEY=SecretStr(consumer_key),
        ETRADE_CONSUMER_SECRET=SecretStr(consumer_secret),
        # Placeholders — the handshake mints these tokens; we don't
        # have them yet at bootstrap time. EtradeClient treats empty
        # SecretStr / empty account_id_key as None internally so the
        # AsyncOAuth1Client signs the request_token call without them.
        ETRADE_ACCESS_TOKEN=SecretStr(""),
        ETRADE_ACCESS_SECRET=SecretStr(""),
        ETRADE_ACCOUNT_ID_KEY="",
        IS_SANDBOX_MODE=sandbox,
    )


async def _run_handshake(*, sandbox: bool) -> int:
    consumer_key = os.environ.get("ETRADE_CONSUMER_KEY")
    consumer_secret = os.environ.get("ETRADE_CONSUMER_SECRET")
    if not consumer_key or not consumer_secret:
        print(
            "ERROR: ETRADE_CONSUMER_KEY and ETRADE_CONSUMER_SECRET must "
            "be set in the environment or a .env file at the repo root.",
            file=sys.stderr,
        )
        print(
            "Hint: --sandbox uses the same env vars; populate them with "
            "your sandbox credentials before running with --sandbox.",
            file=sys.stderr,
        )
        return _EXIT_MISSING_CREDS

    settings = _build_bootstrap_settings(
        consumer_key=consumer_key,
        consumer_secret=consumer_secret,
        sandbox=sandbox,
    )
    api_base = SANDBOX_BASE if sandbox else PRODUCTION_BASE
    mode = "SANDBOX" if sandbox else "PRODUCTION"
    print(f"Mode:     {mode}")
    print(f"API host: {api_base}")
    print()

    accounts: list[dict] = []

    async with EtradeClient(settings=settings) as client:
        # ── Step 1: request token + authorize URL ───────────────────
        print("Step 1: requesting temporary OAuth token from E*TRADE...")
        try:
            request_token, request_token_secret, authorize_url = (
                await client.request_oauth_token()
            )
        except EtradeAuthError as exc:
            if _is_401(exc):
                _print_401_diagnostic("request_token")
            else:
                print(
                    f"ERROR: request_token failed: {exc}",
                    file=sys.stderr,
                )
            return _EXIT_REQUEST_TOKEN_FAILED
        except EtradeClientError as exc:
            print(
                f"ERROR: request_token client error: {exc}",
                file=sys.stderr,
            )
            return _EXIT_REQUEST_TOKEN_FAILED

        print("  request token received")
        print()

        # ── Step 2: print authorize URL ─────────────────────────────
        print("Step 2: open this URL in your browser to authorize:")
        print()
        print(f"    {authorize_url}")
        print()
        print(
            "Log in, click 'Accept', and copy the 5-character verification "
            "code shown on the next page."
        )
        print()

        # ── Step 3: read verifier ───────────────────────────────────
        try:
            verifier = input("Enter the verification code: ").strip()
        except (EOFError, KeyboardInterrupt):
            print("\nAborted.", file=sys.stderr)
            return _EXIT_USER_ABORT

        if not verifier:
            print(
                "ERROR: verification code cannot be empty.",
                file=sys.stderr,
            )
            return _EXIT_EMPTY_VERIFIER
        print()

        # ── Step 4: exchange verifier for access token ──────────────
        print("Step 4: exchanging verifier for access token...")
        try:
            access_token, access_token_secret = await client.complete_oauth(
                request_token=request_token,
                request_token_secret=request_token_secret,
                verifier=verifier,
            )
        except EtradeAuthError as exc:
            if _is_401(exc):
                _print_401_diagnostic("access_token")
            else:
                print(
                    f"ERROR: access_token failed: {exc}",
                    file=sys.stderr,
                )
            return _EXIT_ACCESS_TOKEN_FAILED
        except EtradeClientError as exc:
            print(
                f"ERROR: access_token client error: {exc}",
                file=sys.stderr,
            )
            return _EXIT_ACCESS_TOKEN_FAILED

        print("  access token received")
        print()

        # ── Validation: list accounts ──────────────────────────────
        # complete_oauth() updated the underlying signing client; the
        # next call signs with the freshly-minted access token.
        print("Validating tokens against /v1/accounts/list.json ...")
        try:
            accounts = await client.list_accounts()
        except EtradeClientError as exc:
            print(
                f"ERROR: /v1/accounts validation call failed: {exc}",
                file=sys.stderr,
            )
            return _EXIT_VALIDATION_FAILED

        print(f"  /v1/accounts returned {len(accounts)} account(s)")
        for a in accounts:
            print(
                f"      accountId={a.get('accountId', '?')} "
                f"accountIdKey={a.get('accountIdKey', '?')} "
                f"type={a.get('accountType', '?')} "
                f"institution={a.get('institutionType', '?')}"
            )
        print()

    # ── Output: .env-formatted credentials ──────────────────────────
    sep = "=" * 70
    print(sep)
    print("SUCCESS — paste these lines into your .env (do NOT commit them):")
    print(sep)
    print()
    print(f"ETRADE_ACCESS_TOKEN={access_token}")
    print(f"ETRADE_ACCESS_SECRET={access_token_secret}")
    print()
    if accounts:
        first_key = accounts[0].get("accountIdKey", "")
        if first_key:
            print(
                "# accountIdKey of the first account "
                "(verify before pasting if you have multiple):"
            )
            print(f"# ETRADE_ACCOUNT_ID_KEY={first_key}")
            print()
    print("Reminders:")
    print("  - E*TRADE access tokens expire at midnight Eastern.")
    print("  - Re-run this script the morning of each trading day.")
    print("  - Do NOT commit .env to git.")

    return _EXIT_OK


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Interactive E*TRADE OAuth 1.0a handshake.",
    )
    parser.add_argument(
        "--sandbox",
        action="store_true",
        help=(
            "Use the E*TRADE sandbox API host. Without this flag the "
            "production host is used. The same ETRADE_CONSUMER_KEY/SECRET "
            "env vars are read; populate .env with the appropriate sandbox "
            "or production credentials before running."
        ),
    )
    args = parser.parse_args()

    load_dotenv()  # populate os.environ from .env if present

    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    try:
        return asyncio.run(_run_handshake(sandbox=args.sandbox))
    except KeyboardInterrupt:
        print("\nAborted.", file=sys.stderr)
        return _EXIT_USER_ABORT


if __name__ == "__main__":
    sys.exit(main())

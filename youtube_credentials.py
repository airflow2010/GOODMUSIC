"""Local operator tool. Never imported by the application or packaged for Cloud Run."""

import argparse
import os
from pathlib import Path

from ingestion import (CLIENT_SECRETS_FILE, TOKEN_FILE, YOUTUBE_SCOPES,
                       get_youtube_service, save_youtube_token)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--trusted-pickle", type=Path,
                        help="Convert only your own trusted local token. Pickle can execute code.")
    action.add_argument("--authorize", action="store_true", help="Start a local browser login.")
    action.add_argument("--check", action="store_true", help="Read the connected YouTube channel.")
    args = parser.parse_args()
    if "K_SERVICE" in os.environ:
        parser.error("Use this tool locally.")
    if args.check:
        service = get_youtube_service()
        if not service:
            parser.error("No valid token available.")
        channels = service.channels().list(part="id", mine=True).execute().get("items", [])
        if not channels:
            parser.error("No connected channel.")
        print("Channel ID:", channels[0]["id"])
        return
    if Path(TOKEN_FILE).exists():
        parser.error("Move the existing token.json to a secure backup before proceeding.")
    if args.trusted_pickle:
        import pickle
        with args.trusted_pickle.open("rb") as source:
            creds = pickle.load(source)
    else:
        from google_auth_oauthlib.flow import InstalledAppFlow
        flow = InstalledAppFlow.from_client_secrets_file(CLIENT_SECRETS_FILE, YOUTUBE_SCOPES)
        creds = flow.run_local_server(port=8080, timeout_seconds=180, prompt="consent")
    save_youtube_token(creds)
    print("Saved token.json locally. Run with --check to verify the channel.")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        raise SystemExit(f"Credential operation failed ({type(error).__name__}).") from None

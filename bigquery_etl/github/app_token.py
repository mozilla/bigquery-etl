"""Print a GitHub App installation token, e.g. for jobs outside GitHub Actions.

Reads the App's client ID and private key from GITHUB_APP_CLIENT_ID and
GITHUB_APP_PRIVATE_KEY. The token expires after an hour.
"""

import os
import time
from argparse import ArgumentParser

import jwt
import requests

GITHUB_API = "https://api.github.com"


def _check(response: requests.Response) -> requests.Response:
    """Raise with GitHub's error message, which raise_for_status leaves out."""
    if not response.ok:
        raise RuntimeError(
            f"{response.request.method} {response.url} failed with "
            f"{response.status_code}: {response.text}"
        )
    return response


def app_token(
    repos: list[str], permissions: dict[str, str], client_id: str, private_key: str
) -> str:
    """Return a token for the App's installation on repos (owner/name, same owner)."""
    now = int(time.time())
    # iat is backdated for clock drift; GitHub allows at most 10 minutes
    app_jwt = jwt.encode(
        {"iat": now - 60, "exp": now + 540, "iss": client_id},
        private_key,
        algorithm="RS256",
    )
    headers = {
        "Authorization": f"Bearer {app_jwt}",
        "Accept": "application/vnd.github+json",
    }
    installation = _check(
        requests.get(
            f"{GITHUB_API}/repos/{repos[0]}/installation", headers=headers, timeout=30
        )
    )
    response = _check(
        requests.post(
            f"{GITHUB_API}/app/installations/{installation.json()['id']}/access_tokens",
            headers=headers,
            json={
                "repositories": [repo.split("/", 1)[1] for repo in repos],
                "permissions": permissions,
            },
            timeout=30,
        )
    )
    return response.json()["token"]


def main():
    """Print a token for the repos and permissions given as arguments."""
    parser = ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo", action="append", required=True, help="owner/name, repeatable"
    )
    parser.add_argument(
        "--permission",
        action="append",
        default=[],
        help="name=level, e.g. contents=write, repeatable",
    )
    args = parser.parse_args()
    if len({repo.split("/", 1)[0] for repo in args.repo}) > 1:
        parser.error("all repos must have the same owner")
    if bad := [p for p in args.permission if "=" not in p]:
        parser.error(f"permissions must be name=level: {', '.join(bad)}")
    permissions = dict(p.split("=", 1) for p in args.permission)
    print(
        app_token(
            args.repo,
            permissions,
            os.environ["GITHUB_APP_CLIENT_ID"],
            os.environ["GITHUB_APP_PRIVATE_KEY"],
        )
    )


if __name__ == "__main__":
    main()

from unittest.mock import patch

import jwt
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from bigquery_etl.github.app_token import app_token


def test_app_token():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()

    with (
        patch("bigquery_etl.github.app_token.requests.get") as get,
        patch("bigquery_etl.github.app_token.requests.post") as post,
    ):
        get.return_value.json.return_value = {"id": 7}
        post.return_value.json.return_value = {"token": "ghs_x"}

        token = app_token(
            ["mozilla/bigquery-etl", "mozilla/private-bigquery-etl"],
            {"contents": "write"},
            "client-id",
            pem,
        )

    assert token == "ghs_x"
    assert get.call_args.args[0].endswith("/repos/mozilla/bigquery-etl/installation")
    assert post.call_args.args[0].endswith("/app/installations/7/access_tokens")
    assert post.call_args.kwargs["json"] == {
        "repositories": ["bigquery-etl", "private-bigquery-etl"],
        "permissions": {"contents": "write"},
    }
    # signed with the App's key
    bearer = post.call_args.kwargs["headers"]["Authorization"].removeprefix("Bearer ")
    claims = jwt.decode(bearer, key.public_key(), algorithms=["RS256"])
    assert claims["iss"] == "client-id"
    assert claims["exp"] - claims["iat"] <= 600

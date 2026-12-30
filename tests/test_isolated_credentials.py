"""Offline tests of the isolated OAuth boundary using the installed google-auth."""
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import os
from unittest.mock import patch

import pytest

from titan.storage.gdrive import GDriveConfig, build_drive_service


FULL = "https://www.googleapis.com/auth/drive"
FILE = FULL + ".file"


def grant(scope=FILE, token="fixture-token"):
    expiry = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=1)
    info = {"scope": scope} if scope is not None else {}
    return token, "next-refresh", expiry, info, None


@pytest.fixture
def auth():
    env = dict(GDRIVE_ROOT_FOLDER_ID="fixture-root", GDRIVE_CLIENT_ID="fixture-client",
               GDRIVE_CLIENT_SECRET="fixture-secret", GDRIVE_REFRESH_TOKEN="fixture-refresh",
               TITAN_P0_ISOLATED="1")
    with patch.dict(os.environ, env, clear=True), \
            patch("google.oauth2.reauth.refresh_grant", return_value=grant()) as refresh, \
            patch("googleapiclient.discovery.build", side_effect=lambda *a, **kw: kw["credentials"]) as build:
        yield GDriveConfig.from_env(), refresh, build


@pytest.mark.parametrize("marker", [
    {"TITAN_P0_ISOLATED": "1"},
    {"CLOUD_RUN_JOB": "titan-run-evening-isolated"},
    {"TITAN_P0_ISOLATED_PARENT_ID": "fixture-parent"},
])
def test_isolation_marker_alone_requests_only_drive_file(auth, marker):
    config, refresh, _ = auth
    del os.environ["TITAN_P0_ISOLATED"]
    os.environ.update(marker)
    creds = build_drive_service(config)
    assert creds.valid and creds.granted_scopes == [FILE]
    assert refresh.call_args.kwargs["scopes"] == [FILE]
    assert refresh.call_args.args[3] == config.client_id
    headers = {}
    creds.before_request(None, "GET", "https://example.invalid/", headers)
    assert headers["authorization"] == "Bearer fixture-token"
    refresh.assert_called_once()


@pytest.mark.parametrize("scope", [None, "", FULL, FILE + " " + FULL, FILE + " openid", FULL + ".readonly"],
                         ids=["absent", "empty", "full", "combined", "additional", "different"])
def test_unverified_initial_grant_never_constructs_a_service(auth, scope):
    config, refresh, build = auth
    refresh.return_value = grant(scope)
    with pytest.raises(ValueError, match="isolated Drive grant"):
        build_drive_service(config)
    refresh.assert_called_once()
    build.assert_not_called()


@pytest.mark.parametrize("scope", [None, FILE + " " + FULL], ids=["omitted", "expanded"])
def test_later_refresh_cannot_inherit_old_grant_or_expose_unverified_token(auth, scope):
    config, refresh, _ = auth
    creds = build_drive_service(config)
    refresh.return_value = grant(scope, "unsafe")
    creds.expiry = datetime(2000, 1, 1)
    headers = {}
    with pytest.raises(ValueError, match="isolated Drive grant"):
        creds.before_request(None, "GET", "https://example.invalid/", headers)
    assert not creds.valid and creds.token is None and creds.granted_scopes is None
    assert "authorization" not in headers
    with pytest.raises(ValueError):
        creds.refresh(None)
    assert refresh.call_count == 2


def test_later_verified_refresh_uses_rotated_token_and_narrow_scope(auth):
    config, refresh, _ = auth
    creds = build_drive_service(config)
    refresh.return_value = grant(token="replacement")
    creds.refresh(None)
    assert creds.valid and creds.token == "replacement"
    assert refresh.call_args.args[2] == "next-refresh"
    assert refresh.call_args.kwargs["scopes"] == [FILE]


def test_substituted_client_refused_before_token_request(auth):
    config, refresh, build = auth
    with pytest.raises(ValueError, match="isolated Drive credentials"):
        build_drive_service(replace(config, client_id="another-client"))
    refresh.assert_not_called()
    build.assert_not_called()


def test_changed_client_before_refresh_cannot_downgrade_to_full_scope(auth):
    config, refresh, _ = auth
    creds = build_drive_service(config)
    os.environ["GDRIVE_CLIENT_ID"] = "another-client"
    with pytest.raises(ValueError, match="isolated Drive credentials"):
        creds.refresh(None)
    assert not creds.valid
    refresh.assert_called_once()


def test_regular_pipeline_keeps_its_existing_oauth_scope(auth):
    config, refresh, _ = auth
    os.environ.update(TITAN_P0_ISOLATED="0", CLOUD_RUN_JOB="titan-run-evening")
    refresh.return_value = grant(FULL)
    creds = build_drive_service(config)
    assert creds.valid and creds.granted_scopes == [FULL]
    assert refresh.call_args.kwargs["scopes"] == [FULL]


def test_real_drive_transport_sends_only_verified_token_without_network():
    import httplib2

    env = dict(GDRIVE_ROOT_FOLDER_ID="fixture-root", GDRIVE_CLIENT_ID="fixture-client",
               GDRIVE_CLIENT_SECRET="fixture-secret", GDRIVE_REFRESH_TOKEN="fixture-refresh",
               TITAN_P0_ISOLATED="1")
    reply = httplib2.Response({"status": "200", "content-type": "application/json"}), b'{"id":"fixture-root"}'
    with patch.dict(os.environ, env, clear=True), \
            patch("socket.socket.connect", side_effect=AssertionError("outbound connection")), \
            patch("google.oauth2.reauth.refresh_grant", side_effect=[grant(), grant(None)]) as refresh, \
            patch.object(httplib2.Http, "request", return_value=reply) as transport:
        service = build_drive_service(GDriveConfig.from_env())
        result = service.files().get(fileId="fixture-root", fields="id").execute(num_retries=0)
        assert result == {"id": "fixture-root"}
        assert transport.call_args.kwargs["headers"]["authorization"] == "Bearer fixture-token"
        service._http.credentials.expiry = datetime(2000, 1, 1)
        with pytest.raises(ValueError, match="isolated Drive grant"):
            service.files().get(fileId="fixture-root", fields="id").execute(num_retries=0)
        transport.assert_called_once()
        assert refresh.call_count == 2

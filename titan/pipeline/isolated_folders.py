"""Read-only folder checks for the isolated evening producer, before reserving work."""

from titan.pipeline.execution_identity import require_test_resource
from titan.storage.gdrive import FOLDER_MIME


def _folder(service, ident, parent=None):
    require_test_resource(ident)
    row = service.files().get(
        fileId=ident, supportsAllDrives=True,
        fields="id,mimeType,parents,trashed,shortcutDetails,shared,ownedByMe,isAppAuthorized,"
               "capabilities(canAddChildren)",
    ).execute(num_retries=0)
    if (not isinstance(row, dict) or row.get("id") != ident or row.get("mimeType") != FOLDER_MIME
            or row.get("trashed") is not False or "shortcutDetails" in row
            or row.get("ownedByMe") is not True or row.get("shared") is not False
            or row.get("isAppAuthorized") is not True
            or not isinstance(row.get("capabilities"), dict)
            or row["capabilities"].get("canAddChildren") is not True):
        raise ValueError("Unverified isolated Drive folder")
    parents = row.get("parents")
    if parent is not None:
        if parents != [parent]:
            raise ValueError("Incorrect isolated Drive parent")
    elif parents is not None:
        # The test app may not see the My Drive root above its approved parent.
        if not isinstance(parents, list) or len(parents) != 1 or parents[0] == ident:
            raise ValueError("Unexpected isolation boundary")
        require_test_resource(parents[0])


def evening_paths(day):
    """Pre-provision these paths with the test app. No run-time folder creation."""
    from titan.ingest.orchestrator import BSE_EOD_DATASETS

    for name in ("execution_identity", "ledger", "frozen", "pdf", "processed", "eod_history",
                 "frozen_index", "withheld_reviews", "preliminary_reviews", "preliminary_index"):
        yield (name,)
    yield ("filing_evidence", "bse_v1")
    yield ("staging", "pipeline-evening", day)
    for step in ("nse_market_data", "nse_reports", "nse_deals", "bse_bhavcopy", "reference_data"):
        yield ("staging", "ingest-eod", day, step)
    # Bhavcopy obtains a separate calendar before choosing a price date.
    # Even a denied calendar request leaves its own manifest for staging.
    yield ("staging", "ingest-eod", day, "bse_bhavcopy", "calendar")
    for dataset in BSE_EOD_DATASETS:
        yield ("staging", "ingest-eod", day, "bse_data", dataset)


def require_isolated_folders(client, env, day):
    """Verify the approved sibling data and selection folders, then all expected paths."""
    parent, root, control = (env[k] for k in ("TITAN_P0_ISOLATED_PARENT_ID",
                                              "GDRIVE_ROOT_FOLDER_ID", "TITAN_P0_CONTROL_FOLDER_ID"))
    if client.root_folder_id != root or not client._isolated:
        raise ValueError("Incorrect isolated Drive client")
    _folder(client.service, parent)
    _folder(client.service, root, parent)
    _folder(client.service, control, parent)
    seen = {root, control, parent, env["TITAN_P0_WITHDRAWALS_ID"]}
    paths = {(): root}
    for segments in evening_paths(day):
        for i, name in enumerate(segments):
            key = segments[:i+1]
            if key not in paths:
                child = client.ensure_folder(name, parent_id=paths[segments[:i]])
                if child in seen:
                    raise ValueError("Conflicting isolated Drive destinations")
                seen.add(child)
                paths[key] = child

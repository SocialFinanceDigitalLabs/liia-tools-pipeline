from dagster import AssetKey, DagsterEventType, EventRecordsFilter
from fs import open_fs


def get_file_state(folder_location, files):
    state = {}

    with open_fs(folder_location) as filesystem:
        for file_path in files:
            modified = filesystem.getinfo(
                file_path,
                namespaces=["details"],
            ).modified

            state[file_path] = modified.isoformat()

    return state


def load_retention_deletions(instance, run_id):
    """Read retention-deleted filenames from Dagster events."""

    records = instance.get_event_records(
        EventRecordsFilter(
            event_type=DagsterEventType.ASSET_OBSERVATION,
            asset_key=AssetKey("retention_deleted_file"),
        )
    )

    deleted_files = set()

    for record in records:
        if record.event_log_entry.run_id != run_id:
            continue

        observation = record.asset_observation
        filename = observation.metadata["filename"].value

        deleted_files.add(filename)

    return deleted_files

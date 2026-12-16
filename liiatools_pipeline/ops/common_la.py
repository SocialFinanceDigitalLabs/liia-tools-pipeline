from os.path import basename, relpath
from typing import List, Tuple

import fs.errors
from dagster import In, Out, get_dagster_logger, op
from decouple import config as env_config
from fs import open_fs
from fs.base import FS

from liiatools.annex_a_pipeline.spec import load_schema as load_schema_annex_a
from liiatools.annex_a_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_annex_a,
)
from liiatools.cans_pipeline.spec import load_schema as load_schema_cans
from liiatools.cans_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_cans,
)
from liiatools.cin_census_pipeline.spec import load_schema as load_schema_cin
from liiatools.cin_census_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_cin,
)
from liiatools.common import pipeline as pl
from liiatools.common.archive import DataframeArchive
from liiatools.common.checks import check_year_within_range
from liiatools.common.constants import SessionNames
from liiatools.common.data import ErrorContainer, FileLocator
from liiatools.common.reference import authorities
from liiatools.common.stream_errors import StreamError
from liiatools.common.transform import degrade_data, enrich_data, prepare_export
from liiatools.csww_pipeline.spec import load_schema as load_schema_csww
from liiatools.csww_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_csww,
)
from liiatools.placements_standard_pipeline.spec import (
    load_schema as load_schema_placements_standard,
)
from liiatools.placements_standard_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_placements_standard,
)
from liiatools.pnw_census_pipeline.spec import load_schema as load_schema_pnw_census
from liiatools.pnw_census_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_pnw_census,
)
from liiatools.school_census_pipeline.spec import (
    load_schema as load_schema_school_census,
)
from liiatools.school_census_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_school_census,
)
from liiatools.ssda903_pipeline.spec import load_schema as load_schema_ssda903
from liiatools.ssda903_pipeline.stream_pipeline import (
    task_cleanfile as task_cleanfile_ssda903,
)
from liiatools_pipeline.assets.common import (
    pipeline_config,
    shared_folder,
    workspace_folder,
)
from liiatools_pipeline.ops.common_config import CleanConfig
from liiatools_pipeline.resources.hashing import HashingSecretResource
from liiatools_pipeline.util.utility import opendir_location

log = get_dagster_logger(__name__)


@op(
    out={
        "session_folder": Out(FS),
        "session_id": Out(str),
        "incoming_files": Out(List[FileLocator]),
    }
)
def create_session_folder(config: CleanConfig) -> Tuple[FS, str, List[FileLocator]]:
    log.info("Creating Session Folder...")
    session_folder, session_id = pl.create_session_folder(
        workspace_folder(), SessionNames
    )
    log.info(f"Session folder id: {session_id}")
    incoming_files = pl.move_files_for_processing(
        open_fs(config.dataset_folder), session_folder
    )

    return session_folder, session_id, incoming_files


@op(
    out={"current": Out(DataframeArchive)},
)
def open_current(config: CleanConfig) -> DataframeArchive:
    log.info("Opening Current folder...")
    current_folder = workspace_folder().makedirs("current", recreate=True)
    current = DataframeArchive(current_folder, pipeline_config(config), config.dataset)
    return current


@op(
    ins={
        "session_folder": In(FS),
        "incoming_files": In(List[FileLocator]),
        "current": In(DataframeArchive),
        "session_id": In(str),
    },
)
def process_files(
    session_folder: FS,
    incoming_files: List[FileLocator],
    current: DataframeArchive,
    session_id: str,
    config: CleanConfig,
    hashing_secret: HashingSecretResource,
):
    la_name = authorities.get_by_code(config.input_la_code)
    log.info(f"Processing {config.dataset} {la_name} files...")

    error_report = ErrorContainer()
    current_path = f"{config.input_la_code}/{config.dataset}"
    if current.fs.isdir(current_path):
        log.info(f"Removing existing {la_name} {config.dataset} data...")
        current_files = current.fs.listdir(current_path)
        for file in current_files:
            current.fs.remove(f"{current_path}/{file}")

    output_config = pipeline_config(config)
    la_signed_dict = output_config.la_signed[la_name]
    la_profiles = [k for k, v in la_signed_dict.items() if v == "Yes"]
    if len(la_profiles) == 0:
        log.info(f"{la_name} is not signed up for {config.dataset} data processing.")
        error_report.append(
            dict(
                type="NotSigned",
                message=f"{la_name} is not signed up for {config.dataset} data processing.",
            )
        )
    else:
        log.info(f"{la_name} is signed for {config.dataset} data processing.")

        for file_locator in incoming_files:
            errors_count = len(error_report)

            log.info(f"Processing file {la_name} {basename(file_locator.name)}")
            uuid = file_locator.meta["uuid"]
            year = pl.discover_year(file_locator)
            if year is None:
                error_report.append(
                    dict(
                        type="MissingYear",
                        message="Could not find a year in the filename or path",
                        filename=file_locator.name,
                        uuid=uuid,
                    )
                )
                continue
            log.info(f"Discovered year in {la_name} {basename(file_locator.name)}")

            if (
                check_year_within_range(
                    year, max(output_config.retention_period.values())
                )
                is False
            ):
                error_report.append(
                    dict(
                        type="RetentionPeriod",
                        message="This file is not within the year ranges of data retention policy",
                        filename=file_locator.name,
                        uuid=uuid,
                    )
                )
                continue
            log.info(
                f"Year in {la_name} {basename(str(file_locator.name))} is within retention period"
            )

            if config.input_la_code is None:
                error_report.append(
                    dict(
                        type="MissingLA",
                        message="Could not find a local authority in the filename or path",
                        filename=file_locator.name,
                        uuid=uuid,
                    )
                )
                continue
            log.info(
                f"Local authority code found in {la_name} {basename(str(file_locator.name))}"
            )

            month = None
            if config.dataset in [
                "annex_a",
                "pnw_census",
                "cans",
                "placements_standard",
            ]:
                month = pl.discover_month(file_locator)
                if month is None:
                    error_report.append(
                        dict(
                            type="MissingMonth",
                            message="Could not find a month in the filename or path",
                            filename=file_locator.name,
                            uuid=uuid,
                        )
                    )
                    continue
                log.info(f"Month found in {la_name} {basename(str(file_locator.name))}")

            term = None
            school_type = None
            if config.dataset == "school_census":
                term = pl.discover_term(file_locator)
                if term is None:
                    error_report.append(
                        dict(
                            type="MissingTerm",
                            message="Could not find a term in the filename or path",
                            filename=file_locator.name,
                            uuid=uuid,
                        )
                    )
                    continue
                log.info(f"Term found in {la_name} {basename(file_locator.name)}")

                # Optionally look for acad/la within filename based on config
                school_type_flag = any(
                    col.enrich == "school_type"
                    for table in output_config.table_list
                    for col in table.columns
                )
                if school_type_flag:
                    school_type = pl.discover_school_type(file_locator)
                    if school_type is None:
                        error_report.append(
                            dict(
                                type="MissingSchoolType",
                                message="Could not find a school type (acad or la) in the filename",
                                filename=file_locator.name,
                                uuid=uuid,
                            )
                        )
                    else:
                        log.info(
                            f"School type found in {la_name} {basename(file_locator.name)}"
                        )

            identifier = None
            if config.dataset in ["cans"]:
                identifier = pl.discover_identifier(file_locator)
                if identifier is None:
                    error_report.append(
                        dict(
                            type="MissingIdentifier",
                            message="Could not find an identifier in the filename or path",
                            filename=file_locator.name,
                            uuid=uuid,
                        )
                    )
                    continue
                log.info(
                    f"Identifier found in {la_name} {basename(str(file_locator.name))}"
                )

            try:
                schema = (
                    globals()[f"load_schema_{config.dataset}"]()
                    if config.dataset in ["cans"]
                    else globals()[f"load_schema_{config.dataset}"](year, term)
                    if config.dataset == "school_census"
                    else globals()[f"load_schema_{config.dataset}"](year, month)
                    if config.dataset == "pnw_census"
                    else globals()[f"load_schema_{config.dataset}"](
                        year, month, output_config.input_schema_version
                    )
                    if config.dataset == "placements_standard"
                    else globals()[f"load_schema_{config.dataset}"](year)
                )
            except KeyError:
                log.error(
                    f"Schema for dataset {config.dataset} not found. Skipping file {la_name} {basename(file_locator.name)}"
                )
                continue
            log.info(
                f"{config.dataset} schema loaded for {la_name} {basename(file_locator.name)}"
            )

            metadata = dict(
                year=year,
                month=month,
                term=term,
                schema=schema,
                la_code=config.input_la_code,
                school_type=school_type,
            )

            try:
                cleanfile_result = (
                    globals()[f"task_cleanfile_{config.dataset}"](
                        file_locator, schema, output_config, logger=log
                    )
                    if config.dataset in ["cin", "cans"]
                    else globals()[f"task_cleanfile_{config.dataset}"](
                        file_locator, schema, logger=log
                    )
                )
            except StreamError as e:
                error_report.append(
                    dict(
                        type="StreamError",
                        message=str(e),
                        filename=file_locator.name,
                        uuid=uuid,
                    )
                )
                continue
            log.info(
                f"Cleanfile task completed for {la_name} {basename(str(file_locator.name))}"
            )

            cleanfile_result.data = prepare_export(
                cleanfile_result.data, output_config, la_profiles
            )

            cleanfile_result.data.export(
                session_folder.opendir(SessionNames.CLEANED_FOLDER),
                file_locator.meta["uuid"] + "_",
                "parquet",
            )
            error_report.extend(cleanfile_result.errors)

            log.info(f"Cleanfile exported for {la_name} {basename(file_locator.name)}")

            enrich_result = enrich_data(cleanfile_result.data, output_config, metadata)
            enrich_result.data.export(
                session_folder.opendir(SessionNames.ENRICHED_FOLDER),
                file_locator.meta["uuid"] + "_",
                "parquet",
            )
            error_report.extend(enrich_result.errors)

            log.info(f"Enrichfile exported for {la_name} {basename(file_locator.name)}")

            # Evaluate whether degrade step should occur
            degrade_flag = all(output_config.degrade_at_clean.values())
            if degrade_flag:
                degraded_result = degrade_data(
                    enrich_result.data, output_config, metadata, hashing_secret.key
                )
                degraded_result.data.export(
                    session_folder.opendir(SessionNames.DEGRADED_FOLDER),
                    file_locator.meta["uuid"] + "_",
                    "parquet",
                )
                error_report.extend(degraded_result.errors)
                current.add(
                    degraded_result.data,
                    config.input_la_code,
                    year,
                    month,
                    term,
                    school_type,
                    identifier,
                )

                log.info(
                    f"Degraded file exported for {la_name} {basename(file_locator.name)}"
                )
            else:
                log.info(
                    f"Skipping degrade step for {la_name} {basename(file_locator.name)}"
                )
                current.add(
                    enrich_result.data,
                    config.input_la_code,
                    year,
                    month,
                    term,
                    school_type,
                    identifier,
                )

            error_report.extend(current.deduplicate(cleanfile_result.data).errors)
            if len(error_report) == errors_count:
                error_report.append(
                    dict(
                        type="NoErrors",
                        message="No errors found",
                        filename=file_locator.name,
                        uuid=uuid,
                    )
                )

            error_report.set_property("filename", file_locator.name)
            error_report.set_property("uuid", uuid)
            log.info(
                f"Finished processing {la_name} {basename(file_locator.name)} errors"
            )

    log.info(f"Writing error report for {config.input_la_code} {config.dataset}")
    error_report.set_property("session_id", session_id)
    error_report_name = (
        f"{config.input_la_code}_{config.dataset}_{session_id}_error_report.csv"
        if config.input_la_code is not None
        else f"{config.dataset}_{session_id}_error_report.csv"
    )

    destination_logs = shared_folder().makedirs("logs", recreate=True)
    incoming_logs = open_fs(config.la_folder).makedirs("logs", recreate=True)
    log_locations = [session_folder, destination_logs, incoming_logs]

    for location in log_locations:
        with location.open(error_report_name, "w") as FILE:
            error_report.to_dataframe().to_csv(FILE, index=False)

    log.info(f"Error report for {config.input_la_code} written for {config.dataset}")


@op()
def move_current_view_la():
    current_folder = opendir_location(workspace_folder(), "current")
    if current_folder is not None:
        destination_folder = shared_folder().makedirs("current", recreate=True)
        destination_folder.removetree("/")
        pl.move_files_for_sharing(current_folder, destination_folder)
    else:
        raise fs.errors.ResourceNotFound(
            f"Current folder not found in {workspace_folder()}"
        )


@op(
    ins={"current": In(DataframeArchive)},
)
def create_concatenated_view(current: DataframeArchive, config: CleanConfig):
    concat_folder = shared_folder().makedirs(
        f"concatenated/{config.dataset}", recreate=True
    )
    existing_files = concat_folder.listdir("/")

    for la_code in authorities.codes:
        la_files_regex = f"{la_code}_{config.dataset}_"
        log.info(f"Removing files with regex: {la_files_regex}")
        pl.remove_files(la_files_regex, existing_files, concat_folder)
        log.info(f"Successfully removed files")

        if config.dataset == "annex_a":
            concat_data = current.current(la_code, deduplicate_mode="N")
        else:
            concat_data = current.current(la_code)

        if concat_data:
            log.info("Exporting concatenated data")
            concat_data.export(concat_folder, f"{la_code}_{config.dataset}_", "csv")


@op(
    ins={
        "session_folder": In(FS),
        "incoming_files": In(List[FileLocator]),
        "session_id": In(str),
    },
)
def delete_old_files(
    session_folder: FS,
    session_id: str,
    incoming_files: List[FileLocator],
    config: CleanConfig,
):
    """
    Delete incoming files outside the configured retention period and generate
    a CSV report of successfully deleted files.

    Files without a detectable year are logged and skipped. Files within the
    retention period are left unchanged.

    Args:
        session_folder: Filesystem location for the current session.
        session_id: Unique identifier for the current session.
        incoming_files: List of incoming files to check against retention rules.
        config: Configuration containing the LA, dataset and folder locations.
    """
    output_config = pipeline_config(config)
    retention_report = ErrorContainer()

    for file_locator in incoming_files:
        uuid = file_locator.meta["uuid"]

        year = pl.discover_year(file_locator)
        log.info(f"Checking file: {file_locator.name}")
        log.info(f"Discovered year: {year}")
        if year is None:
            log.error(
                f"Could not find a year in {file_locator.name}, skipping retention check"
            )
            continue
        log.info(f"Retention threshold: {max(output_config.retention_period.values())}")
        # Check if the file's year is outside the retention period
        if (
            check_year_within_range(year, max(output_config.retention_period.values()))
            is False
        ):
            log.info(f"About to be removed: {file_locator.name}")
            input_location = env_config("INPUT_LOCATION", cast=str)
            incoming_file_path = relpath(
                file_locator.name,
                input_location,
            )

            # Remove the file from the incoming folder
            with open_fs(input_location) as incoming_folder:
                pl.remove_files(
                    r".*\.(csv|xlsx|xml)$",
                    [incoming_file_path],
                    incoming_folder,
                )

                # Check if the file still exists after attempting removal
                if incoming_folder.exists(incoming_file_path):
                    log.error(f"Failed to remove: {file_locator.name}")
                    continue

            log.info(f"Successfully removed: {file_locator.name}")

            # Append the deleted file information to the retention report
            retention_report.append(
                dict(
                    type="RetentionPeriod",
                    message="This file is deleted due to retention policy.",
                    filename=file_locator.name,
                    uuid=uuid,
                )
            )
            continue

    if len(retention_report) == 0:
        log.info("No files deleted due to retention policy. Skipping report creation.")
        return

    retention_report.set_property("session_id", session_id)

    retention_report_name = (
        f"{config.input_la_code}_{config.dataset}_{session_id}_retention_report.csv"
        if config.input_la_code is not None
        else f"{config.dataset}_{session_id}_retention_report.csv"
    )

    destination_logs = shared_folder().makedirs("logs", recreate=True)
    incoming_logs = open_fs(config.la_folder).makedirs("logs", recreate=True)
    log_locations = [session_folder, destination_logs, incoming_logs]

    for location in log_locations:
        with location.open(retention_report_name, "w") as FILE:
            retention_report.to_dataframe().to_csv(FILE, index=False)

    log.info(
        f"Retention report for {config.input_la_code} written for {config.dataset}"
    )

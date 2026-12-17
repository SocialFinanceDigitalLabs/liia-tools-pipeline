from hashlib import sha1

import fs.errors
from dagster import (
    DagsterRunStatus,
    DefaultScheduleStatus,
    RunConfig,
    RunRequest,
    RunsFilter,
    schedule,
)
from decouple import config as env_config
from fs import open_fs
from fs.walk import Walker

from liiatools.common.checks import check_la
from liiatools_pipeline.jobs.common_la import clean, retention_deletion
from liiatools_pipeline.jobs.common_org import reports
from liiatools_pipeline.ops.common_config import CleanConfig


def open_fs_location(folder_location, directory_str, dataset, context):
    """
    Open the specified folder location with error catching.

    :param folder_location: The base location of the folder to open.
    :param directory_str: The subdirectory string to open.
    :param dataset: The dataset to open.
    :param context: The Dagster context object.
    :return: The directory pointer to the folder location.
    """
    try:
        dir_pointer = open_fs(f"{folder_location}/{directory_str}/{dataset}")
        context.log.info(
            f"Opening folder location: {folder_location}/{directory_str.split('-')[-1]}/{dataset}"
        )
    except fs.errors.CreateFailed:
        context.log.error(
            f"Failed to open folder location: {folder_location}/{directory_str.split('-')[-1]}/{dataset}"
        )
        dir_pointer = None

    return dir_pointer


def input_directory_walker(folder_location, context, dataset):
    """
    Walks through the specified directory and returns a dictionary
    of files for each LA
    """
    walker = Walker()
    dir_pointer = open_fs(folder_location)
    directories = dir_pointer.listdir("/")
    dir_contents = {}

    for directory_str in directories:
        directory = open_fs_location(folder_location, directory_str, dataset, context)

        if directory is not None:
            dir_contents[directory_str] = [
                file.lstrip("/") for file in walker.files(directory)
            ]
            if not dir_contents[directory_str]:
                context.log.info(
                    f"No {dataset} files have been found in the {directory_str.split('-')[-1]} LA folder"
                )

    return dir_contents


def concat_directory_walker(folder_location, context, dataset):
    walker = Walker()
    concat_folder = open_fs_location(folder_location, "concatenated", dataset, context)
    context.log.info("Analysing folder contents")
    dir_contents = (
        [file.lstrip("/") for file in walker.files(concat_folder)]
        if concat_folder is not None
        else None
    )
    context.log.info(f"Contents found: {dir_contents}")
    return dir_contents


def generate_run_key(folder_location, files):
    """
    Generate a hash based on the last modified timestamps of the files.
    """
    hash_object = sha1()

    for file_path in files:
        with open_fs(folder_location) as filesystem:
            last_modified_time = filesystem.getinfo(
                file_path, namespaces=["details"]
            ).modified

            hash_object.update(f"{last_modified_time}_{folder_location}".encode())

    return hash_object.hexdigest()


def find_previous_matching_run_key(
    run_records,
    match_fn,
    context,
):
    """
    Return the run key from the most recent SUCCESS that satisfies the provided match function
    """
    for run in run_records:
        try:
            if match_fn(run):
                previous_run_key = run.dagster_run.tags.get("dagster/run_key")

                context.log.info(
                    f"Previous successful run found with run_key={previous_run_key}"
                )

                return previous_run_key

        except KeyError as e:
            context.log.error(f"Error while evaluating previous run match: {e}")

    context.log.info("No previous successful run found")
    return None


@schedule(
    job=clean,
    cron_schedule=env_config("CLEAN_SCHEDULE"),
    description="Monitors specified location for data files according to the CLEAN_SCHEDULE environment variable",
    default_status=DefaultScheduleStatus.RUNNING,
)
def clean_schedule(context):
    """
    Monitor incoming files for each allowed dataset and Local Authority (LA).

    Generate a run key based on the current file state and compare it with
    the most recent matching run. Trigger the clean job when the keys differ,
    indicating that the incoming folder contents have changed.
    """

    # Get the incoming folder location and datasets
    folder_location = env_config("INPUT_LOCATION")
    context.log.info(f"Opening folder location: {folder_location}")

    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")
    context.log.info(f"Allowed datasets: {allowed_datasets}")

    # Get recent clean runs, including successful, running and queued runs.
    run_records = context.instance.get_run_records(
        filters=RunsFilter(
            job_name=clean.name,
            statuses=[
                DagsterRunStatus.SUCCESS,
                DagsterRunStatus.STARTED,
                DagsterRunStatus.QUEUED,
                DagsterRunStatus.NOT_STARTED,
            ],
        ),
        order_by="update_timestamp",
        ascending=False,
        limit=1000,
    )

    run_records_without_manual_trigger = [
        run
        for run in run_records
        if run.dagster_run.tags.get("manual_trigger") != "true"
    ]

    # Check each allowed dataset for incoming files.
    for dataset in allowed_datasets:
        context.log.info("Analysing folder contents")
        directory_contents = input_directory_walker(folder_location, context, dataset)

        for la_path, files in directory_contents.items():
            # Extract the LA code from the folder path. Skip folders that do not contain a valid LA code.
            try:
                la = check_la(la_path)
            except ValueError:
                context.log.error(
                    f"LA code not found in the directory path: "
                    f"{folder_location}/{la_path.split('-')[-1]}/{dataset}"
                )
                continue

            context.log.info(
                f"Generating Run Key for {dataset} file in "
                f"{la_path.split('-')[-1]} folder"
            )

            # Generate a hash representing the current state of the incoming files.
            state_hash = generate_run_key(
                f"{folder_location}/{la_path}/{dataset}",
                files,
            )

            # Combine the LA, dataset and state hash to create a run key.
            partition_key = f"{la}_{dataset}"
            run_key = f"{partition_key}:{state_hash}"

            context.log.info(
                f"Run Key: {run_key} generated for "
                f"{dataset} in {la_path.split('-')[-1]} folder"
            )

            previous_run_key = find_previous_matching_run_key(
                run_records_without_manual_trigger,
                lambda run: (
                    run.dagster_run.run_config["ops"]["create_session_folder"][
                        "config"
                    ]["input_la_code"]
                    == la
                    and run.dagster_run.run_config["ops"]["create_session_folder"][
                        "config"
                    ]["dataset"]
                    == dataset
                ),
                context,
            )

            clean_config = CleanConfig(
                dataset_folder=f"{folder_location}/{la_path}/{dataset}",
                la_folder=f"{folder_location}/{la_path}",
                input_la_code=la,
                dataset=dataset,
            )

            # Only do a clean run when the current run key is different from the previous matching run key.
            if previous_run_key != run_key:
                context.log.info(
                    f"State change detected for "
                    f"{la_path.split('-')[-1]} {dataset} folder "
                    f"(previous={previous_run_key}, current={run_key}), "
                    f"executing run"
                )

                yield RunRequest(
                    run_key=run_key,
                    tags={"dataset": dataset},
                    run_config=RunConfig(
                        ops={
                            "create_session_folder": clean_config,
                            "open_current": clean_config,
                            "process_files": clean_config,
                        }
                    ),
                )
            else:
                context.log.info(
                    f"No state change detected for "
                    f"{la_path.split('-')[-1]} {dataset} folder, skipping run"
                )


@schedule(
    job=reports,
    cron_schedule=env_config("REPORTS_SCHEDULE"),
    description="Monitors specified location for data files according to the REPORTS_SCHEDULE environment variable",
    default_status=DefaultScheduleStatus.RUNNING,
)
def reports_schedule(context):
    folder_location = env_config("INPUT_LOCATION")
    context.log.info(f"Opening folder location: {folder_location}")

    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")
    context.log.info(f"Allowed datasets: {allowed_datasets}")

    run_records = context.instance.get_run_records(
        filters=RunsFilter(
            job_name=reports.name,
            statuses=[
                DagsterRunStatus.SUCCESS,
                DagsterRunStatus.STARTED,
                DagsterRunStatus.QUEUED,
                DagsterRunStatus.NOT_STARTED,
            ],
        ),
        order_by="update_timestamp",
        ascending=False,
        limit=1000,
    )

    for dataset in allowed_datasets:
        context.log.info("Analysing folder contents")

        files = concat_directory_walker(
            folder_location,
            context,
            dataset,
        )

        if files is not None:
            context.log.info(f"Generating Run Key for {dataset} files")
            state_hash = generate_run_key(
                f"{folder_location}/concatenated/{dataset}",
                files,
            )

            run_key = f"{dataset}:{state_hash}"

            context.log.info(f"Run Key: {run_key} generated for {dataset} files")

            previous_run_key = find_previous_matching_run_key(
                run_records,
                lambda run: (
                    run.dagster_run.run_config["ops"]["create_org_session_folder"][
                        "config"
                    ]["dataset"]
                    == dataset
                ),
                context,
            )

            clean_config = CleanConfig(
                dataset_folder=None,
                la_folder=None,
                input_la_code=None,
                dataset=dataset,
            )

            if previous_run_key != run_key:
                context.log.info(f"State change found for {dataset}, executing run")

                yield RunRequest(
                    run_key=run_key,
                    tags={"dataset": dataset},
                    run_config=RunConfig(
                        ops={
                            "create_org_session_folder": clean_config,
                            "create_reports": clean_config,
                        }
                    ),
                )
            else:
                context.log.info(f"No state change found for {dataset}, skipping run")


@schedule(
    job=retention_deletion,
    cron_schedule=env_config("RETENTION_SCHEDULE"),
    description="Monitors specified location for data files according to the RETENTION_SCHEDULE environment variable",
    default_status=DefaultScheduleStatus.RUNNING,
)
def retention_schedule(context):
    """
    Check incoming files for each allowed dataset and Local Authority (LA).

    Generate a run request for each LA/dataset folder so the retention job
    can identify and delete files outside the configured retention period.
    """

    # Get the incoming folder location and datasets
    folder_location = env_config("INPUT_LOCATION")
    allowed_datasets = env_config("ALLOWED_DATASETS").split(",")

    # Check each allowed dataset for incoming files.
    for dataset in allowed_datasets:
        context.log.info("Analysing folder contents")
        directory_contents = input_directory_walker(folder_location, context, dataset)

        for la_path, files in directory_contents.items():
            # Extract the LA code from the folder path. Skip folders that do not contain a valid LA code.
            try:
                la = check_la(la_path)
            except ValueError:
                context.log.error(
                    f"LA code not found in the directory path: "
                    f"{folder_location}/{la_path.split('-')[-1]}/{dataset}"
                )
                continue

            # Generate a hash representing the current state of the incoming files.
            state_hash = generate_run_key(
                f"{folder_location}/{la_path}/{dataset}",
                files,
            )

            # Combine the LA, dataset and state hash to create a run key.
            partition_key = f"{la}_{dataset}"
            run_key = f"{partition_key}:{state_hash}"

            # Build the configuration needed by the retention job's ops.
            clean_config = CleanConfig(
                dataset_folder=f"{folder_location}/{la_path}/{dataset}",
                la_folder=f"{folder_location}/{la_path}",
                input_la_code=la,
                dataset=dataset,
            )
            context.log.info(f"Retention dataset folder: {clean_config.dataset_folder}")

            # Run a retention job for this LA/dataset using its current folder state and configuration.
            yield RunRequest(
                run_key=run_key,
                tags={"dataset": dataset, "la": la},
                run_config=RunConfig(
                    ops={
                        "create_session_folder": clean_config,
                        "delete_old_files": clean_config,
                    }
                ),
            )

# Deployment

## Run script

A basic run script is included in the repository:

```bash
#!/bin/bash

cores=12

conda activate snakemake

snakemake \
        --use-conda \
        --conda-frontend mamba \
        --cores $cores > logs/`date '+%Y%m%d-%H%M%S'`_run.log 2>&1
```

If you want to use the log output redirection functionality of this script, make
sure you have created the `log` directory in your deployment directory.

If you have installed conda on your instrument machine (e.g., PromethION), you
may want to disable conda for the `prom` user in the `~/.bashrc` to avoid any
potential interference with vendor software. In order to then run the
automation, you will need to add this line (or the equivalent for your conda
installation; note we have used `miniforge3` here) to allow conda to be invoked:

```bash
eval "$(/home/prom/miniforge3/bin/conda shell.bash hook)"
```

You may also want to use `--rerun-incomplete` in your snakemake command for
rerunning incomplete runs where there has been some issue, and setting
`--keep-going` to allow all other processing to continue if there is some
premature error.

## Run automation

We use cron to schedule the task daily, for example:

```crontab
@daily /data/automations/nanopore-transfer-automation/run_on_prom.sh
```

Make sure your run script `cd`s into the deployment directory if you are calling
the script like this.

Snakemake locks the deployment directory while it runs, so if one invocation is
still running when the next one starts, the second will fail to start. Globus
CLI transfers wait for the transfer to finish, which can take up to
`transfer_deadline_hours` (default 23 hours) plus 30 minutes, after archiving
has completed. A large run can therefore occasionally cause the next day's
invocation to fail on the lock; the one after that will pick up where it left
off.

## Globus

If you are planning to use the Globus transfer automation part of the workflow,
your destination endpoint will need to have an active [Globus
subscription](https://www.globus.org/subscriptions).

You will need to set up a [Globus personal
endpoint](https://docs.globus.org/globus-connect-personal/install/linux/) on the
source machine and keep it alive (we do this via a `screen` session, but there
are better ways to handle this, such as
[systemd](https://docs.globus.org/globus-connect-personal/install/linux/#running_globus_connect_personal_as_a_systemd_user_unit)).

Note, that you will also need to give Globus access to the `/data` directory (or
wherever your runs are being stored). You will typically have to edit the file
`~/.globusonline/lta/config-paths`:

```
~/,0,1
```

Please see the [Globus
Documentation](https://docs.globus.org/globus-connect-personal/install/linux/#config-paths)
for more details. You will need to add your data directory to this, enable
sharing, read access and (AT YOUR OWN RISK) write access.

Note that you will need to authenticate into a Globus account that has
permission to transfer to the destination end point. You may need to
re-authenticate to Globus periodically to keep your session alive.

For Globus CLI transfers, log in once as the user that runs the pipeline before
the first run, as the pipeline cannot log in interactively:

```bash
globus login
```

The pipeline uses globus-cli 3.45.0 (installed into its own conda environment
with `--use-conda`), which reads the same login. For Globus Flow transfers,
`globus-automate` will prompt you to authenticate the first time it runs, so run
the pipeline manually once rather than from cron. Note that the
`globus-automate` client has been deprecated and reached end of life (as of
January 2024), so Globus CLI transfers are recommended.

## First production run

Before relying on the pipeline for real runs (especially with
`delete_on_transfer: True`), we recommend taking these precautions on the first
run:

1. **Back up the run.** Copy the run directory somewhere safe before processing
   it. Once archiving finishes, you can check the backup is complete using the
   raw file checksums, whose paths are relative to the project directory:

    ```bash
    cd <backup_dir>/<project>
    shasum -a 1 -c <data_dir>/<project>/_transfer_<sample>_<run>/checksums/<project>_<sample>_<run_uid>_checksums.sha1
    ```

2. **Limit the pipeline to that one run.** Set `ignore_proj_regex: True` and
   list only that project under `extra_dirs`, then use `--dry-run` to check that
   it is the only run picked up.

3. **Check the Globus paths.** Make sure both endpoints and paths are correct by
   listing them:

    ```bash
    globus ls <src_endpoint>:<data_dir>/<project>
    globus ls <dest_endpoint>:<dest_path>
    ```

4. **Check there is enough disk space.** The archives sit next to the original
   run until they are transferred, so the source needs room for roughly another
   copy of the run.

5. **Run without deleting first.** Set `delete_on_transfer: False` for the first
   run, so the transfer can be checked before anything is deleted. Once the run
   has transferred, the pipeline skips it, so delete its
   `_transfer_<sample>_<run>` directory by hand once you have finished the
   checks below (steps 1 and 7 use files from it).

6. **Check the file counts.** Make sure the two counts in
   `<data_dir>/<project>/_transfer_<sample>_<run>/logs/<project>_<sample>_<run_uid>_file_counts.txt`
   match (see [Troubleshooting](troubleshooting.md#file-count-mismatches) if the
   job fails).

7. **Check the copy at the destination.** If you can access the destination file
   system, check the transferred archives against the checksums taken on the
   source machine (here `<dest_dir>` is the local path that `dest_path` points
   to):

    ```bash
    cd <dest_dir>/<project>/_transfer_<sample>_<run>
    shasum -a 1 -c checksums/<project>_<sample>_<run_uid>_archives.sha1
    ```

8. **Check that a failed transfer stops the pipeline.** The pipeline only
   deletes the archives if `globus task wait` reports success, so confirm that
   it exits with an error for a failed task. For example, submit a transfer to a
   path you cannot write to with a short `--deadline`, then run:

    ```bash
    globus task wait <task_id>; echo $?
    ```

    This should print a non-zero exit code.

9. **Optionally, test resuming a transfer.** On test data, stop the pipeline
   while it is waiting on a transfer and run it again. The transfer log should
   show `resuming wait on transfer task` with the same task ID.

The `<run_uid>.processing.success` file only means the pipeline finished. Do not
clear the original run from the source machine until you have checked the copy
at the destination (step 7).

# Troubleshooting

Once the tool has been successfully setup and deployed, it is good practice to
try running 1-2 small runs to test the functionality before moving to production
usage.

## Detecting runs

Using the `--dry-run` flag with the snakemake command is useful to check which
runs are being picked up and how they will be processed. The pipeline prints the
project directories and runs it finds (and the ones it skips, with the reason)
to standard error. If no runs are being picked up, check your `data_dir` and
`proj_dir_regex` in your config file.

A run is skipped once its `<run_uid>.processing.success` file exists in the run
directory (this is written after the run has been transferred). To process a run
again, delete that file.

## File count mismatches

Once a run is archived, the pipeline counts the files in its tar files and the
matching files in the run directory. If the counts differ, the
`archive_complete` job fails and the run is not transferred (or deleted). The
two counts are written to
`logs/<project>_<sample>_<run>_<run_uid>_archive_complete.txt` in the deployment
directory. Check the tar file lists in the run's `_transfer_<sample>_<run>`
directory for missing files, then delete that directory to archive the run
again.

## Globus issues

Troubleshooting Globus transfer issues can be the most challenging. Checking
your transfer in [app.globus.org](https://app.globus.org) may be useful, but for
flows especially the transfer may fail to notify the user if it hasn't started
the transfer, therefore the automated system does need to be checked regularly
for successful transfers.

### Globus CLI transfers

Each run's transfer writes a log to
`logs/<project>_<sample>_<run>_<run_uid>_transfer.log` in the deployment
directory. It records the Globus task ID, the transfer deadline and any errors
from Globus. Snakemake clears this log at the start of each attempt, so it only
shows the most recent attempt.

While a transfer is in progress, its task ID is also saved to
`logs/<project>_<sample>_<run>_<run_uid>_transfer_task_id.txt`. If the pipeline
is interrupted while waiting (e.g., the machine restarts), the next invocation
resumes waiting on that task rather than starting a second transfer. A new
transfer is only started if that task failed, if the archives were re-made after
it started, or if the source or destination in the config has changed. If the
task's status cannot be retrieved (e.g., no network), the transfer job fails and
is retried on the next invocation; if the task no longer exists in Globus,
delete the task ID file to start a new transfer. You can check a task's status
with:

```
globus task show <task_id>
```

If a transfer does not finish within `transfer_deadline_hours`, Globus cancels
it and the pipeline retries the run on its next invocation. On a retry, files
that already reached the destination are not sent again if they match according
to `transfer_sync_level` (by default, if their checksums match). This setting
only affects retries: on a first transfer the destination is empty, so every
file is sent and checksum-verified whatever it is set to. For a large run that
was mostly transferred, checksumming the files already at the destination can
take a while before the retry gets going. Setting `transfer_sync_level: 'mtime'`
skips those files by comparing modification times instead, but a partly copied
file left by the failed transfer could then be skipped without being verified.

### Globus Flow transfers

**NOTE: flows are started with the `globus-automate` client, which has been
deprecated and reached end of life (as of January 2024).** If it stops working,
the same flow can be started with globus-cli instead, e.g. `globus flows start
<flow_id> --input <json_file> --label <label>`.

In cases of periodic transfer issues, you may find it useful to try running the
`globus-automate flow` command manually outside of the pipeline to retry
transfer issues, for example:

```
#!/bin/bash

project=$1
sample=$2
run=$3
run_uid=${run##*_}

globus-automate flow run 6336492e-e308-4a67-b78e-13684c747472 \
	    --flow-input /data/${project}/_transfer_${sample}_${run}/logs/${project}_${sample}_${run_uid}_globus_input.json \
	    --label "Transfer ${project}"
```

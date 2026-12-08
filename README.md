[![Snakemake](https://img.shields.io/badge/snakemake-≥8.2.3-brightgreen.svg)](https://snakemake.bitbucket.io)
[![Tests](https://github.com/WEHIGenomicsRnD/nanopore-transfer-automation/actions/workflows/main.yaml/badge.svg)](https://github.com/WEHIGenomicsRnD/nanopore-transfer-automation/actions/workflows/main.yaml)
[![DOI](https://zenodo.org/badge/576124958.svg)](https://doi.org/10.5281/zenodo.17059230)

# Nanopore Transfer Automation

A [snakemake](https://snakemake.readthedocs.io) pipeline that performs archiving and transfer of Nanopore sequencing data.

## What it does

![workflow](workflow.png)

<details>
<summary>Click to view Mermaid diagram</summary>
```mermaid
flowchart TD
    A("Get complete runs")
        B["Calculate file
           checksums"]
    A --> C["Tar FastQ files"]
    A --> D["Tar raw files"]
    A --> 
        E["Tar reports
           & metadata"]
    C --> 
        F["Validate tar
           file counts"]
    D --> F
    E --> F
    C --> 
        G["Calculate tar
           checksums"]
    D --> G
    E --> G
    G --> H["Globus transfer
             & delete"]
    F --> H
```
</details>

The pipeline identifies project directories, determines whether each sample under the directory has finished its run, then performs archiving, checksum calculation, validation and ultimately transfers the archives to a specified [Globus](https://www.globus.org/) endpoint. The pipeline is intended to be run on the Nanopore sequencing machine's PC, and can be set up to periodically run as a cron job.

**NOTE: Exercise caution if running this in a production environment. Make sure you test the functionality thoroughly before implementing.**

## Workflow details

The pipeline checks for finished Nanopore sequencing runs by finding run directories under project directories (these will be under `/data`). The format of these directories can be specified in the config file via a regular expression. Our sequencing facility uses the following format for projects:

`YYYYMMDD_affiliation_lab_project`

This can be changed via the regex mask (`proj_dir_regex`) found in the `config.yaml` file. Optionally, you may wish to specify directly the directories to archive, which can be done by setting `ignore_project_regex: True` and adding your project directories in a YAML list to `extra_dirs:`. You can also ignore project directories by adding them to `ignore_dirs`. 

The pipeline will check for the presence of the sequencing summary file, which indicates that the run has finished (specified in the `config.yaml` under `end_of_run_file_regex`). There is an optional time delay; when this is set, the run will only be processed if N seconds have passed since the file was modified.

The file types handled can also be specified in the config, and includes reports/metadata, fastq, pod5, fast5 and checksums. By default only reads that passed the onboard basecalling QC (e.g., `fastq_pass`) are archived; add `fail` and/or `skip` to `read_states` to also archive those.

The pipeline checks each tar file and outputs the files present to a text file. This is useful for validation. The `*_file_counts.txt` files are created once archiving is complete, and lets you check that the counts on the file system and within your tar files matches. 

Using the transfer automation requires setting up [Globus](https://www.globus.org/) endpoints. Refer to the [Globus documentation](https://docs.globus.org/) on how to do this. You will also have to authenticate with Globus before the first run of the pipeline (see the [deployment docs](docs/deployment.md#globus)). Make sure to set `transfer: True` if you want to use this, as well as your `src_endpoint`, `dest_endpoint` and `dest_path`. You can also set `delete_on_transfer: True` to delete the `_transfer_sample_run` directory after a successful transfer. **NOTE: this will not delete anything outside of the `_transfer_sample_run` directory.** Due to the potentially destructive nature of this operation, we recommend that you thoroughly test the software on your particular environment configuration.

Transfers are run in one of two ways:

- **Globus CLI** (used when `transfer_cli: True`, or whenever `delete_on_transfer` is off): the pipeline submits the transfer, waits for it to finish, and only then deletes the `_transfer_sample_run` directory (if `delete_on_transfer: True`). Each transfer has a deadline (`transfer_deadline_hours`, default 23 hours) after which Globus cancels it; the run is then retried on the next invocation of the pipeline, skipping files that already arrived. If the pipeline is interrupted while waiting, the next invocation resumes waiting on the same Globus task instead of starting a second transfer.
- **Globus Flow** (used when `transfer_cli: False` and `delete_on_transfer: True`): the pipeline starts the flow given by `globus_flow_id`, which copies and then deletes the files. The pipeline does not wait for the flow to finish, so check the flow's progress in the Globus web app. **NOTE: the flow is started with the `globus-automate` client, which has been deprecated and reached end of life (as of January 2024).** The Globus CLI transfer is the recommended option; globus-cli can also start flows (`globus flows start`).

Once a run has been transferred, the pipeline writes a `<run_uid>.processing.success` file into the run directory and skips that run from then on.

## Installation

The only prerequisite is [snakemake](https://snakemake.readthedocs.io/en/stable/getting_started/installation.html). To install snakemake, you will need to install a Conda-based Python3 distribution. For this, [Mambaforge](https://github.com/conda-forge/miniforge#mambaforge) is recommended. Once mamba is installed, snakemake can be installed like so:

```
mamba create -c conda-forge -c bioconda -n snakemake snakemake
```

Now activate the snakemake environment (you'll have to do this every time you want to run the pipeline):

```
conda activate snakemake
```

To reduce the possibility of conda interfering with the sequencer's software, it is safer to disable conda in the `~/.bashrc` and load it manually (you can put this in your run script): `source /home/prom/mambaforge/etc/profile.d/conda.sh`.

Now clone the repository:

```
git clone https://github.com/WEHIGenomicsRnD/nanopore-transfer-automation.git
cd nanopore-transfer-automation
```

## Testing

You can test the pipeline as follows:

```bash
cd .test && python make_test_data.py && cd ..
snakemake --cores 4 --directory .test --config data_dir=$PWD/.test/test_data
```

## Configuration

The configuration file is found under `config/config.yaml`. Make sure this is carefully reviewed.

## Running

Run the pipeline using the `run.sh` script. It is recommended to first run with a `--dry-run` to make sure everything looks okay:

```bash
snakemake --cores 1 --dry-run
```

## Output

The pipeline will produce a `_transfer_sample_run` directory under each project for every run it archives (e.g., `_transfer_sample_a_20221208_1111_2F_PAK1234_1b71f00`). This can then be transferred manually, or in an automated fashion using the Globus transfer built into the pipeline.

**NOTE: make sure the machine you are running this workflow on has enough disk space to accommodate the archive files, this means each 1TB run will need 1TB free space to perform the archiving.**

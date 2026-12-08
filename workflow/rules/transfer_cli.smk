rule transfer:
    input:
        counts=f"{data_dir}/{{project}}/{transfer_dir}_{{sample}}_{{run}}/logs/{{project}}_{{sample}}_{{run_uid}}_file_counts.txt",
        checksums=f"{data_dir}/{{project}}/{transfer_dir}_{{sample}}_{{run}}/checksums/{{project}}_{{sample}}_{{run_uid}}_archives.sha1",
    output:
        complete_file=f"{data_dir}/{{project}}/{{sample}}/{{run}}/{{run_uid}}.processing.success",
    log:
        "logs/{project}_{sample}_{run}_{run_uid}_transfer.log",
    conda:
        "../envs/globus.yaml"
    threads: 1
    params:
        data_dir=data_dir,
        transfer_dir=transfer_dir,
        src_endpoint=config["src_endpoint"],
        dest_endpoint=config["dest_endpoint"],
        dest_path=config["dest_path"],
        delete_on_transfer=str(config["delete_on_transfer"]).lower(),
        deadline_hours=transfer_deadline_hours,
        task_file=lambda wildcards: f"logs/{wildcards.project}_{wildcards.sample}_{wildcards.run}_{wildcards.run_uid}_transfer_task_id.txt",
    shell:
        """
        # send all output to the log; the $(...) captures below still get
        # the task IDs because command substitution captures stdout itself
        exec >> {log} 2>&1
        echo "[$(date -u '+%Y-%m-%d %H:%M:%S') UTC] transferring {wildcards.project}/{wildcards.sample}/{wildcards.run}"

        # Globus fails the task if it has not finished by the deadline (UTC);
        # wait 30 minutes longer than that so we never stop waiting on a
        # task that could still complete
        deadline=$(date -u -d "+{params.deadline_hours} hours" '+%Y-%m-%d %H:%M:%S')
        wait_timeout=$(( {params.deadline_hours} * 3600 + 1800 ))

        # if an earlier attempt was interrupted while waiting, resume waiting
        # on its task rather than submitting a second transfer; only trust
        # the saved ID if it was written after the current archives
        transfer_task_id=""
        task_file={params.task_file}
        if [[ -s "$task_file" && "$task_file" -nt {input.counts} && "$task_file" -nt {input.checksums} ]]; then
            previous_task_id=$(cat "$task_file")
            previous_status=$(globus task show "$previous_task_id" -F unix --jmespath status) || previous_status="UNKNOWN"
            echo "found earlier transfer task $previous_task_id with status $previous_status"
            if [[ "$previous_status" =~ ^(ACTIVE|INACTIVE|SUCCEEDED)$ ]]; then
                transfer_task_id=$previous_task_id
            fi
        fi

        if [[ -n "$transfer_task_id" ]]; then
            echo "resuming wait on transfer task $transfer_task_id"
        else
            transfer_task_id=$(globus transfer \
                {params.src_endpoint}:{params.data_dir}/{wildcards.project}/{params.transfer_dir}_{wildcards.sample}_{wildcards.run} \
                {params.dest_endpoint}:{params.dest_path}/{wildcards.project}/{params.transfer_dir}_{wildcards.sample}_{wildcards.run} \
                --recursive \
                --sync-level size \
                --fail-on-quota-errors \
                --deadline "$deadline" \
                --label "Transfer archives for {wildcards.sample}-{wildcards.run} from {wildcards.project}" \
                -F unix --jmespath task_id)
            echo "$transfer_task_id" > "$task_file"
            echo "submitted transfer task $transfer_task_id (deadline $deadline UTC)"
        fi
        globus task wait "$transfer_task_id" \
            --heartbeat \
            --polling-interval 60 \
            --timeout "$wait_timeout"

        if [[ "{params.delete_on_transfer}" = "true" ]]; then
            # deleting the archives takes seconds; the deadline only stops
            # the task retrying indefinitely if the endpoint is unreachable
            delete_deadline=$(date -u -d "+1 hour" '+%Y-%m-%d %H:%M:%S')

            delete_task_id=$(globus delete \
                {params.src_endpoint}:{params.data_dir}/{wildcards.project}/{params.transfer_dir}_{wildcards.sample}_{wildcards.run} \
                --recursive \
                --deadline "$delete_deadline" \
                --label "Delete source archives for {wildcards.sample}-{wildcards.run} from {wildcards.project}" \
                -F unix --jmespath task_id)
            echo "submitted delete task $delete_task_id"
            globus task wait "$delete_task_id" \
                --heartbeat \
                --polling-interval 10 \
                --timeout 5400
        fi

        touch {output.complete_file}
        rm -f "$task_file"
        echo "[$(date -u '+%Y-%m-%d %H:%M:%S') UTC] done"
        """

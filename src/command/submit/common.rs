pub(super) fn resource_environment(
    args: &crate::command::args::ResourceArgs,
) -> Vec<(String, String)> {
    [
        (
            "SLURM_CPUS_PER_TASK",
            args.cpus_per_task.map(|n| n.to_string()),
        ),
        ("SLURM_NTASKS", args.ntasks.map(|n| n.to_string())),
        ("SLURM_GPUS", args.gpus.map(|n| n.to_string())),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|value| (key.into(), value)))
    .collect()
}

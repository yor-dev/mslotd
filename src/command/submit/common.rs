pub(super) fn resource_environment(
    args: &crate::command::args::ResourceArgs,
) -> Vec<(String, String)> {
    [
        ("SLURM_CPUS_PER_TASK", args.cpus_per_task),
        ("SLURM_NTASKS", args.ntasks),
        ("SLURM_GPUS", args.gpus),
    ]
    .into_iter()
    .filter_map(|(key, value)| value.map(|value| (key.into(), value.to_string())))
    .collect()
}

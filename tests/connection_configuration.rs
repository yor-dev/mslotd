mod helpers;
use helpers::TestRuntime;

#[test]
fn an_unreadable_configuration_cannot_silently_select_a_different_runtime() {
    let r = TestRuntime::new();
    let unreadable = r.root_dir().join("unreadable-config");
    std::fs::create_dir(&unreadable).unwrap();
    let home = r.root_dir().join("home");
    std::fs::create_dir(&home).unwrap();
    let out = r
        .command()
        .args(["squeue", "-h"])
        .env_remove("MSLOTD_ROOT")
        .env("HOME", &home)
        .env("MSLOTD_CONFIG", &unreadable)
        .output()
        .unwrap();
    assert!(!out.status.success());
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(
        error.contains("unreadable-config") && error.contains("MSLOTD_ROOT"),
        "{error}"
    );
    let known = r
        .command()
        .args(["squeue", "-h"])
        .env("MSLOTD_CONFIG", &unreadable)
        .output()
        .unwrap();
    assert!(known.status.success(), "{known:?}");
    assert!(!home.join(".local/share/mslotd").exists());
}

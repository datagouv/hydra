from udata_hydra import Configurator


def test_local_nested_settings_keep_defaults(monkeypatch, tmp_path):
    monkeypatch.setenv("HYDRA_SETTINGS", str(tmp_path / "config.toml"))
    defaults = Configurator().MAX_FILESIZE_ALLOWED

    (tmp_path / "config.toml").write_text("[MAX_FILESIZE_ALLOWED]\ncsv = 1\n")

    assert Configurator().MAX_FILESIZE_ALLOWED == defaults | {"csv": 1}

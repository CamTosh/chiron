"""The Codex lane profile opens Kinbase's own paths and nothing broader."""

from harness.codex_profile import profile

OLD = ('permissions.factory-lane={extends=":workspace",'
       'filesystem={":workspace_roots"={".git"="write"}}}')


def _kinbase(home, cache, personal):
    config = home / ".config/kinbase"
    config.mkdir(parents=True)
    (config / "oidc.lock").touch()
    (config / "config.toml").write_text(
        f'[company]\ncache_root = "{cache}"\n[personal]\ndata_root = "{personal}"\n')


def test_without_kinbase_the_profile_is_unchanged(tmp_path):
    assert profile({"HOME": str(tmp_path)}) == OLD


def test_a_token_refresh_can_rewrite_oidc_json_but_not_kbs_keys_or_config(tmp_path):
    home = tmp_path.resolve()
    config = home / ".config/kinbase"
    cache = config / "cache-production"
    personal = home / ".local/state/kinbase-personal"
    _kinbase(home, cache, personal)
    cache.mkdir()
    personal.mkdir(parents=True)
    for name in ("oidc.json", "client.key", "facts.token", "oidc-client.secret"):
        (config / name).write_text("x")
    got = profile({"HOME": str(home)})
    # kb's refresh: a .tmp-* file in the config folder renamed over oidc.json.
    for path in (cache, personal, config):
        assert f'"{path}"="write"' in got
    assert f'"{config / "oidc.lock"}"="read"' not in got
    for name in ("config.toml", "client.key", "facts.token", "oidc-client.secret",
                 "maintainer.key"):
        assert f'"{config / name}"="read"' in got
    assert f'"{config / "oidc.json"}"=' not in got
    assert f'"{cache}"="read"' not in got


def test_without_a_sign_in_lock_the_config_folder_stays_closed(tmp_path):
    home = tmp_path.resolve()
    config = home / ".config/kinbase"
    _kinbase(home, config / "cache-production", home / ".local/state/kinbase-personal")
    (config / "oidc.lock").unlink()
    assert f'"{config}"=' not in profile({"HOME": str(home)})


def test_a_config_naming_home_or_the_token_folder_opens_nothing_more(tmp_path):
    home = tmp_path.resolve()
    _kinbase(home, home / ".config/kinbase", home)
    got = profile({"HOME": str(home)})
    assert f'"{home}"=' not in got
    assert f'"{home / ".config/kinbase/config.toml"}"="read"' in got


def test_a_malformed_kinbase_config_leaves_the_profile_unchanged(tmp_path):
    config = tmp_path / ".config/kinbase"
    config.mkdir(parents=True)
    (config / "config.toml").write_text('company = "not a table"\n')
    assert profile({"HOME": str(tmp_path)}) == OLD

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


def test_kinbase_store_and_lock_are_writable_but_its_token_folder_is_not(tmp_path):
    home = tmp_path.resolve()
    cache = home / ".config/kinbase/cache-production"
    personal = home / ".local/state/kinbase-personal"
    _kinbase(home, cache, personal)
    cache.mkdir()
    personal.mkdir(parents=True)
    got = profile({"HOME": str(home)})
    for path in (cache, personal, home / ".config/kinbase/oidc.lock"):
        assert f'"{path}"="write"' in got
    assert f'"{home / ".config/kinbase"}"=' not in got


def test_a_config_naming_home_or_the_token_folder_opens_nothing_more(tmp_path):
    home = tmp_path.resolve()
    _kinbase(home, home / ".config/kinbase", home)
    got = profile({"HOME": str(home)})
    assert f'"{home}"=' not in got
    assert f'"{home / ".config/kinbase"}"=' not in got


def test_a_malformed_kinbase_config_leaves_the_profile_unchanged(tmp_path):
    config = tmp_path / ".config/kinbase"
    config.mkdir(parents=True)
    (config / "config.toml").write_text('company = "not a table"\n')
    assert profile({"HOME": str(tmp_path)}) == OLD

from dead.cli import main

ARGS = ["check-config", "--items", "100", "--lanes", "4", "--epoch-length", "30", "--quarantine", "41"]


def test_check_config_accepts_safe_params(capsys):
    assert main(ARGS) == 0
    out = capsys.readouterr().out
    assert out.startswith("ok")
    assert "swaps_per_epoch  3.838" in out and "mixing floor 460.5" in out


def test_check_config_says_why_params_are_unsafe(capsys):
    assert main(ARGS + ["--max-gap", "45"]) == 1
    assert capsys.readouterr().out.startswith("invalid: quarantine_s 41.0 is below the longest gap")
    assert main(ARGS + ["--swaps", "1"]) == 1
    assert "does not mix" in capsys.readouterr().out

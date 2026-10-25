import json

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


SIM = ["sim", "--items", "30", "--lanes", "5", "--members", "5", "--holders", "2", "--until", "80", "--seed", "1"]


def _sim(capsys, *extra):
    assert main(SIM + list(extra)) == 0
    return json.loads(capsys.readouterr().out)


def test_sim_reports_an_outage_without_collisions(capsys):
    report = _sim(capsys, "--outage", "m0:40:60")
    assert report["collided_fraction"] == 0.0
    assert report["members"]["m0"]["outages"] == [[40.0, 60.0]] and report["members"]["m0"]["withdrawals"] >= 1


def test_sim_control_without_withdrawal_collides(capsys):
    assert _sim(capsys, "--outage", "m0:40:60", "--no-withdraw")["collided_fraction"] > 0


def test_sim_membership_events(capsys):
    args = ["sim", "--items", "64", "--lanes", "8", "--members", "4", "--leased", "--until", "60"]
    assert main(args + ["--crash", "m1:40", "--join", "45", "--leave", "m2:50"]) == 0
    members = json.loads(capsys.readouterr().out)["members"]
    assert not members["m1"]["alive"] and not members["m2"]["alive"] and members["j0"]["lane"] is not None


def test_sim_refuses_bad_setups(capsys):
    assert main(["sim", "--items", "10", "--lanes", "5", "--members", "6"]) == 1
    assert "static lanes" in capsys.readouterr().out
    assert main(SIM + ["--outage", "m0:40"]) == 1
    assert "3 fields" in capsys.readouterr().out
    assert main(["sim", "--items", "30", "--lanes", "5", "--members", "2", "--jitter", "70"]) == 1  # quarantine > 64
    assert capsys.readouterr().out.startswith("invalid:")

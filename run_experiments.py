import json
import os
import subprocess
import sys


def main():
    with open("shared/params.json", "r", encoding="utf-8") as f:
        params = json.load(f)

    sim = params["simulation"]
    experiment_csv = os.path.join("results", "experiment_results.csv")
    os.makedirs("results", exist_ok=True)
    if os.path.exists(experiment_csv):
        os.remove(experiment_csv)

    fixed_plan = "dengeli"
    print(f"[DENEY] Sabit kontrollu dengeli plan: {len(sim['scenarios']) * len(sim['seeds'])} kosul")
    subprocess.run(
        [sys.executable, "run_baseline.py", "--plan", fixed_plan],
        check=True,
    )

    print(f"[DENEY] Eşik tabanlı adaptif kontrol: {len(sim['scenarios']) * len(sim['seeds'])} kosul")
    for scenario in sim["scenarios"]:
        for seed in sim["seeds"]:
            print(f"[DENEY] AdaptiF | scenario={scenario} | seed={seed}")
            subprocess.run(
                [
                    sys.executable,
                    "sim_bridge.py",
                    "--corridor",
                    params["active_corridor"],
                    "--scenario",
                    scenario,
                    "--seed",
                    str(seed),
                    "--mode",
                    "dynamic",
                ],
                check=True,
            )

    print(f"[DENEY] Tamamlandi: {experiment_csv}")


if __name__ == "__main__":
    main()

"""
数字孪生推演(what-if)命令行工具,直接使用 twin_model_params 里的模型参数。

两种用法:
  1. 给定负载,预测其他 tag 的期望值和正常区间:
       uv run python -m src.pipelines.what_if --equipment SUD-PMP01 --load 80
  2. 反解: 为了让某个 tag 不超过限值,负载最大能到多少:
       uv run python -m src.pipelines.what_if --equipment SUD-PMP01 --limit-tag BEARING_TEMP --limit 70

负载的单位: 泵和风机是电机电流(A),破碎机是电机功率(kW)。
"""
from __future__ import annotations

import argparse

import pandas as pd
from deltalake import DeltaTable

from src import settings
from src.twin import model as twin


def main() -> None:
    p = argparse.ArgumentParser(description="Digital twin what-if analysis.")
    p.add_argument("--equipment", required=True, help="Equipment UID, e.g. SUD-PMP01")
    p.add_argument("--load", type=float, default=None, help="Load tag value (A for pumps/fans, kW for crushers)")
    p.add_argument("--limit-tag", default=None, help="Tag to constrain, e.g. BEARING_TEMP")
    p.add_argument("--limit", type=float, default=None, help="Maximum allowed expected value of that tag")
    args = p.parse_args()

    params = DeltaTable(str(settings.gold_path("twin_model_params"))).to_pyarrow_table().to_pandas()
    mine = params[params["equipment_uid"] == args.equipment]
    if mine.empty:
        raise SystemExit(f"No model found for {args.equipment}. Known: {sorted(params['equipment_uid'].unique())}")
    load_tag = mine["load_tag_name"].iloc[0]
    lo, hi = mine["load_min"].max(), mine["load_max"].min()
    print(f"\nEquipment {args.equipment} | load tag = {load_tag} | healthy baseline load range = {lo:.1f} .. {hi:.1f}")

    if args.load is not None:
        pd.options.display.float_format = "{:,.2f}".format
        print(f"\n== Expected healthy values at {load_tag} = {args.load} ==")
        print(twin.predict_expected(params, args.equipment, args.load).to_string(index=False))
        if not (lo <= args.load <= hi):
            print("\nNote: this load is outside the range seen in the baseline window, so the linear model extrapolates.")

    if args.limit_tag and args.limit is not None:
        max_load = twin.max_load_for_limit(params, args.equipment, args.limit_tag, args.limit)
        print(f"\n== Constraint: expected {args.limit_tag} <= {args.limit} ==")
        if max_load is None:
            print("This tag does not increase with load, so load cannot be used to constrain it.")
        else:
            print(f"Maximum {load_tag} = {max_load:.1f}")
            if max_load > hi:
                print("That is above the baseline load range, so treat it as an extrapolated estimate.")


if __name__ == "__main__":
    main()

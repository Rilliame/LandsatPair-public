"""Import the existing matcher from its trial directory for the project tools."""

if __name__ == "__main__":
    from runpy import run_module

    run_module("试跑区.最终代码match_landsat", run_name="__main__")
else:
    from 试跑区.最终代码match_landsat import RULE_SCHEMA, screen

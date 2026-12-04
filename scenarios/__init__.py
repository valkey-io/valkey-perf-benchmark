"""Each config describes one benchmark cell that its scenario measures with run(cfg, ctx).

benchmark.py --v2 orchestrates the runs by preparing the server and client,
calling the scenario for each repetition and writing its result rows.
"""

NNTile-sim mathematical audit, stage 3; source revision 3e53b9a.
Standalone research scripts; no production files modified.

Run from the root of the original repository, after extracting this archive into a separate directory:
  export PYTHONPATH="$PWD/src"
  python /path/to/audit_symmetry.py
  python /path/to/audit_repeat.py
  python /path/to/audit_consistency.py
  python /path/to/audit_uniform_complexity.py
  python /path/to/audit_proof_recheck.py

The scripts audit_exact_small.py and audit_exact_extensions.py are dependencies from stage 2, supplied for reproducibility. The experimental search variants instrument source text in a separate Python namespace; they depend on the exact revision and are not production code.

Symmetry log: each case has four arrays, in order Dijkstra, A*, Dijkstra+Sym, A*+Sym. Array columns: optimum (rational microseconds), unique discovered states, processed current states (including goal), maximum heap length, pushes excluding initial entry, elapsed milliseconds, peak traced Python allocations in bytes.
Repeated timings: seven measurements after warm-up; separate spawned workers for Linux ru_maxrss (KiB). RSS high-water mark may include interpreter/import overhead and is not an isolated solver allocation measurement.
Consistency: all outgoing transitions from reached nonterminal states, before duplicate-state filtering. Goal states are terminal. The test is exhaustive per included small instance, not a proof over all inputs.
Complexity: exact makespan on six small Independent Set reductions; bandwidth ratio varies with the input. The genuine 3-Partition witnesses exceed original exact_us chunk limit; YES is validated using explicit events, NO follows from exhaustive partition enumeration and the reduction proof, not an exact_us run.
Proof recheck also includes the duplicate W/R access discrepancy in validation.py.

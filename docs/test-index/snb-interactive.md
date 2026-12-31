# SNB interactive microbenchmark

Owner: examples/snb_interactive_bench.rs
Lane: manual embedded graph regression, default features
Replay: `cargo test --locked -p hawdb --example snb_interactive_bench`

For warm query medians run `cargo run --locked --release -p hawdb --example snb_interactive_bench`.
One warmup and every timed query check ordered values outside the timer.
Includes transaction opening. Excludes fixture construction.
The synthetic diamond covers IC3 country counts, IC9 deduplication and timestamp ties,
and IC14 shortest-path weights in half-units. It exercises query shapes only.
Use larger datasets separately for scaling and cold storage measurements.

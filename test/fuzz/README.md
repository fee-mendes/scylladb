# Fuzzers

These are [libFuzzer](https://llvm.org/docs/LibFuzzer.html) targets for code
that parses untrusted input. They build with AddressSanitizer and
UndefinedBehaviorSanitizer, and need no other part of Scylla to be built.

| Target | What it checks |
|---|---|
| `ingest_parquet_fuzzer` | The Parquet reader of bulk ingestion, on whole files |
| `ingest_json_fuzzer` | Its JSON parser, compared with RapidJSON |

To run both for ten minutes:

    tools/toolchain/dbuild test/fuzz/run.sh 600

The corpus, logs and any input that fails are in `build/fuzz`. To run one
input again:

    tools/toolchain/dbuild build/fuzz/ingest_parquet_fuzzer build/fuzz/failures/<file>

The checks are in `test/lib/ingest_checks.cc`. `test/boost/ingest_test.cc` uses
them too, on a fixed set of random inputs, so regular test runs cover a little
of this.

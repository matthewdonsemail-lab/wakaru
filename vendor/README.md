# Vendored crates

The OpenTelemetry crates that `--trace-live` and `--trace-otlp` use. Each folder is the published
crate from crates.io, unchanged. The root `Cargo.toml` points at them in `[patch.crates-io]`.

| Crate | Version | What it does here | SHA-256 of the `.crate` file |
|---|---|---|---|
| `tracing-opentelemetry` | 0.34.0 | turns the engine's `tracing` spans into OpenTelemetry spans | `0a904802a1b902f43638b677ff2a650847e3b4404101b6c586d648e8c1e3e8fe` |
| `opentelemetry` | 0.33.1 | the OpenTelemetry API | `8c1f1a6ac9c875a4941e4c7c085b61e8f4daa326de03b4701768c3491a6ad9ee` |
| `opentelemetry_sdk` | 0.33.1 | span processors, which hear of a span when it starts and when it ends | `372a912db2974d1990207006fd0e3aa0ef3fd4ad3be43c65cfaadf2206866061` |
| `opentelemetry-otlp` | 0.33.1 | sends the spans to a viewer, over HTTP | `0756af24841e367128ef31c831999937b8b5c5197d47914590d8f4e2e88c2e1a` |

To update one: replace its folder with the new published crate, check the file's SHA-256 against
crates.io, and change the row above. All four must agree on the version of `opentelemetry`.

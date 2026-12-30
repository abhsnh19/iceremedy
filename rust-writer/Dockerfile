FROM rust:1.100-bookworm AS build
# Empty builds against the 0.11.0 release, a commit hash builds against that commit.
ARG RUST_REV=""
WORKDIR /src
COPY Cargo.toml ./
COPY src ./src
RUN if [ -n "$RUST_REV" ]; then \
      sed -i -E "s#^(iceberg[a-z-]*) = \"=0.11.0\"#\1 = { git = \"https://github.com/apache/iceberg-rust\", rev = \"$RUST_REV\" }#; s#\"58.4\"#\"60.2\"#" Cargo.toml; sed -i "s/\.to_arrow()/.to_arrow(Default::default())/" src/main.rs src/bin/seq2.rs src/bin/fuzz.rs; \
    fi
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/rust-writer /src/target/release/seq2 /src/target/release/fuzz /usr/local/bin/

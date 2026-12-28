FROM rust:1.85-bookworm

ENV PATH="/usr/local/cargo/bin:${PATH}" \
    CARGO_NET_OFFLINE=true \
    CARGO_TERM_COLOR=never

# rustfmt and clippy are required by the task rubric; they are installed while
# the image is built, so the agent runtime itself stays offline.
RUN rustup component add rustfmt clippy

RUN useradd -m -u 1000 rill

WORKDIR /app

COPY Cargo.toml Cargo.lock README.md .gitignore ./
COPY src ./src

RUN git init -q \
    && git add -A \
    && git -c user.email=task@example.invalid -c user.name=task commit -qm "baseline" \
    && cargo build --release --offline \
    && cargo test --release --offline \
    && cargo fmt --all -- --check \
    && cargo clippy --release --offline -- -D warnings \
    && chown -R rill:rill /app

USER rill

CMD ["bash"]

# Ordered mutations

On macOS with rustc 1.98.0, both tests passed with warnings denied. The exhaustive test covered all 100,000 length-five sequences from four sets and six clears. Applying the normalized batch to a populated map gave the same result as applying each mutation in order. This check covers the mutation buffer only.

Run from `redwood-rs`.

```sh
rustc --edition 2024 -D warnings --test src/batch.rs -o /tmp/redwood-batch-tests
/tmp/redwood-batch-tests
```

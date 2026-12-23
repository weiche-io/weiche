# guidance

- must read (if you are GPT model): AGENTS.md.d/gpt.md
- rust style guide (must read): AGENTS.md.d/rust.md
- git usage (must read): AGENTS.md.d/git.md
- documentation writing: AGENTS.md.d/doc.md
- website for weiche: AGENTS.md.d/weiche.io.md
- makefile recipe: AGENTS.md.d/make.md
- shell scripts: AGENTS.md.d/scripts.md
- tests: AGENTS.md.d/test.md

## task ownership

- compose futures in their owner by default. use `spawn` only when the work
  needs independent scheduling.
- every task must have an explicit owner. keep its handle until completion,
  cancellation or transfer to another owner.
- when a scope exits, including on error or timeout, finish or cancel its
  children. if work must continue, transfer the future or task handle to a
  longer-lived owner responsible for cancellation and shutdown.
- never detach a task or discard a handle to keep work running.

for example, a request can drive its upload and response together. when a
listener fails, hand its pending connections to the worker so it can rebind
immediately and drain the old connections within the shutdown deadline.
